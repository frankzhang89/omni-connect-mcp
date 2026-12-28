package xyz.fz.omni.mongodb;

import com.mongodb.*;
import com.mongodb.client.*;

import io.modelcontextprotocol.spec.McpSchema.CallToolResult;

import org.bson.*;
import org.bson.json.*;
import org.springframework.data.mongodb.MongoDatabaseFactory;

import tools.jackson.databind.json.JsonMapper;

import xyz.fz.omni.core.ConnectorRegistry;

import java.util.*;
import java.util.function.Function;

/**
 * One generation. The registry holds its read lock for the entire callback, including cursor
 * iteration.
 */
final class MongoSession {
    private final MongoDatabaseFactory factory;
    final MongoClient client;
    final MongoOptions options;
    private volatile String current;
    private static final JsonMapper JSON = new JsonMapper();
    private static final JsonWriterSettings CANONICAL =
            JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();

    MongoSession(MongoDatabaseFactory factory, MongoClient client, MongoOptions options) {
        this.factory = factory;
        this.client = client;
        this.options = options;
    }

    static final class Invalid extends IllegalArgumentException {
        Invalid(String message) {
            super(message);
        }
    }

    static void check(boolean condition, String message) {
        if (!condition) throw new Invalid(message);
    }

    static String name(String value) {
        check(
                value != null && !value.isBlank() && !value.contains("\0"),
                "A non-empty name is required.");
        return value;
    }

    synchronized Map<String, Object> select(String database) {
        var db = factory.getMongoDatabase(name(database));
        // PING alone can succeed anonymously. Restrict discovery to authorized namespaces
        // so accounts scoped to a single collection do not need database-wide list rights.
        db.runCommand(new Document("ping", 1));
        db.runCommand(
                new Document("listCollections", 1)
                        .append("nameOnly", true)
                        .append("authorizedCollections", true)
                        .append("filter", new Document("name", "__omni_probe__")));
        current = db.getName();
        return Map.of("selectedDatabase", current);
    }

    // Use the driver's EJSON parser for every nested value, including arrays and update operands.
    static BsonDocument bson(Map<String, Object> input) {
        check(input != null, "A document is required.");
        var doc = BsonDocument.parse(JSON.writeValueAsString(input));
        validate(doc);
        return doc;
    }

    static BsonDocument filter(Map<String, Object> input) {
        return input == null ? new BsonDocument() : bson(input);
    }

    private static final Set<String> FORBIDDEN =
            Set.of("$where", "$function", "$accumulator", "$out", "$merge");

    private static void validate(BsonValue value) {
        if (value.isDocument()) {
            value.asDocument()
                    .forEach(
                            (key, v) -> {
                                check(
                                        !FORBIDDEN.contains(key),
                                        "JavaScript and aggregation writes are disabled.");
                                validate(v);
                            });
        } else if (value.isArray()) value.asArray().forEach(MongoSession::validate);
        else
            check(
                    !value.isJavaScript() && !value.isJavaScriptWithScope(),
                    "JavaScript is disabled.");
    }

    static int encodedSize(Object value) {
        return JSON.writeValueAsBytes(value).length;
    }

    static Object encode(BsonValue value) {
        // A wrapper also handles scalar ids, nulls and distinct values.
        return JSON.readValue(new BsonDocument("v", value).toJson(CANONICAL), Map.class).get("v");
    }

    static MongoCollection<BsonDocument> collection(MongoDatabase db, String collection) {
        return db.getCollection(name(collection), BsonDocument.class);
    }

    Map<String, Object> rows(String key, MongoIterable<? extends BsonValue> source, int limit) {
        var values = new ArrayList<Object>();
        long bytes = 0;
        boolean truncated = false;
        try (var cursor = source.iterator()) {
            while (cursor.hasNext()) {
                if (values.size() == limit) {
                    truncated = true;
                    break;
                }
                Object value = encode(cursor.next());
                bytes += encodedSize(value);
                check(
                        bytes <= options.maxBytes,
                        "Result too large. Reduce the limit or project fewer fields.");
                values.add(value);
            }
        }
        return Map.of(key, values, "truncated", truncated);
    }

    CallToolResult call(String database, Function<MongoDatabase, Map<String, Object>> action) {
        try {
            // Resolve the default exactly once so concurrent selections cannot redirect a call.
            var db = factory.getMongoDatabase(database == null ? current : name(database));
            var body = new LinkedHashMap<String, Object>();
            body.put("success", true);
            body.put("database", db.getName());
            body.putAll(action.apply(db));
            check(
                    encodedSize(body) <= options.maxBytes,
                    "Result too large. Reduce the limit or project fewer fields. Verify any write"
                            + " before retrying.");
            return ConnectorRegistry.success(body);
        } catch (Invalid e) {
            return ConnectorRegistry.failure("INVALID_REQUEST", e.getMessage());
        } catch (MongoBulkWriteException e) {
            // Ordered inserts may commit a prefix. Do not expose driver errors containing data.
            var body =
                    Map.of(
                            "success",
                            false,
                            "code",
                            "BULK_WRITE_FAILED",
                            "insertedCount",
                            e.getWriteResult().getInsertedCount(),
                            "errors",
                            e.getWriteErrors().stream()
                                    .map(x -> Map.of("index", x.getIndex(), "code", x.getCode()))
                                    .toList(),
                            "message",
                            "Verify partial writes before retrying.");
            if (encodedSize(body) > options.maxBytes) {
                return ConnectorRegistry.failure(
                        "BULK_WRITE_FAILED",
                        "Error details exceed the result limit. Verify partial writes before"
                            + " retrying.");
            }
            return CallToolResult.builder()
                    .isError(true)
                    .structuredContent(body)
                    .addTextContent(JSON.writeValueAsString(body))
                    .build();
        } catch (MongoException e) {
            return ConnectorRegistry.failure(
                    "MONGODB_ERROR",
                    "MongoDB operation failed (code "
                            + e.getCode()
                            + "). Check permissions and arguments. Verify writes before retrying.");
        } catch (RuntimeException e) {
            return ConnectorRegistry.failure(
                    "MONGODB_ERROR",
                    "Check names, arguments and Extended JSON. Verify writes before retrying.");
        }
    }
}
