package xyz.fz.omni.mongodb;

import static xyz.fz.omni.mongodb.MongoSession.*;

import com.mongodb.*;
import com.mongodb.client.*;
import com.mongodb.client.model.*;

import io.modelcontextprotocol.spec.McpSchema.CallToolResult;

import org.bson.*;
import org.springframework.ai.mcp.annotation.*;

import java.util.*;
import java.util.concurrent.TimeUnit;

public final class MongoCatalogTools {
    private final MongoSession session;
    private final MongoOptions options;

    MongoCatalogTools(MongoSession session) {
        this.session = session;
        this.options = session.options;
    }

    @McpTool(
            name = "mongo_list_databases",
            description = "List authorized databases with size statistics.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult listDatabases() {
        return session.call(
                null,
                db -> {
                    return session.rows(
                            "databases",
                            session.client
                                    .listDatabases(BsonDocument.class)
                                    .authorizedDatabasesOnly(true),
                            options.maxLimit);
                });
    }

    @McpTool(
            name = "mongo_select_db",
            description =
                    "Change the shared default database after a probe. Does not create a database"
                            + " or replace the client.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult selectDb(
            @McpToolParam(required = true, description = "Database name") String database) {
        return session.call(
                database,
                db -> {
                    return session.select(database);
                });
    }

    @McpTool(
            name = "mongo_inspect_database",
            description = "Show database statistics and server version.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult inspectDatabase(
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database) {
        return session.call(
                database,
                db -> {
                    var stats = db.runCommand(new Document("dbStats", 1), BsonDocument.class);
                    var result = new LinkedHashMap<String, Object>();
                    result.put("stats", encode(stats));
                    try {
                        result.put(
                                "version",
                                db.runCommand(new Document("buildInfo", 1)).getString("version"));
                    } catch (MongoCommandException ignored) {
                        /* Statistics remain useful without buildInfo access. */
                    }
                    return result;
                });
    }

    @McpTool(
            name = "mongo_drop_database",
            description =
                    "Drop an explicitly named database if enabled. Confirm by repeating its name.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult dropDatabase(
            @McpToolParam(required = true, description = "Database name") String database,
            @McpToolParam(required = true, description = "Repeat the exact target name to confirm")
                    String confirm) {
        return session.call(
                database,
                db -> {
                    options.write("drop-database");
                    check(name(database).equals(confirm), "Confirm the database name.");
                    db.drop();
                    return Map.of("dropped", database);
                });
    }

    @McpTool(
            name = "mongo_list_collections",
            description = "List authorized collection names.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult listCollections(
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database) {
        return session.call(
                database,
                db -> {
                    return session.rows(
                            "collections",
                            db.listCollectionNames()
                                    .authorizedCollections(true)
                                    .map(BsonString::new),
                            options.maxLimit);
                });
    }

    @McpTool(
            name = "mongo_inspect_collection",
            description =
                    "Show collection statistics. Optionally return a small sample and inferred"
                            + " top-level BSON types.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult inspectCollection(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "sampleSize") Integer sampleSize) {
        return session.call(
                database,
                db -> {
                    var c = collection(db, collection);
                    var result = new LinkedHashMap<String, Object>();
                    result.put(
                            "stats",
                            encode(
                                    db.runCommand(
                                            new Document("collStats", collection),
                                            BsonDocument.class)));
                    if (sampleSize != null && sampleSize != 0) {
                        int n = options.limit(sampleSize);
                        var types = new TreeMap<String, Set<String>>();
                        var sample = new ArrayList<Object>();
                        long bytes = 0;
                        try (var cursor = c.find().limit(n).iterator()) {
                            while (cursor.hasNext()) {
                                var document = cursor.next();
                                document.forEach(
                                        (field, value) ->
                                                types.computeIfAbsent(field, k -> new TreeSet<>())
                                                        .add(value.getBsonType().name()));
                                var value = encode(document);
                                bytes += encodedSize(value);
                                check(
                                        bytes <= options.maxBytes,
                                        "Sample too large. Reduce sampleSize.");
                                sample.add(value);
                            }
                        }
                        result.put("sample", sample);
                        result.put("inferredTypes", types);
                    }
                    return result;
                });
    }

    @McpTool(
            name = "mongo_create_collection",
            description = "Create a regular collection.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult createCollection(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database) {
        return session.call(
                database,
                db -> {
                    options.write(null);
                    db.createCollection(name(collection));
                    return Map.of("created", collection);
                });
    }

    @McpTool(
            name = "mongo_rename_collection",
            description = "Rename a collection in the same database. Never overwrite a target.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult renameCollection(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "newName") String newName,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database) {
        return session.call(
                database,
                db -> {
                    options.write(null);
                    collection(db, collection)
                            .renameCollection(
                                    new MongoNamespace(db.getName(), name(newName)),
                                    new RenameCollectionOptions().dropTarget(false));
                    return Map.of("renamed", newName);
                });
    }

    @McpTool(
            name = "mongo_drop_collection",
            description =
                    "Drop a collection and its indexes if enabled. Confirm by repeating its name.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult dropCollection(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "Repeat the exact target name to confirm")
                    String confirm,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database) {
        return session.call(
                database,
                db -> {
                    options.write("drop-collection");
                    check(name(collection).equals(confirm), "Confirm the collection name.");
                    collection(db, collection).drop();
                    return Map.of("dropped", collection);
                });
    }

    @McpTool(
            name = "mongo_list_indexes",
            description = "List index definitions.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult listIndexes(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database) {
        return session.call(
                database,
                db -> {
                    return session.rows(
                            "indexes",
                            collection(db, collection).listIndexes(BsonDocument.class),
                            options.maxLimit);
                });
    }

    @McpTool(
            name = "mongo_create_index",
            description =
                    "Create a regular, compound, unique, sparse, partial, text or TTL index. TTL"
                            + " can expire existing documents.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult createIndex(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "Ordered index key specification")
                    Map<String, Object> keys,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "indexName") String indexName,
            @McpToolParam(required = false, description = "unique") Boolean unique,
            @McpToolParam(required = false, description = "sparse") Boolean sparse,
            @McpToolParam(required = false, description = "expireAfterSeconds")
                    Integer expireAfterSeconds,
            @McpToolParam(required = false, description = "partialFilterExpression")
                    Map<String, Object> partialFilterExpression) {
        return session.call(
                database,
                db -> {
                    options.write(null);
                    var spec = new IndexOptions();
                    if (indexName != null) spec.name(name(indexName));
                    if (unique != null) spec.unique(unique);
                    if (sparse != null) spec.sparse(sparse);
                    if (expireAfterSeconds != null) {
                        check(expireAfterSeconds >= 0, "Negative TTL.");
                        spec.expireAfter((long) expireAfterSeconds, TimeUnit.SECONDS);
                    }
                    if (partialFilterExpression != null)
                        spec.partialFilterExpression(bson(partialFilterExpression));
                    return Map.of(
                            "index", collection(db, collection).createIndex(bson(keys), spec));
                });
    }

    @McpTool(
            name = "mongo_drop_index",
            description =
                    "Drop one named index. The wildcard requires the separate drop-all-indexes"
                            + " setting and confirmation.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult dropIndex(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "indexName") String indexName,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "Repeat the exact target name to confirm")
                    String confirm) {
        return session.call(
                database,
                db -> {
                    options.write("drop-index");
                    var c = collection(db, collection);
                    if ("*".equals(indexName)) {
                        options.write("drop-all-indexes");
                        check(collection.equals(confirm), "Confirm the collection name.");
                        c.dropIndexes();
                    } else c.dropIndex(name(indexName));
                    return Map.of("dropped", indexName);
                });
    }
}
