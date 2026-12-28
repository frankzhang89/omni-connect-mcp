package xyz.fz.omni.mongodb;

import static xyz.fz.omni.mongodb.MongoSession.*;

import com.mongodb.*;
import com.mongodb.client.*;
import com.mongodb.client.model.*;

import io.modelcontextprotocol.spec.McpSchema.CallToolResult;

import org.bson.*;
import org.springframework.ai.mcp.annotation.*;

import java.util.*;

public final class MongoDocumentTools {
    private final MongoSession session;
    private final MongoOptions options;

    MongoDocumentTools(MongoSession session) {
        this.session = session;
        this.options = session.options;
    }

    @McpTool(
            name = "mongo_find",
            description =
                    "Find documents with optional projection, sort, skip, limit and index hint. Use"
                            + " limit 1 for one match.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult find(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "MongoDB filter in Extended JSON")
                    Map<String, Object> filter,
            @McpToolParam(required = false, description = "projection")
                    Map<String, Object> projection,
            @McpToolParam(required = false, description = "sort") Map<String, Object> sort,
            @McpToolParam(required = false, description = "skip") Integer skip,
            @McpToolParam(required = false, description = "Maximum returned items") Integer limit,
            @McpToolParam(required = false, description = "hint") Map<String, Object> hint) {
        return session.call(
                database,
                db -> {
                    int n = options.limit(limit);
                    var query = query(db, collection, filter, projection, sort, skip, hint);
                    return session.rows(
                            "documents", query.limit(n == Integer.MAX_VALUE ? n : n + 1), n);
                });
    }

    @McpTool(
            name = "mongo_explain",
            description = "Explain a bounded find operation with execution statistics.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult explain(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "MongoDB filter in Extended JSON")
                    Map<String, Object> filter,
            @McpToolParam(required = false, description = "projection")
                    Map<String, Object> projection,
            @McpToolParam(required = false, description = "sort") Map<String, Object> sort,
            @McpToolParam(required = false, description = "skip") Integer skip,
            @McpToolParam(required = false, description = "Maximum returned items") Integer limit,
            @McpToolParam(required = false, description = "hint") Map<String, Object> hint) {
        return session.call(
                database,
                db -> {
                    var query = query(db, collection, filter, projection, sort, skip, hint);
                    return Map.of(
                            "plan",
                            encode(
                                    query.limit(options.limit(limit))
                                            .explain(
                                                    BsonDocument.class,
                                                    ExplainVerbosity.EXECUTION_STATS)));
                });
    }

    @McpTool(
            name = "mongo_count",
            description =
                    "Count matching documents. Estimated count only supports an unfiltered"
                            + " collection.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult count(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "MongoDB filter in Extended JSON")
                    Map<String, Object> filter,
            @McpToolParam(required = false, description = "estimated") Boolean estimated) {
        return session.call(
                database,
                db -> {
                    var c = collection(db, collection);
                    boolean estimate = Boolean.TRUE.equals(estimated);
                    check(
                            !estimate || filter == null || filter.isEmpty(),
                            "An estimate cannot use a filter.");
                    return Map.of(
                            "estimated",
                            estimate,
                            "count",
                            estimate
                                    ? c.estimatedDocumentCount()
                                    : c.countDocuments(filter(filter)));
                });
    }

    @McpTool(
            name = "mongo_distinct",
            description = "Return distinct Extended JSON field values for matching documents.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult distinct(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "field") String field,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "MongoDB filter in Extended JSON")
                    Map<String, Object> filter,
            @McpToolParam(required = false, description = "Maximum returned items") Integer limit) {
        return session.call(
                database,
                db -> {
                    return session.rows(
                            "values",
                            collection(db, collection)
                                    .distinct(name(field), filter(filter), BsonValue.class),
                            options.limit(limit));
                });
    }

    @McpTool(
            name = "mongo_aggregate",
            description =
                    "Execute a read-only pipeline. Nested write stages and JavaScript are"
                            + " forbidden.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false))
    public CallToolResult aggregate(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(
                            required = true,
                            description = "Ordered array of read-only aggregation stages")
                    List<Map<String, Object>> pipeline,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "Maximum returned items") Integer limit) {
        return session.call(
                database,
                db -> {
                    check(pipeline != null, "Provide a pipeline.");
                    var stages = pipeline.stream().map(MongoSession::bson).toList();
                    return session.rows(
                            "documents",
                            collection(db, collection).aggregate(stages),
                            options.limit(limit));
                });
    }

    @McpTool(
            name = "mongo_insert",
            description =
                    "Insert an ordered array of one or more documents. A failure may leave earlier"
                            + " inserts committed.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult insert(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "Array of Extended JSON documents")
                    List<Map<String, Object>> documents,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database) {
        return session.call(
                database,
                db -> {
                    options.write(null);
                    check(
                            documents != null
                                    && !documents.isEmpty()
                                    && documents.size() <= options.maxBatch,
                            "Invalid insert batch size.");
                    var docs = documents.stream().map(MongoSession::bson).toList();
                    var result = collection(db, collection).insertMany(docs);
                    return Map.of(
                            "acknowledged",
                            true,
                            "insertedCount",
                            result.getInsertedIds().size(),
                            "insertedIds",
                            result.getInsertedIds().values().stream()
                                    .map(MongoSession::encode)
                                    .toList());
                });
    }

    @McpTool(
            name = "mongo_update",
            description =
                    "Apply update operators to one or many matches. Optional upsert and array"
                            + " filters.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult update(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "MongoDB filter in Extended JSON")
                    Map<String, Object> filter,
            @McpToolParam(
                            required = true,
                            description = "Update operator document in Extended JSON")
                    Map<String, Object> update,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "Apply to every match, default false")
                    Boolean many,
            @McpToolParam(required = false, description = "upsert") Boolean upsert,
            @McpToolParam(required = false, description = "arrayFilters")
                    List<Map<String, Object>> arrayFilters,
            @McpToolParam(
                            required = false,
                            description =
                                    "Explicit confirmation for unrestricted multi-document writes")
                    Boolean confirmAll) {
        return session.call(
                database,
                db -> {
                    var c = collection(db, collection);
                    var criteria = criteria(filter, many, confirmAll, "full-update");
                    var changes = bson(update);
                    check(
                            !changes.isEmpty()
                                    && changes.keySet().stream().allMatch(k -> k.startsWith("$")),
                            "Provide update operators. Use mongo_replace for replacement.");
                    var spec = new UpdateOptions().upsert(Boolean.TRUE.equals(upsert));
                    if (arrayFilters != null)
                        spec.arrayFilters(arrayFilters.stream().map(MongoSession::bson).toList());
                    return updated(
                            Boolean.TRUE.equals(many)
                                    ? c.updateMany(criteria, changes, spec)
                                    : c.updateOne(criteria, changes, spec));
                });
    }

    @McpTool(
            name = "mongo_replace",
            description =
                    "Replace one matched document entirely. Omitted fields are removed. Optional"
                            + " upsert.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult replace(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "MongoDB filter in Extended JSON")
                    Map<String, Object> filter,
            @McpToolParam(required = true, description = "replacement")
                    Map<String, Object> replacement,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "upsert") Boolean upsert) {
        return session.call(
                database,
                db -> {
                    var criteria = criteria(filter, false, false, "full-update");
                    return updated(
                            collection(db, collection)
                                    .replaceOne(
                                            criteria,
                                            bson(replacement),
                                            new ReplaceOptions()
                                                    .upsert(Boolean.TRUE.equals(upsert))));
                });
    }

    @McpTool(
            name = "mongo_delete",
            description =
                    "Delete one match by default. Unrestricted deletion requires many, confirmAll"
                            + " and YAML permission.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public CallToolResult delete(
            @McpToolParam(required = true, description = "collection") String collection,
            @McpToolParam(required = true, description = "MongoDB filter in Extended JSON")
                    Map<String, Object> filter,
            @McpToolParam(
                            required = false,
                            description = "Database name. Omit to use the shared selection.")
                    String database,
            @McpToolParam(required = false, description = "Apply to every match, default false")
                    Boolean many,
            @McpToolParam(
                            required = false,
                            description =
                                    "Explicit confirmation for unrestricted multi-document writes")
                    Boolean confirmAll) {
        return session.call(
                database,
                db -> {
                    var c = collection(db, collection);
                    var criteria = criteria(filter, many, confirmAll, "full-delete");
                    var result =
                            Boolean.TRUE.equals(many)
                                    ? c.deleteMany(criteria)
                                    : c.deleteOne(criteria);
                    return Map.of("acknowledged", true, "deletedCount", result.getDeletedCount());
                });
    }

    private FindIterable<BsonDocument> query(
            MongoDatabase db,
            String collection,
            Map<String, Object> filter,
            Map<String, Object> projection,
            Map<String, Object> sort,
            Integer skip,
            Map<String, Object> hint) {
        var q = collection(db, collection).find(filter(filter));
        if (projection != null) q.projection(bson(projection));
        if (sort != null) q.sort(bson(sort));
        if (skip != null) {
            check(skip >= 0, "Skip cannot be negative.");
            q.skip(skip);
        }
        if (hint != null) q.hint(bson(hint));
        return q;
    }

    private Map<String, Object> updated(com.mongodb.client.result.UpdateResult result) {
        var body = new LinkedHashMap<String, Object>();
        body.put("acknowledged", true);
        body.put("matchedCount", result.getMatchedCount());
        body.put("modifiedCount", result.getModifiedCount());
        if (result.getUpsertedId() != null) body.put("upsertedId", encode(result.getUpsertedId()));
        return body;
    }

    private BsonDocument criteria(
            Map<String, Object> filter, Boolean many, Boolean confirmAll, String permission) {
        options.write(null);
        var criteria = bson(filter);
        if (!scoped(criteria)) {
            check(
                    Boolean.TRUE.equals(many) && Boolean.TRUE.equals(confirmAll),
                    "Use a specific positive filter or explicitly confirm an unrestricted"
                            + " multi-write.");
            options.write(permission);
        }
        return criteria;
    }

    // Fail closed for unconstrained branches, negations, expressions and wildcard patterns.
    // A positive predicate can still match every existing document. This is not a row-count limit.
    static boolean scoped(BsonDocument filter) {
        for (var entry : filter.entrySet()) {
            var key = entry.getKey();
            var value = entry.getValue();
            if (key.equals("$or") || key.equals("$and")) {
                if (!value.isArray() || value.asArray().isEmpty()) continue;
                var parts = value.asArray().stream().map(BsonValue::asDocument);
                if (key.equals("$or")
                        ? parts.allMatch(MongoDocumentTools::scoped)
                        : parts.anyMatch(MongoDocumentTools::scoped)) return true;
            } else if (!key.startsWith("$") && !key.isBlank()) {
                if (value.isRegularExpression()) continue;
                if (!value.isDocument()) return true;
                var doc = value.asDocument();
                if (doc.keySet().stream().noneMatch(k -> k.startsWith("$"))) return true;
                if (doc.keySet().stream()
                        .anyMatch(
                                Set.of(
                                                "$eq",
                                                "$gt",
                                                "$gte",
                                                "$lt",
                                                "$lte",
                                                "$all",
                                                "$size",
                                                "$elemMatch",
                                                "$type")
                                        ::contains)) return true;
                if (doc.isArray("$in")
                        && doc.getArray("$in").stream().noneMatch(BsonValue::isRegularExpression))
                    return true;
            }
        }
        return false;
    }
}
