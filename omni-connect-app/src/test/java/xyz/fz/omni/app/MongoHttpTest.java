package xyz.fz.omni.app;

import static org.junit.jupiter.api.Assertions.*;

import static xyz.fz.omni.app.RuntimeConnectionsTest.*;

import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.*;

/** Exercises discovery over the real transport. Only the opt-in test contacts localhost. */
class MongoHttpTest {
    @Test
    void invalidCandidateKeepsBusinessToolsHidden() {
        try (var context = start();
                var client = client(context)) {
            var initial = names(client);
            assertTrue(initial.contains("mongo_connect"));
            assertFalse(initial.contains("mongo_insert"));
            var result =
                    client.callTool(
                            new CallToolRequest(
                                    "mongo_connect",
                                    Map.of(
                                            "uri",
                                            "mongodb://u:private-value@localhost",
                                            "host",
                                            "localhost")));
            assertTrue(result.isError());
            assertFalse(result.toString().contains("private-value"));
            assertEquals(initial, names(client));
            assertFalse(
                    call(client, "connector_status", Map.of())
                            .path("mongodb")
                            .path("enabled")
                            .asBoolean());
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "OMNI_MONGODB_ACCEPTANCE", matches = "true")
    void startupActivatesFromConfigurationAndPreservesNullGroupKeys() {
        try (var context =
                        start(
                                "--omni.mongodb.enabled=true",
                                "--omni.mongodb.connection.host=localhost",
                                "--omni.mongodb.connection.username=${MONGODB_USERNAME}",
                                "--omni.mongodb.connection.password=${MONGODB_PASSWORD}",
                                "--omni.mongodb.connection.database=omni_test_"
                                        + UUID.randomUUID().toString().replace("-", ""));
                var client = client(context)) {
            var state = call(client, "connector_status", Map.of()).path("mongodb");
            assertEquals("YAML", state.path("source").asString());
            assertEquals(21, state.path("tools").size());
            var group = new HashMap<String, Object>();
            group.put("_id", null);
            group.put("total", Map.of("$sum", 1));
            var result =
                    call(
                            client,
                            "mongo_aggregate",
                            Map.of(
                                    "collection",
                                    "empty",
                                    "pipeline",
                                    List.of(Map.of("$group", group))));
            assertTrue(result.path("documents").isEmpty());
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "OMNI_MONGODB_ACCEPTANCE", matches = "true")
    void selectionIsSharedAndOverridesAreLocalToEachCall() {
        String db = "omni_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var context = start("--omni.mongodb.write.enabled=false");
                var first = client(context);
                var second = client(context)) {
            var active =
                    call(
                            first,
                            "mongo_connect",
                            Map.of(
                                    "host",
                                    "localhost",
                                    "username",
                                    System.getenv("MONGODB_USERNAME"),
                                    "password",
                                    System.getenv("MONGODB_PASSWORD"),
                                    "database",
                                    db));
            assertEquals(21, active.path("tools").size());
            assertEquals(30, names(second).size());
            call(first, "mongo_select_db", Map.of("database", db + "_other"));
            assertEquals(
                    db,
                    call(second, "mongo_list_collections", Map.of("database", db))
                            .path("database")
                            .asString());
            assertEquals(
                    db + "_other",
                    call(second, "mongo_list_collections", Map.of()).path("database").asString());
            var failed =
                    first.callTool(
                            new CallToolRequest(
                                    "mongo_connect",
                                    Map.of(
                                            "host",
                                            "localhost",
                                            "username",
                                            "missing-" + UUID.randomUUID(),
                                            "password",
                                            "invalid")));
            assertTrue(failed.isError());
            assertEquals(
                    db + "_other",
                    call(second, "mongo_list_collections", Map.of()).path("database").asString());
            assertTrue(
                    second.callTool(
                                    new CallToolRequest(
                                            "mongo_create_collection",
                                            Map.of("collection", "disabled")))
                            .isError());
        }
    }
}
