package xyz.fz.omni.mongodb;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.mongodb.*;
import com.mongodb.client.*;

import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;

import org.bson.*;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import xyz.fz.omni.core.ConnectorRegistry;

import java.util.*;
import java.util.concurrent.*;

class MongoConnectorTest {
    @Test
    void extendedJsonRoundTripsTypesWithoutMappingDomainFields() {
        var data = new LinkedHashMap<String, Object>();
        data.put("_id", Map.of("$oid", "507f1f77bcf86cd799439011"));
        data.put("date", Map.of("$date", Map.of("$numberLong", "12345")));
        data.put("money", Map.of("$numberDecimal", "19.00"));
        data.put("timestamp", Map.of("$timestamp", Map.of("t", 4, "i", 2)));
        data.put("long", Map.of("$numberLong", "9223372036854775807"));
        data.put("binary", Map.of("$binary", Map.of("base64", "AQI=", "subType", "00")));
        data.put(
                "uuid",
                Map.of("$binary", Map.of("base64", "AAAAAAAAAAAAAAAAAAAAAA==", "subType", "04")));
        data.put("regex", Map.of("$regularExpression", Map.of("pattern", "^a", "options", "i")));
        data.put("min", Map.of("$minKey", 1));
        data.put("max", Map.of("$maxKey", 1));
        data.put(
                "nested",
                List.of(
                        true,
                        "text",
                        Map.of("n", Map.of("$numberInt", "7")),
                        Map.of("$numberDouble", "2.0")));
        data.put("nothing", null);
        assertEquals(data, MongoSession.encode(MongoSession.bson(data)));
    }

    @Test
    void nestedPipelineAndFilterGuards() {
        for (String key : List.of("$out", "$merge", "$function", "$where", "$accumulator")) {
            assertThrows(
                    MongoSession.Invalid.class,
                    () ->
                            MongoSession.bson(
                                    Map.of("$facet", Map.of("nested", List.of(Map.of(key, "x"))))));
        }
        for (String filter :
                List.of(
                        "{}",
                        "{$expr:true}",
                        "{_id:{$exists:true}}",
                        "{_id:{$ne:null}}",
                        "{a:{$regex:'.*'}}",
                        "{$or:[{a:1},{}]}"))
            assertFalse(MongoDocumentTools.scoped(BsonDocument.parse(filter)), filter);
        assertTrue(MongoDocumentTools.scoped(BsonDocument.parse("{$or:[{a:1},{b:{$gt:1}}]}")));
    }

    @Test
    void limitsAndWritesFailClosed() {
        var env = new MockEnvironment().withProperty("omni.mongodb.limits.max-limit", "5");
        var options = new MongoOptions(env);
        assertEquals(5, options.limit(null));
        assertThrows(MongoSession.Invalid.class, () -> options.limit(0));
        assertThrows(MongoSession.Invalid.class, () -> options.limit(6));
        for (String guard :
                List.of(
                        "full-update",
                        "full-delete",
                        "drop-database",
                        "drop-collection",
                        "drop-all-indexes"))
            assertThrows(MongoSession.Invalid.class, () -> options.write(guard));
        env.setProperty("omni.mongodb.write.enabled", "false");
        assertThrows(MongoSession.Invalid.class, () -> options.write(null));
        assertThrows(MongoSession.Invalid.class, () -> options.write("drop-index"));
    }

    private MongoClient client(String name) {
        var client = mock(MongoClient.class);
        var db = mock(MongoDatabase.class);
        when(db.getName()).thenReturn(name);
        when(client.getDatabase(name)).thenReturn(db);
        return client;
    }

    @Test
    void yamlAndRuntimeGenerationsRetainCallsAndCleanUpClients() throws Exception {
        var env =
                new MockEnvironment()
                        .withProperty("omni.mongodb.enabled", "true")
                        .withProperty("omni.mongodb.connection.database", "old");
        var server = mock(McpSyncServer.class);
        var published = new ConcurrentHashMap<String, SyncToolSpecification>();
        doAnswer(
                        invocation -> {
                            SyncToolSpecification spec = invocation.getArgument(0);
                            published.put(spec.tool().name(), spec);
                            return null;
                        })
                .when(server)
                .addTool(any());
        var old = client("old");
        var failed = client("bad");
        var fresh = client("fresh");
        when(failed.getDatabase("bad").runCommand(any(Document.class)))
                .thenThrow(new MongoException("secret"));
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var ready = new CountDownLatch(1);
        when(fresh.getDatabase("fresh").runCommand(any(Document.class)))
                .thenAnswer(
                        i -> {
                            ready.countDown();
                            return new Document();
                        });
        var c = mock(MongoCollection.class);
        when(old.getDatabase("old").getCollection("items", BsonDocument.class)).thenReturn(c);
        when(c.countDocuments(any(BsonDocument.class)))
                .thenAnswer(
                        i -> {
                            entered.countDown();
                            assertTrue(release.await(10, TimeUnit.SECONDS));
                            return 1L;
                        });
        try (var registry = new ConnectorRegistry();
                var executor = Executors.newVirtualThreadPerTaskExecutor();
                var clients = mockStatic(MongoClients.class)) {
            clients.when(() -> MongoClients.create(any(MongoClientSettings.class)))
                    .thenReturn(old, failed);
            registry.attach(server, List.of("mongodb"));
            var module = new MongoConnectorModule(registry, env);
            assertEquals(
                    "mongo_connect",
                    ConnectorRegistry.specifications(module.managementTools())
                            .getFirst()
                            .tool()
                            .name());
            assertTrue(published.isEmpty());
            module.start();
            assertEquals(21, published.size());
            assertTrue(registry.status().toString().contains("YAML"));
            var error = module.connect(null, "host", null, null, null, null, "bad");
            assertTrue(error.isError());
            assertFalse(error.toString().contains("secret"));
            verify(failed).close();
            verify(old, never()).close();
            var handler = published.get("mongo_count").callHandler();
            var request = new CallToolRequest("mongo_count", Map.of("collection", "items"));
            var operation = executor.submit(() -> handler.apply(null, request));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            // Mockito static mocks are thread-local. Build the candidate on the replacing thread.
            var replacing =
                    executor.submit(
                            () -> {
                                try (var other = mockStatic(MongoClients.class)) {
                                    other.when(
                                                    () ->
                                                            MongoClients.create(
                                                                    any(MongoClientSettings.class)))
                                            .thenReturn(fresh);
                                    return module.connect(
                                            null, "host", null, null, null, null, "fresh");
                                }
                            });
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                assertThrows(
                        TimeoutException.class, () -> replacing.get(100, TimeUnit.MILLISECONDS));
                verify(old, never()).close();
            } finally {
                release.countDown();
            }
            assertTrue(operation.get().toString().contains("old"));
            assertFalse(replacing.get().isError());
            verify(old).close();
            verify(server, times(21)).addTool(any());
            verify(server, times(2)).notifyToolsListChanged();
            assertTrue(registry.status().toString().contains("RUNTIME"));
        }
        verify(fresh).close();
    }
}
