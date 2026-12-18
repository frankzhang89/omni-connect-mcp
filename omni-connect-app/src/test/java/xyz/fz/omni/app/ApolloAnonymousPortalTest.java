package xyz.fz.omni.app;

import static org.junit.jupiter.api.Assertions.*;
import static xyz.fz.omni.app.RuntimeConnectionsTest.*;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Optional read-only smoke test. Never log the namespace contents. */
@EnabledIfEnvironmentVariable(named = "APOLLO_TEST_PORTAL", matches = ".+")
class ApolloAnonymousPortalTest {
    @Test
    void readsPublishedNamespaceWithoutCredentials() {
        try (var context = start(); var client = client(context)) {
            var probe = call(client, "apollo_connect", Map.of(
                    "appId", System.getenv("APOLLO_TEST_APP"),
                    "portalUrl", System.getenv("APOLLO_TEST_PORTAL")));
            assertEquals("PORTAL", probe.path("readSource").asString());
            assertTrue(probe.path("published").asBoolean());
            var read = call(client, "apollo_read_config", Map.of());
            assertEquals("PORTAL", read.path("source").asString());
            assertEquals("PUBLISHED", read.path("valueSource").asString());
            assertEquals(probe.path("env"), read.path("env"));
            assertTrue(read.path("content").isString());
            assertEquals(64, read.path("sha256").asString().length());
            System.out.printf("Portal smoke: %s %s %s %s%n", read.path("env"), read.path("envSource"),
                    read.path("location").path("namespace"), read.path("valueSource"));
        }
    }
}
