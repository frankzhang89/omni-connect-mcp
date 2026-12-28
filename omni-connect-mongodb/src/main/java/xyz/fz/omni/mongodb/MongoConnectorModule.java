package xyz.fz.omni.mongodb;

import com.mongodb.*;
import com.mongodb.client.MongoClients;

import io.modelcontextprotocol.spec.McpSchema.CallToolResult;

import org.springframework.ai.mcp.annotation.*;
import org.springframework.core.env.Environment;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.stereotype.Component;

import xyz.fz.omni.core.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Component
public final class MongoConnectorModule implements ConnectorModule {
    private final ConnectorRegistry registry;
    private final Environment env;

    public MongoConnectorModule(ConnectorRegistry registry, Environment env) {
        this.registry = registry;
        this.env = env;
    }

    public String id() {
        return "mongodb";
    }

    public Object managementTools() {
        return this;
    }

    public void start() {
        if (!env.getProperty("omni.mongodb.enabled", Boolean.class, false)) return;
        String prefix = "omni.mongodb.connection.";
        String uri = env.getProperty(prefix + "uri");
        try {
            // A YAML URI supersedes the example's host and credential defaults.
            if (present(uri)) {
                install("YAML", uri, null, null, null, null, null, null);
            } else {
                install(
                        "YAML",
                        null,
                        env.getProperty(prefix + "host", "localhost"),
                        env.getProperty(prefix + "port", Integer.class, 27017),
                        env.getProperty(prefix + "username"),
                        env.getProperty(prefix + "password"),
                        env.getProperty(prefix + "auth-source"),
                        env.getProperty(prefix + "database"));
            }
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    "MongoDB activation failed. Check connection settings and database access.");
        }
    }

    @McpTool(
            name = "mongo_connect",
            description =
                    "Activate or replace the process-wide MongoDB connection in memory. Supply a"
                            + " URI alone or separate host and optional connection fields. Refresh"
                            + " tools after success.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public synchronized CallToolResult connect(
            @McpToolParam(
                            required = false,
                            description =
                                    "MongoDB URI including database and optional credentials."
                                            + " Mutually exclusive with all other parameters.")
                    String uri,
            @McpToolParam(required = false, description = "MongoDB hostname") String host,
            @McpToolParam(required = false, description = "Port, default 27017") Integer port,
            @McpToolParam(required = false, description = "Username") String username,
            @McpToolParam(required = false, description = "Password") String password,
            @McpToolParam(required = false, description = "Authentication database, default admin")
                    String authSource,
            @McpToolParam(required = false, description = "Default database, default test")
                    String database) {
        try {
            return ConnectorRegistry.success(
                    install("RUNTIME", uri, host, port, username, password, authSource, database));
        } catch (RuntimeException e) {
            // Driver exceptions may include the URI, credentials or target address.
            return ConnectorRegistry.failure(
                    "CONNECTOR_ACTIVATION_FAILED",
                    "Check MongoDB connection settings, credentials and database access.");
        }
    }

    private static boolean present(String value) {
        return value != null && !value.isBlank();
    }

    private int millis(String key, int seconds) {
        int ms =
                Math.toIntExact(
                        env.getProperty(
                                        "omni.mongodb.timeout." + key,
                                        Duration.class,
                                        Duration.ofSeconds(seconds))
                                .toMillis());
        if (ms <= 0) throw new IllegalArgumentException();
        return ms;
    }

    private Map<String, Object> install(
            String source,
            String uri,
            String host,
            Integer port,
            String username,
            String password,
            String authSource,
            String database) {
        // Never copy credentials or the selected database from the previous generation.
        var builder = MongoClientSettings.builder();
        if (present(uri)) {
            if (host != null
                    || port != null
                    || username != null
                    || password != null
                    || authSource != null
                    || database != null) throw new IllegalArgumentException();
            var connection = new ConnectionString(uri);
            builder.applyConnectionString(connection);
            database = connection.getDatabase();
        } else {
            if (!present(host)
                    || (port != null && (port < 1 || port > 65535))
                    || present(username) != (password != null && !password.isEmpty()))
                throw new IllegalArgumentException();
            builder.applyToClusterSettings(
                    c -> c.hosts(List.of(new ServerAddress(host, port == null ? 27017 : port))));
            if (present(username))
                builder.credential(
                        MongoCredential.createCredential(
                                username,
                                present(authSource) ? authSource : "admin",
                                password.toCharArray()));
        }
        var options = new MongoOptions(env);
        var settings =
                builder.applyToClusterSettings(
                                c ->
                                        c.serverSelectionTimeout(
                                                millis("server-selection", 5),
                                                TimeUnit.MILLISECONDS))
                        .applyToSocketSettings(
                                s ->
                                        s.connectTimeout(
                                                        millis("connect", 5), TimeUnit.MILLISECONDS)
                                                .readTimeout(
                                                        millis("read", 30), TimeUnit.MILLISECONDS))
                        .timeout(millis("operation", 30), TimeUnit.MILLISECONDS)
                        .retryWrites(false)
                        .build();
        if (!settings.getWriteConcern().isAcknowledged()) throw new IllegalArgumentException();
        var client = MongoClients.create(settings);
        ConnectorRegistry.Target target;
        try {
            // A shared Boot singleton client would outlive the target and break replacement.
            var factory =
                    new SimpleMongoClientDatabaseFactory(
                            client, present(database) ? database : "test");
            var session = new MongoSession(factory, client, options);
            session.select(factory.getMongoDatabase().getName());
            var tools =
                    ConnectorRegistry.specifications(
                            new MongoCatalogTools(session), new MongoDocumentTools(session));
            target = new ConnectorRegistry.Target(tools, client::close);
        } catch (RuntimeException ex) {
            client.close();
            throw ex;
        }
        // From here on the registry owns cleanup, including failed first publication.
        return registry.activate(id(), source, target);
    }
}
