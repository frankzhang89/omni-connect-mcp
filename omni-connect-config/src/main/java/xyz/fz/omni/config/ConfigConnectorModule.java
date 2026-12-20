package xyz.fz.omni.config;

import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;

import org.springframework.ai.mcp.annotation.*;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import xyz.fz.omni.config.adapter.*;
import xyz.fz.omni.config.config.MigrationProperties;
import xyz.fz.omni.config.config.MigrationProperties.*;
import xyz.fz.omni.config.core.*;
import xyz.fz.omni.config.format.ConfigFormatService;
import xyz.fz.omni.config.mcp.ConfigTools;
import xyz.fz.omni.core.*;

import java.util.*;

/** Creates isolated provider generations rather than mutating shared configuration records. */
@Component
public final class ConfigConnectorModule implements ConnectorModule {
    private final ConnectorRegistry registry;
    private final Environment env;
    private final ConfigFormatService formats = new ConfigFormatService();
    private final MigrationProperties initial;

    public ConfigConnectorModule(ConnectorRegistry registry, Environment env) {
        this.registry = registry;
        this.env = env;
        var binder = Binder.get(env);
        Apollo apollo =
                binder.bind("omni.config.apollo", Apollo.class)
                        .orElse(new Apollo(null, null, null, null, null, null));
        Nacos nacos =
                binder.bind("omni.config.nacos", Nacos.class)
                        .orElse(new Nacos(null, null, null, null, null, null, null));
        initial =
                new MigrationProperties(
                        new From(apollo),
                        new To(nacos),
                        binder.bind("omni.config.http", Http.class).orElse(new Http(null, null)));
    }

    public String id() {
        return "apollo";
    }

    public Object managementTools() {
        return this;
    }

    public void start() {
        if (env.getProperty("omni.config.apollo.enabled", Boolean.class, false))
            installApollo(initial.from().apollo(), false, "YAML");
    }

    public List<SyncToolSpecification> conversionTools() {
        return specs(initial, List.of(), "convert_config");
    }

    private List<SyncToolSpecification> specs(
            MigrationProperties props, List<ConfigStore> stores, String prefix) {
        var tools = new ConfigTools(new ConfigService(props, formats, stores));
        return ConnectorRegistry.specifications(tools).stream()
                .filter(t -> t.tool().name().startsWith(prefix))
                .toList();
    }

    private void required(String value, String name) {
        if (value == null || value.isBlank())
            throw new IllegalArgumentException(name + " is required");
    }

    private Map<String, Object> installApollo(Apollo settings, boolean probe, String source) {
        if (!settings.hasMeta() && !settings.hasPortal()) {
            throw new MigrationException(MigrationException.Code.INVALID_ARGUMENT,
                    "Provide meta or portalUrl");
        }
        required(settings.appId(), "appId");
        var props = new MigrationProperties(new From(settings), initial.to(), initial.http());
        var http = new HttpTransport(props);
        try {
            var store = new ApolloConfigStore(http, props, formats);
            var tools = specs(props, List.of(store), "apollo_");
            Map<String, Object> result = new LinkedHashMap<>();
            if (probe) {
                try {
                    var read = new ConfigService(props, formats, List.of(store))
                            .apolloRead(null, null, null, null);
                    result.put("readSource", read.source());
                    result.put("published", true);
                    if (read.env() != null) {
                        result.put("env", read.env());
                        result.put("envSource", read.envSource());
                    }
                } catch (MigrationException e) {
                    if (e.code() != MigrationException.Code.NOT_PUBLISHED) throw e;
                    result.put("readSource", "PORTAL");
                    result.put("published", false);
                    result.put("env", e.details().get("env"));
                    result.put("envSource", e.details().get("envSource"));
                }
            }
            result.putAll(registry.activate(
                    "apollo", source, new ConnectorRegistry.Target(tools, http::close)));
            return result;
        } catch (RuntimeException e) {
            http.close();
            throw e;
        }
    }

    @McpTool(
            name = "apollo_connect",
            description =
                    "Provide meta, portalUrl or both. Probe Meta first, then Portal on any read failure."
                        + " A visible Portal namespace without a release permits editing."
                        + " Memory-only; no writes or YAML changes.",
            annotations =
                    @McpTool.McpAnnotations(
                            readOnlyHint = false,
                            destructiveHint = true,
                            idempotentHint = false))
    public synchronized CallToolResult connectApollo(
            @McpToolParam(description = "Apollo Meta URL, optional with portalUrl", required = false) String meta,
            @McpToolParam(description = "Default app ID", required = true) String appId,
            @McpToolParam(description = "Cluster, default default", required = false)
                    String cluster,
            @McpToolParam(description = "Namespace, default application", required = false)
                    String namespace,
            @McpToolParam(description = "Format, default properties", required = false)
                    String fileType,
            @McpToolParam(description = "Optional signing key", required = false) String accessKey,
            @McpToolParam(description = "Optional Portal URL", required = false) String portalUrl,
            @McpToolParam(description = "Optional Portal OpenAPI token", required = false)
                    String openapiToken,
            @McpToolParam(description = "Portal username when no token is supplied", required = false)
                    String portalUsername,
            @McpToolParam(description = "Portal password when no token is supplied", required = false)
                    String portalPassword,
            @McpToolParam(description = "Portal environment, auto-detected if unambiguous", required = false) String env,
            @McpToolParam(description = "Optional editor", required = false) String operator,
            @McpToolParam(description = "Optional publisher", required = false) String releasedBy) {
        try {
            return ConnectorRegistry.success(
                    installApollo(
                            new Apollo(
                                    meta,
                                    appId,
                                    cluster,
                                    namespace,
                                    fileType,
                                    accessKey,
                                    portalUrl,
                                    openapiToken,
                                    env,
                                    operator,
                                    releasedBy,
                                    portalUsername,
                                    portalPassword),
                            true,
                            "RUNTIME"));
        } catch (MigrationException e) {
            return ConnectorRegistry.failure(e.code().name(), e.getMessage());
        } catch (RuntimeException e) {
            return ConnectorRegistry.failure(
                    "CONNECTOR_ACTIVATION_FAILED",
                    "Apollo activation failed; check connection settings");
        }
    }

    @Bean
    NacosModule nacosModule() {
        return new NacosModule();
    }

    public final class NacosModule implements ConnectorModule {
        public String id() {
            return "nacos";
        }

        public Object managementTools() {
            return this;
        }

        public void start() {
            if (env.getProperty("omni.config.nacos.enabled", Boolean.class, false))
                install(initial.to().nacos(), env.getProperty("omni.config.nacos.api-mode"), "YAML");
        }

        private Map<String, Object> install(Nacos settings, String apiMode, String source) {
            required(settings.serverAddr(), "serverAddr");
            var props = new MigrationProperties(initial.from(), new To(settings), initial.http());
            var http = new HttpTransport(props);
            try {
                var store = NacosConfigStore.connect(http, props, apiMode);
                var tools = specs(props, List.of(store), "nacos_");
                return registry.activate(
                        id(),
                        source,
                        new ConnectorRegistry.Target(
                                tools, http::close, Map.of("version", store.version(), "apiMode", store.apiMode())));
            } catch (RuntimeException e) {
                http.close();
                throw e;
            }
        }

        @McpTool(
                name = "nacos_connect",
                description =
                        "Activate or replace the process-wide Nacos connection after detecting the"
                            + " server version and validating a read-only namespace query. Returns"
                            + " version; subsequent operations use its cached API selection. Nacos"
                            + " 3.x supports Admin and Console APIs. Memory-only; no publication or YAML changes.",
                annotations =
                        @McpTool.McpAnnotations(
                                readOnlyHint = false,
                                destructiveHint = true,
                                idempotentHint = false))
        public synchronized CallToolResult connect(
                @McpToolParam(description = "Server address", required = true) String serverAddr,
                @McpToolParam(description = "Context path override (Server /nacos, Console 3.x root)", required = false)
                        String contextPath,
                @McpToolParam(description = "Optional username", required = false) String username,
                @McpToolParam(description = "Optional password", required = false) String password,
                @McpToolParam(description = "Namespace ID, default public", required = false)
                        String namespace,
                @McpToolParam(description = "Group, default DEFAULT_GROUP", required = false)
                        String group,
                @McpToolParam(description = "Format, default yaml", required = false)
                        String fileType,
                @McpToolParam(description = "auto (Server first), server or console", required = false)
                        String apiMode) {
            try {
                return ConnectorRegistry.success(
                        install(
                                new Nacos(
                                        serverAddr,
                                        contextPath,
                                        username,
                                        password,
                                        namespace,
                                        group,
                                        fileType),
                                apiMode,
                                "RUNTIME"));
            } catch (MigrationException e) {
                return ConnectorRegistry.failure(e.code().name(), e.getMessage());
            } catch (RuntimeException e) {
                return ConnectorRegistry.failure(
                        "CONNECTOR_ACTIVATION_FAILED",
                        "Nacos activation failed; check connection settings");
            }
        }
    }
}
