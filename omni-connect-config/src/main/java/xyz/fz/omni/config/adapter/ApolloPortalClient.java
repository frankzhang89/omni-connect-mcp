package xyz.fz.omni.config.adapter;

import static xyz.fz.omni.config.core.ConfigModels.*;
import static xyz.fz.omni.config.core.ConfigModels.ItemAction.*;
import static xyz.fz.omni.config.core.MigrationException.Code.*;

import org.springframework.http.HttpHeaders;

import tools.jackson.databind.JsonNode;

import xyz.fz.omni.config.config.MigrationProperties;
import xyz.fz.omni.config.core.MigrationException;
import xyz.fz.omni.config.core.ConfigModels.*;

import java.net.URI;
import java.util.*;

/** Uses the active connection's Portal credentials for discovery and editing. */
final class ApolloPortalClient {
    private final HttpTransport http;
    private final MigrationProperties.Apollo settings;

    ApolloPortalClient(HttpTransport http, MigrationProperties.Apollo settings) {
        this.http = http;
        this.settings = settings;
    }

    AppIdListResult listAppIds() {
        String portal = portalBaseUrl();
        var response = settings.hasOpenApiToken()
                ? http.get(URI.create(portal + "/openapi/v1/apps"), tokenHeaders())
                : webSession(portal).get(URI.create(portal + "/apps"));
        http.requireSuccess(response);
        JsonNode apps = http.json(response.body());
        if (!apps.isArray()) {
            throw new MigrationException(UPSTREAM_ERROR, "Apollo app list is not an array");
        }
        List<String> appIds = new ArrayList<>();
        for (JsonNode app : apps) {
            String appId = ApolloItemEndpoint.string(app, "appId");
            if (appId.isBlank()) {
                throw new MigrationException(UPSTREAM_ERROR, "Apollo response contains a blank appId");
            }
            appIds.add(appId);
        }
        return new AppIdListResult(List.copyOf(appIds));
    }

    PortalEnvironment resolveEnvironment(Location location) {
        if (settings.env() != null && !settings.env().isBlank()) {
            return new PortalEnvironment(settings.env(), "EXPLICIT");
        }
        String portal = portalBaseUrl();
        String app = org.springframework.web.util.UriUtils.encodePathSegment(
                location.appId(), java.nio.charset.StandardCharsets.UTF_8);
        try {
            boolean token = settings.hasOpenApiToken();
            var response = token
                    ? http.get(URI.create(portal + "/openapi/v1/apps/" + app + "/envclusters"), tokenHeaders())
                    : webSession(portal).get(URI.create(portal + "/apps/" + app + "/navtree"));
            http.requireSuccess(response);
            JsonNode data = http.json(response.body());
            return selectEnvironment(token ? data : data.path("entities"), location.cluster(), token);
        } catch (MigrationException e) {
            throw new MigrationException(e.code(), "Specify env explicitly. " + e.getMessage());
        }
    }

    private PortalEnvironment selectEnvironment(JsonNode entries, String clusterName, boolean token) {
        if (!entries.isArray()) throw new MigrationException(UPSTREAM_ERROR, "Invalid environment list");
        Set<String> candidates = new TreeSet<>();
        Set<String> matches = new TreeSet<>();
        for (JsonNode entry : entries) {
            if (!token && entry.path("code").asInt() != 200) {
                throw new MigrationException(UPSTREAM_ERROR, "Incomplete Portal environment list");
            }
            JsonNode info = token ? entry : entry.path("body");
            String name = ApolloItemEndpoint.string(info, "env");
            JsonNode clusters = info.path("clusters");
            if (!clusters.isArray() || name.isBlank()) {
                throw new MigrationException(UPSTREAM_ERROR, "Incomplete Portal environment details");
            }
            for (JsonNode cluster : clusters) {
                String current = cluster.isString() ? cluster.asString()
                        : ApolloItemEndpoint.string(cluster, "name");
                if (!clusterName.equals(current)) continue;
                candidates.add(name);
                // Optional deployment extensions, absent in standard envclusters responses.
                String address = ApolloItemEndpoint.optional(info, "metaServer");
                if (address == null) address = ApolloItemEndpoint.optional(info, "meta");
                if (settings.hasMeta() && address != null && !address.isBlank()
                        && HttpTransport.baseUrl(address).equals(HttpTransport.baseUrl(settings.meta()))) {
                    matches.add(name);
                }
            }
        }
        if (matches.size() == 1) return new PortalEnvironment(matches.iterator().next(), "META_MATCH");
        if (candidates.size() == 1) return new PortalEnvironment(candidates.iterator().next(), "UNIQUE");
        throw new MigrationException(INVALID_ARGUMENT, "Environment candidates: " + candidates);
    }

    ItemReadResult readItem(ItemReadRequest request) {
        var endpoint = itemEndpoint(request);
        JsonNode item = endpoint.requireItem(endpoint.draft());
        String value = ApolloItemEndpoint.string(item, "value");
        return new ItemReadResult(
                request.location(), request.env(), "properties", request.key(), value,
                ApolloItemEndpoint.optional(item, "comment"),
                ApolloItemEndpoint.optional(item, "dataChangeLastModifiedBy"),
                ApolloItemEndpoint.optional(item, "dataChangeLastModifiedTime"),
                sha256(value), "EDITING", request.envSource());
    }

    ItemChangeResult changeItem(ItemChangeRequest request) {
        if (!settings.hasOpenApiToken() && anonymous()) {
            throw new MigrationException(AUTHENTICATION_FAILED, "Anonymous Portal access is read-only");
        }
        var item = request.item();
        ItemAction action = request.action();
        String stage = "READ_ITEM";
        Boolean changed = false;
        Boolean published = false;
        try {
            var endpoint = itemEndpoint(item);
            endpoint.checkActor(request);
            var draft = endpoint.draft();
            JsonNode before = switch (action) {
                case UPDATE -> endpoint.requireItem(draft);
                case CREATE -> endpoint.findItemWithComment(draft);
                case DELETE -> draft.items().get(item.key());
            };
            Map<String, String> active = Map.of();
            if (request.publish()) {
                stage = "PRECHECK";
                active = endpoint.latest();
            }
            boolean write = requiresWrite(request, before, active);
            if (request.publish()) {
                checkPending(draft.values(), active, item.key());
            }

            if (write) {
                stage = action.name();
                changed = null;
                endpoint.change(request, draft, before);
                changed = true;
            }
            stage = "VERIFY_ITEM";
            var verified = endpoint.draft();
            JsonNode after = switch (action) {
                case UPDATE -> endpoint.requireItem(verified);
                case CREATE -> endpoint.findItemWithComment(verified);
                case DELETE -> verified.items().get(item.key());
            };
            if (!matches(request, after, before)) {
                throw new MigrationException(
                        VERIFICATION_FAILED, "Apollo editing item did not match the expected state");
            }
            if (!request.publish()) return new ItemChangeResult(changed, false);

            stage = "PREPUBLISH";
            draft = endpoint.draft();
            active = endpoint.latest();
            var expectedConfig = draft.values();
            checkPending(expectedConfig, active, item.key());
            JsonNode target = action == CREATE
                    ? endpoint.findItemWithComment(draft)
                    : draft.items().get(item.key());
            if (!matches(request, target, before)) {
                throw new MigrationException(
                        CONCURRENT_MODIFICATION, "Apollo target item changed before publication");
            }
            if (expectedConfig.equals(active)) return new ItemChangeResult(changed, true);
            if (action == CREATE && !changed && active.containsKey(item.key())) {
                throw new MigrationException(
                        CONCURRENT_MODIFICATION, "Apollo target key was published by another operation");
            }

            stage = "PUBLISH";
            published = null;
            endpoint.publish(request);
            published = true;
            stage = "VERIFY_RELEASE";
            if (!expectedConfig.equals(endpoint.latest())) {
                throw new MigrationException(
                        VERIFICATION_FAILED,
                        "Apollo published configuration did not match the expected snapshot");
            }
            return new ItemChangeResult(changed, true);
        } catch (RuntimeException failure) {
            MigrationException e = failure instanceof MigrationException known
                    ? known
                    : new MigrationException(
                            changed == null || published == null ? WRITE_RESULT_UNKNOWN : UPSTREAM_ERROR,
                            "Unexpected Apollo item operation failure");
            if (e.code() != WRITE_RESULT_UNKNOWN) {
                if (changed == null) changed = false;
                if (published == null) published = false;
            }
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("stage", stage);
            details.put("location", item.location());
            details.put("env", item.env());
            details.put("key", item.key());
            details.put(action.resultField(), changed);
            details.put("published", published);
            details.put("verified", false);
            throw new MigrationException(
                    e.code(),
                    "Apollo item operation failed at " + stage + "; " + e.getMessage(),
                    details);
        }
    }

    private static boolean requiresWrite(
            ItemChangeRequest request, JsonNode before, Map<String, String> active) {
        boolean publishedKey = active.containsKey(request.item().key());
        return switch (request.action()) {
            case CREATE -> {
                if (before == null) yield true;
                if (request.publish() && !publishedKey && matches(request, before, null)) yield false;
                throw new MigrationException(ALREADY_EXISTS, "Apollo editing key already exists");
            }
            case DELETE -> {
                if (before != null) yield true;
                if (request.publish() && publishedKey) yield false;
                throw new MigrationException(NOT_FOUND, "Apollo editing key does not exist");
            }
            case UPDATE -> !ApolloItemEndpoint.string(before, "value").equals(request.value());
        };
    }

    private static boolean matches(ItemChangeRequest request, JsonNode item, JsonNode before) {
        if (request.action() == DELETE) return item == null;
        if (item == null || !request.value().equals(ApolloItemEndpoint.string(item, "value"))) {
            return false;
        }
        return switch (request.action()) {
            case CREATE -> request.comment().equals(ApolloItemEndpoint.comment(item));
            // Some OpenAPI namespace snapshots omit comments. The item read still verifies them.
            case UPDATE -> !item.has("comment")
                    || ApolloItemEndpoint.comment(before).equals(ApolloItemEndpoint.comment(item));
            case DELETE -> throw new IllegalStateException("Deletion handled above");
        };
    }

    private static void checkPending(Map<String, String> draft, Map<String, String> active, String key) {
        Map<String, String> otherDraft = new LinkedHashMap<>(draft);
        Map<String, String> otherActive = new LinkedHashMap<>(active);
        otherDraft.remove(key);
        otherActive.remove(key);
        if (!otherDraft.equals(otherActive)) {
            throw new MigrationException(
                    CONCURRENT_MODIFICATION,
                    "Other Apollo keys have unpublished changes; publication stopped");
        }
    }

    ApolloItemEndpoint itemEndpoint(ItemReadRequest item) {
        String portal = portalBaseUrl();
        if (settings.hasOpenApiToken()) {
            return new ApolloItemEndpoint(http, portal, item, tokenHeaders(), null);
        }
        return new ApolloItemEndpoint(http, portal, item, null, webSession(portal));
    }

    private HttpHeaders tokenHeaders() {
        HttpHeaders headers = new HttpHeaders();
        headers.set(HttpHeaders.AUTHORIZATION, settings.openapiToken());
        return headers;
    }

    private boolean anonymous() {
        return (settings.portalUsername() == null || settings.portalUsername().isBlank())
                && (settings.portalPassword() == null || settings.portalPassword().isBlank());
    }

    private ApolloPortalSession webSession(String portal) {
        if (anonymous()) return new ApolloPortalSession(http, portal);
        String username = required(settings.portalUsername(), "omni.config.apollo.portal-username");
        String password = required(settings.portalPassword(), "omni.config.apollo.portal-password");
        var session = new ApolloPortalSession(http, portal);
        session.login(username, password);
        return session;
    }

    private String portalBaseUrl() {
        return HttpTransport.baseUrl(
                required(settings.portalUrl(), "omni.config.apollo.portal-url"));
    }
}
