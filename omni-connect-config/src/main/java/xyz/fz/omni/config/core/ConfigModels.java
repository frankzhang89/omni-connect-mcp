package xyz.fz.omni.config.core;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

public final class ConfigModels {
    /** Prevents construction of this holder for shared request and result types. */
    private ConfigModels() {}

    public enum Provider {
        APOLLO,
        NACOS,
        ETCD
    }

    public enum Capability {
        READ,
        WRITE,
        READ_ITEM,
        WRITE_ITEM,
        DISCOVER
    }

    public record NamespaceInfo(String namespace, String namespaceShowName, long configCount) {}

    public record NamespaceListResult(List<NamespaceInfo> namespaces) {}

    public record DataIdCountResult(
            String namespace, String group, long totalCount, List<String> dataIds) {}

    public record AppIdListResult(List<String> appIds) {}

    public record Location(
            Provider provider,
            String appId,
            String cluster,
            String namespace,
            String group,
            String dataId) {}

    public record ReadRequest(Location location, FileType fileType) {}

    public record WriteRequest(Location location, FileType fileType, String content) {}

    public record ReadResult(
            Location location, String fileType, String content, String sha256, String releaseKey,
            @JsonInclude(JsonInclude.Include.NON_NULL)
            String source,
            @JsonInclude(JsonInclude.Include.NON_NULL)
            String valueSource,
            @JsonInclude(JsonInclude.Include.NON_NULL)
            String env,
            @JsonInclude(JsonInclude.Include.NON_NULL)
            String envSource) {
        public ReadResult(Location location, String fileType, String content, String sha256, String releaseKey) {
            this(location, fileType, content, sha256, releaseKey, null, null, null, null);
        }
    }

    public record PortalEnvironment(String env, String source) {}

    public record PublishResult(
            Location location, String fileType, boolean published, String sha256) {}

    public record ConversionResult(
            String sourceType,
            String targetType,
            boolean converted,
            String content,
            String sha256) {}

    public record ItemReadRequest(Location location, String env, String key, String envSource) {
        public ItemReadRequest(Location location, String env, String key) {
            this(location, env, key, "EXPLICIT");
        }
    }

    public record ItemReadResult(
            Location location,
            String env,
            String fileType,
            String key,
            String value,
            String comment,
            String modifiedBy,
            String modifiedTime,
            String sha256,
            String valueSource, String envSource) {}

    public enum ItemAction {
        CREATE("created"),
        UPDATE("updated"),
        DELETE("deleted");

        private final String resultField;

        ItemAction(String resultField) {
            this.resultField = resultField;
        }

        public String resultField() {
            return resultField;
        }
    }

    public record ItemChangeRequest(
            ItemAction action,
            ItemReadRequest item,
            String value,
            String comment,
            boolean publish,
            String operator,
            String releasedBy,
            String releaseTitle,
            String releaseComment) {}

    public record ItemChangeResult(boolean changed, boolean published) {}

    public record ItemCreateResult(
            Location location, String env, String fileType, String key, String sha256,
            boolean created, boolean published, boolean verified, String envSource) {}

    public record ItemDeleteResult(
            Location location, String env, String fileType, String key,
            boolean deleted, boolean published, boolean verified, String envSource) {}

    public record ItemUpdateResult(
            Location location,
            String env,
            String fileType,
            String key,
            String sha256,
            boolean updated,
            boolean published,
            boolean verified, String envSource) {}

    /** Hashes exact UTF-8 content so agents can compare publication and read-back results. */
    public static String sha256(String content) {
        try {
            return HexFormat.of()
                    .formatHex(
                            MessageDigest.getInstance("SHA-256")
                                    .digest(content.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    /** Requires a nonblank identifier while preserving its original characters. */
    public static String required(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new MigrationException(
                    MigrationException.Code.INVALID_ARGUMENT, name + " is required");
        }
        return value;
    }
}
