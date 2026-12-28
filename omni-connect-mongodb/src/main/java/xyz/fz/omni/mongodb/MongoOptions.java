package xyz.fz.omni.mongodb;

import org.springframework.core.env.Environment;

final class MongoOptions {
    final int defaultLimit, maxLimit, maxBatch, maxBytes;
    private final Environment env;

    MongoOptions(Environment env) {
        this.env = env;
        maxLimit = positive("max-limit", 200);
        defaultLimit = Math.min(maxLimit, positive("default-limit", 20));
        maxBatch = positive("max-batch-size", 100);
        maxBytes = positive("max-result-bytes", 1048576);
    }

    private int positive(String name, int fallback) {
        int n = env.getProperty("omni.mongodb.limits." + name, Integer.class, fallback);
        MongoSession.check(n > 0, "Limits must be positive.");
        return n;
    }

    int limit(Integer n) {
        if (n == null) return defaultLimit;
        MongoSession.check(n > 0 && n <= maxLimit, "Limit must be between 1 and " + maxLimit);
        return n;
    }

    void write(String option) {
        MongoSession.check(
                env.getProperty("omni.mongodb.write.enabled", Boolean.class, true),
                "MongoDB writes are disabled.");
        if (option != null)
            MongoSession.check(
                    env.getProperty(
                            "omni.mongodb.write.allow-" + option,
                            Boolean.class,
                            option.equals("drop-index")),
                    "Disabled by omni.mongodb.write.allow-" + option);
    }
}
