package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.CacheBuilder;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;

import java.util.Map;
import java.util.Objects;

public final class ConsistencyJetCacheRegistrar {

    public static final String REMOTE_TYPE = "redis.consistency";
    public static final String SCRIPT_EXECUTOR_SUFFIX = ".consistencyScriptExecutor";

    private ConsistencyJetCacheRegistrar() {
    }

    public static void register(AutoConfigureBeans autoConfigureBeans, ConsistencyRedisCacheBuilder<?> builder) {
        Objects.requireNonNull(autoConfigureBeans, "autoConfigureBeans");
        register(autoConfigureBeans.getRemoteCacheBuilders(), builder);
    }

    public static void register(Map<String, CacheBuilder> remoteCacheBuilders, ConsistencyRedisCacheBuilder<?> builder) {
        Objects.requireNonNull(remoteCacheBuilders, "remoteCacheBuilders");
        remoteCacheBuilders.put(REMOTE_TYPE, Objects.requireNonNull(builder, "builder"));
    }

    public static String scriptExecutorKey(String cacheAreaWithPrefix) {
        return cacheAreaWithPrefix + SCRIPT_EXECUTOR_SUFFIX;
    }
}
