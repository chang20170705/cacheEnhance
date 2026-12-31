package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.LoadingCache;
import com.alicp.jetcache.redis.lettuce.RedisLettuceCacheBuilder;

import java.time.Duration;

public class ConsistencyRedisCacheBuilder<T extends ConsistencyRedisCacheBuilder<T>> extends RedisLettuceCacheBuilder<T> {

    protected ConsistencyRedisCacheBuilder() {
        buildFunc(config -> buildProtected((ConsistencyRedisCacheConfig<?, ?>) config));
    }

    @SuppressWarnings("unchecked")
    private static <K, V> Cache<K, V> buildProtected(ConsistencyRedisCacheConfig<K, V> buildConfig) {
        // AbstractCacheBuilder.buildCache is final. It passes a per-build clone, then
        // installs JetCache's own loading wrapper if that clone still has a loader.
        ConsistencyRedisCacheConfig<K, V> config = buildConfig;
        if (buildConfig.getLoader() != null) {
            config = (ConsistencyRedisCacheConfig<K, V>) buildConfig.clone();
            buildConfig.setLoader(null);
        }
        Cache<K, V> cache = new ConsistentRedisCache<>(config);
        if (config.getRefreshPolicy() != null) {
            cache = new ConsistencyRefreshCache<>(cache);
        } else if (config.getLoader() != null) {
            cache = new LoadingCache<>(cache);
        }
        return new ConsistencyComputeIfAbsentCache<>(cache);
    }

    @Override
    protected void beforeBuild() {
        super.beforeBuild();
        getConfig().validateConsistencyConfig();
    }

    public static ConsistencyRedisCacheBuilder<?> createConsistencyRedisCacheBuilder() {
        return new ConsistencyRedisCacheBuilder<>();
    }

    @Override
    public ConsistencyRedisCacheConfig getConfig() {
        if (config == null) {
            config = new ConsistencyRedisCacheConfig<>();
        }
        return (ConsistencyRedisCacheConfig) config;
    }

    public T versionTtlExtra(Duration versionTtlExtra) {
        getConfig().setVersionTtlExtra(versionTtlExtra);
        return self();
    }

    public void setVersionTtlExtra(Duration versionTtlExtra) {
        getConfig().setVersionTtlExtra(versionTtlExtra);
    }

    public T rejectPermanentCacheTtl(boolean rejectPermanentCacheTtl) {
        getConfig().setRejectPermanentCacheTtl(rejectPermanentCacheTtl);
        return self();
    }

    public void setRejectPermanentCacheTtl(boolean rejectPermanentCacheTtl) {
        getConfig().setRejectPermanentCacheTtl(rejectPermanentCacheTtl);
    }

    public T versionKeyPrefix(String versionKeyPrefix) {
        getConfig().setVersionKeyPrefix(versionKeyPrefix);
        return self();
    }

    public void setVersionKeyPrefix(String versionKeyPrefix) {
        getConfig().setVersionKeyPrefix(versionKeyPrefix);
    }

    public T writeMarkerTimeout(Duration writeMarkerTimeout) {
        getConfig().setWriteMarkerTimeout(writeMarkerTimeout);
        return self();
    }

    public void setWriteMarkerTimeout(Duration writeMarkerTimeout) {
        getConfig().setWriteMarkerTimeout(writeMarkerTimeout);
    }

    public T writeMarkerKeyTtl(Duration writeMarkerKeyTtl) {
        getConfig().setWriteMarkerKeyTtl(writeMarkerKeyTtl);
        return self();
    }

    public void setWriteMarkerKeyTtl(Duration writeMarkerKeyTtl) {
        getConfig().setWriteMarkerKeyTtl(writeMarkerKeyTtl);
    }

    public T writeMarkerKeyPrefix(String writeMarkerKeyPrefix) {
        getConfig().setWriteMarkerKeyPrefix(writeMarkerKeyPrefix);
        return self();
    }

    public void setWriteMarkerKeyPrefix(String writeMarkerKeyPrefix) {
        getConfig().setWriteMarkerKeyPrefix(writeMarkerKeyPrefix);
    }
}
