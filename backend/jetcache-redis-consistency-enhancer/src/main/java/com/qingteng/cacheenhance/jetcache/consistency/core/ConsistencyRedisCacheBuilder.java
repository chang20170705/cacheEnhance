package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.redis.lettuce.RedisLettuceCacheBuilder;

import java.time.Duration;

public class ConsistencyRedisCacheBuilder<T extends ConsistencyRedisCacheBuilder<T>> extends RedisLettuceCacheBuilder<T> {

    protected ConsistencyRedisCacheBuilder() {
        buildFunc(config -> new ConsistentRedisCache<>((ConsistencyRedisCacheConfig<?, ?>) config));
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
