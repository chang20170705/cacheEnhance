package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics;
import com.alicp.jetcache.redis.lettuce.RedisLettuceCacheConfig;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.redis.JetCacheEnhancerRedisService;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class ConsistencyRedisCacheConfig<K, V> extends RedisLettuceCacheConfig<K, V> {

    private Duration versionTtlExtra = Duration.ofMinutes(30);
    private Duration writeMarkerTimeout = Duration.ofSeconds(60);
    private Duration writeMarkerKeyTtl = Duration.ofSeconds(90);
    private boolean rejectPermanentCacheTtl;
    private String versionKeyPrefix = "__jc_ver__:";
    private String writeMarkerKeyPrefix = "__jc_writing__:";
    private volatile byte[][] metadataPrefixes;
    private JetCacheEnhancerRedisService redisService;
    private ConsistencyRedisExecutor redisExecutor;
    private ConsistencyMetrics metrics = ConsistencyMetrics.NONE;

    public ConsistencyMetrics getMetrics() {
        return metrics;
    }

    public void setMetrics(ConsistencyMetrics metrics) {
        this.metrics = java.util.Objects.requireNonNull(metrics, "metrics");
    }

    public Duration getVersionTtlExtra() {
        return versionTtlExtra;
    }

    public void setVersionTtlExtra(Duration versionTtlExtra) {
        if (versionTtlExtra == null || versionTtlExtra.isNegative()) {
            throw new IllegalArgumentException("versionTtlExtra must be zero or positive");
        }
        this.versionTtlExtra = versionTtlExtra;
    }

    public Duration getWriteMarkerTimeout() {
        return writeMarkerTimeout;
    }

    public void setWriteMarkerTimeout(Duration writeMarkerTimeout) {
        if (writeMarkerTimeout == null || writeMarkerTimeout.isNegative() || writeMarkerTimeout.isZero()) {
            throw new IllegalArgumentException("writeMarkerTimeout must be positive");
        }
        this.writeMarkerTimeout = writeMarkerTimeout;
    }

    public Duration getWriteMarkerKeyTtl() {
        return writeMarkerKeyTtl;
    }

    public void setWriteMarkerKeyTtl(Duration writeMarkerKeyTtl) {
        if (writeMarkerKeyTtl == null || writeMarkerKeyTtl.isNegative() || writeMarkerKeyTtl.isZero()) {
            throw new IllegalArgumentException("writeMarkerKeyTtl must be positive");
        }
        this.writeMarkerKeyTtl = writeMarkerKeyTtl;
    }

    public boolean isRejectPermanentCacheTtl() {
        return rejectPermanentCacheTtl;
    }

    public void setRejectPermanentCacheTtl(boolean rejectPermanentCacheTtl) {
        this.rejectPermanentCacheTtl = rejectPermanentCacheTtl;
    }

    public String getVersionKeyPrefix() {
        return versionKeyPrefix;
    }

    public void setVersionKeyPrefix(String versionKeyPrefix) {
        if (versionKeyPrefix == null || versionKeyPrefix.isEmpty()) {
            throw new IllegalArgumentException("versionKeyPrefix must not be empty");
        }
        this.versionKeyPrefix = versionKeyPrefix;
        metadataPrefixes = null;
    }

    public String getWriteMarkerKeyPrefix() {
        return writeMarkerKeyPrefix;
    }

    public void setWriteMarkerKeyPrefix(String writeMarkerKeyPrefix) {
        if (writeMarkerKeyPrefix == null || writeMarkerKeyPrefix.isEmpty()) {
            throw new IllegalArgumentException("writeMarkerKeyPrefix must not be empty");
        }
        this.writeMarkerKeyPrefix = writeMarkerKeyPrefix;
        metadataPrefixes = null;
    }

    public void validateConsistencyConfig() {
        if (writeMarkerKeyTtl.compareTo(writeMarkerTimeout) <= 0) {
            throw new IllegalArgumentException("writeMarkerKeyTtl must be greater than writeMarkerTimeout");
        }
        metadataPrefixes();
    }

    byte[][] metadataPrefixes() {
        byte[][] existing = metadataPrefixes;
        if (existing != null) {
            return existing;
        }
        String[] prefixes = {versionKeyPrefix, writeMarkerKeyPrefix,
                VersionKeyGenerator.REFRESH_LOCK_PREFIX, VersionKeyGenerator.REFRESH_TIMESTAMP_PREFIX};
        for (String prefix : prefixes) {
            if (prefix.indexOf('{') >= 0) {
                throw new IllegalArgumentException("Redis metadata prefix cannot contain a hash tag opener: " + prefix);
            }
        }
        for (int i = 0; i < prefixes.length; i++) {
            for (int j = 0; j < i; j++) {
                if (prefixes[i].startsWith(prefixes[j]) || prefixes[j].startsWith(prefixes[i])) {
                    throw new IllegalArgumentException("Redis metadata prefixes overlap: " + prefixes[i] + ", " + prefixes[j]);
                }
            }
        }
        byte[][] encoded = new byte[prefixes.length][];
        for (int i = 0; i < prefixes.length; i++) {
            encoded[i] = prefixes[i].getBytes(StandardCharsets.UTF_8);
        }
        metadataPrefixes = encoded;
        return encoded;
    }

    public JetCacheEnhancerRedisService getRedisService() {
        return redisService;
    }

    public void setRedisService(JetCacheEnhancerRedisService redisService) {
        this.redisService = redisService;
    }

    public ConsistencyRedisExecutor getRedisExecutor() {
        return redisExecutor;
    }

    public void setRedisExecutor(ConsistencyRedisExecutor redisExecutor) {
        this.redisExecutor = redisExecutor;
    }
}
