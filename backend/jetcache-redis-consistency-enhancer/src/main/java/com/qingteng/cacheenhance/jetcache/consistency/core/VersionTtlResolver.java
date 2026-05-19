package com.qingteng.cacheenhance.jetcache.consistency.core;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

public final class VersionTtlResolver {

    public static final long PERMANENT_TTL_MILLIS = -1L;

    private VersionTtlResolver() {
    }

    public static long resolveVersionTtlMillis(long cacheTtl, TimeUnit cacheTtlUnit, Duration extra, boolean rejectPermanent) {
        if (cacheTtl <= 0) {
            if (rejectPermanent) {
                throw new IllegalArgumentException("permanent cache ttl is not allowed for consistency redis cache");
            }
            return PERMANENT_TTL_MILLIS;
        }
        long cacheTtlMillis = cacheTtlUnit.toMillis(cacheTtl);
        return Math.addExact(cacheTtlMillis, extra.toMillis());
    }
}
