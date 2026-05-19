package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.ProxyCache;

final class ConsistencyCacheUtils {

    private ConsistencyCacheUtils() {
    }

    static boolean containsConsistentRedisCache(Cache<?, ?> cache) {
        return unwrapConsistentRedisCache(cache) != null;
    }

    @SuppressWarnings("unchecked")
    static <K, V> ConsistentRedisCache<K, V> unwrapConsistentRedisCache(Cache<?, ?> cache) {
        Cache<?, ?> current = cache;
        while (current instanceof ProxyCache) {
            current = ((ProxyCache<?, ?>) current).getTargetCache();
        }
        if (current instanceof ConsistentRedisCache) {
            return (ConsistentRedisCache<K, V>) current;
        }
        return null;
    }

    static boolean containsComputeIfAbsentProxy(Cache<?, ?> cache) {
        Cache<?, ?> current = cache;
        while (current instanceof ProxyCache) {
            if (current instanceof ConsistencyComputeIfAbsentCache) {
                return true;
            }
            current = ((ProxyCache<?, ?>) current).getTargetCache();
        }
        return false;
    }
}
