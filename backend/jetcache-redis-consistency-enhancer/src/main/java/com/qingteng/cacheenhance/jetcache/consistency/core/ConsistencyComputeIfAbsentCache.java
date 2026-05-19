package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.LoadingCache;
import com.alicp.jetcache.SimpleProxyCache;
import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Marks JetCache read-load entry points so a cache miss can use READ_LOAD CAS instead of direct put.
 *
 * <p>The finally blocks are ThreadLocal cleanup points only. Successful read-load PUT consumes the
 * pending snapshot earlier; exceptional loader exits are cleaned here.</p>
 */
public class ConsistencyComputeIfAbsentCache<K, V> extends SimpleProxyCache<K, V> {

    public ConsistencyComputeIfAbsentCache(Cache<K, V> cache) {
        super(cache);
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader) {
        ReadLoadContext.enter();
        try {
            return super.computeIfAbsent(key, loader);
        } finally {
            ConsistencyCacheOperationService.clearPendingReadLoadForKey(key);
            ReadLoadContext.exit();
        }
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader, boolean cacheNullWhenLoaderReturnNull) {
        ReadLoadContext.enter();
        try {
            return super.computeIfAbsent(key, loader, cacheNullWhenLoaderReturnNull);
        } finally {
            ConsistencyCacheOperationService.clearPendingReadLoadForKey(key);
            ReadLoadContext.exit();
        }
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader, boolean cacheNullWhenLoaderReturnNull,
                             long expireAfterWrite, TimeUnit timeUnit) {
        ReadLoadContext.enter();
        try {
            return super.computeIfAbsent(key, loader, cacheNullWhenLoaderReturnNull, expireAfterWrite, timeUnit);
        } finally {
            ConsistencyCacheOperationService.clearPendingReadLoadForKey(key);
            ReadLoadContext.exit();
        }
    }

    @Override
    public V get(K key) {
        if (!(cache instanceof LoadingCache)) {
            return super.get(key);
        }
        ReadLoadContext.enter();
        try {
            return super.get(key);
        } finally {
            ConsistencyCacheOperationService.clearPendingReadLoadForKey(key);
            ReadLoadContext.exit();
        }
    }

    @Override
    public Map<K, V> getAll(Set<? extends K> keys) {
        if (!(cache instanceof LoadingCache)) {
            return super.getAll(keys);
        }
        ReadLoadContext.enter();
        try {
            return super.getAll(keys);
        } finally {
            if (keys != null) {
                keys.forEach(ConsistencyCacheOperationService::clearPendingReadLoadForKey);
            }
            ReadLoadContext.exit();
        }
    }
}
