// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheInvokeException;
import com.alicp.jetcache.CacheLoader;
import com.alicp.jetcache.CacheUtil;
import com.alicp.jetcache.LoadingCache;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.SimpleProxyCache;
import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Marks JetCache read-load entry points so a cache miss can use READ_LOAD CAS instead of direct put.
 *
 * <p>Each invocation owns its snapshots until it exits, including when loaders nest or throw.</p>
 */
public class ConsistencyComputeIfAbsentCache<K, V> extends SimpleProxyCache<K, V> {

    private final Cache<?, ?> target;
    private final boolean loading;

    public ConsistencyComputeIfAbsentCache(Cache<K, V> cache) {
        super(cache);
        Cache<?, ?> current = cache;
        boolean hasLoadingCache = false;
        while (current instanceof ProxyCache) {
            hasLoadingCache |= current instanceof LoadingCache;
            current = ((ProxyCache<?, ?>) current).getTargetCache();
        }
        this.target = current;
        this.loading = hasLoadingCache;
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            return isolatedLoader(loader).apply(key);
        }
        ReadLoadContext.enter(target, key);
        try {
            return super.computeIfAbsent(key, loader);
        } finally {
            ReadLoadContext.exit();
        }
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader, boolean cacheNullWhenLoaderReturnNull) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            return isolatedLoader(loader).apply(key);
        }
        ReadLoadContext.enter(target, key);
        try {
            return super.computeIfAbsent(key, loader, cacheNullWhenLoaderReturnNull);
        } finally {
            ReadLoadContext.exit();
        }
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader, boolean cacheNullWhenLoaderReturnNull,
                             long expireAfterWrite, TimeUnit timeUnit) {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            return isolatedLoader(loader).apply(key);
        }
        ReadLoadContext.enter(target, key);
        try {
            return super.computeIfAbsent(key, loader, cacheNullWhenLoaderReturnNull, expireAfterWrite, timeUnit);
        } finally {
            ReadLoadContext.exit();
        }
    }

    @Override
    public V get(K key) {
        if (!loading) {
            return super.get(key);
        }
        CacheLoader<K, V> loader = config().getLoader();
        if (loader != null && TransactionSynchronizationManager.isActualTransactionActive()) {
            return isolatedLoader(loader).apply(key);
        }
        ReadLoadContext.enter(target, key);
        try {
            return super.get(key);
        } finally {
            ReadLoadContext.exit();
        }
    }

    @Override
    public Map<K, V> getAll(Set<? extends K> keys) {
        if (!loading) {
            return super.getAll(keys);
        }
        CacheLoader<K, V> loader = config().getLoader();
        if (loader != null && TransactionSynchronizationManager.isActualTransactionActive()) {
            CacheLoader<K, V> isolated = isolatedLoader(loader);
            try {
                return new HashMap<>(isolated.loadAll(new LinkedHashSet<>(keys)));
            } catch (Throwable failure) {
                throw new CacheInvokeException(failure);
            }
        }
        ReadLoadContext.enterAll(target, keys);
        try {
            return super.getAll(keys);
        } finally {
            ReadLoadContext.exit();
        }
    }

    // A transaction can see its own uncommitted writes. JetCache's penetration
    // protection shares the loaded result with waiters even when PUT is vetoed.
    // Keep the JetCache load events and exception wrapper, but bypass that lock,
    // cache hits and cache publication entirely for transaction-local reads.
    private CacheLoader<K, V> isolatedLoader(Function<K, V> loader) {
        return CacheUtil.createProxyLoader(cache, loader, CacheUtil.getAbstractCache(cache)::notify);
    }
}
