// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheGetResult;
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
 * Keeps the snapshot with the actual loader, never with a thread waiting for it.
 * Only the loader's own caller sees a result that could not be published.
 */
public class ConsistencyComputeIfAbsentCache<K, V> extends SimpleProxyCache<K, V> {

    private final ConsistentRedisCache<K, V> target;
    private final boolean loading;
    private final ConsistencyRefreshCache<K, V> refresh;

    @SuppressWarnings("unchecked")
    public ConsistencyComputeIfAbsentCache(Cache<K, V> cache) {
        super(cache);
        target = ConsistencyCacheUtils.unwrapConsistentRedisCache(cache);
        if (target == null) {
            throw new IllegalArgumentException("Expected a redis.consistency cache");
        }
        boolean hasLoader = false;
        ConsistencyRefreshCache<K, V> refreshCache = null;
        Cache<?, ?> current = cache;
        while (current instanceof ProxyCache) {
            hasLoader |= current instanceof LoadingCache;
            if (current instanceof ConsistencyRefreshCache) {
                refreshCache = (ConsistencyRefreshCache<K, V>) current;
            }
            current = ((ProxyCache<?, ?>) current).getTargetCache();
        }
        loading = hasLoader;
        refresh = refreshCache;
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader) {
        return computeIfAbsent(key, loader, config().isCacheNullValue());
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader, boolean cacheNull) {
        return computeIfAbsent(key, loader, cacheNull, 0, null);
    }

    @Override
    public V computeIfAbsent(K key, Function<K, V> loader, boolean cacheNull, long ttl, TimeUnit unit) {
        CacheLoader<K, V> observed = observedLoader(loader);
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            return observed.apply(key);
        }
        if (refresh != null) {
            refresh.addOrUpdateRefreshTask(key, observed);
        }
        if (!config().isCachePenetrationProtect() || key == null) {
            return readOrLoad(key, observed, cacheNull, ttl, unit);
        }
        CacheGetResult<V> hit = cache.GET(key);
        if (hit.isSuccess()) {
            return hit.getValue();
        }
        return target.loads.load(target.cacheKey(key), config().getPenetrationProtectTimeout(),
                () -> cache.GET(key), () -> readOrLoad(key, observed, cacheNull, ttl, unit));
    }

    private V readOrLoad(K key, CacheLoader<K, V> loader, boolean cacheNull, long ttl, TimeUnit unit) {
        ReadLoadContext.enter(target, key);
        try {
            CacheGetResult<V> result = cache.GET(key);
            if (result.isSuccess()) {
                return result.getValue();
            }
            V value;
            ReadLoadContext.setInvokingLoader(true);
            try {
                value = loader.apply(key);
                if ((value == null && !cacheNull) || loader.vetoCacheUpdate()) {
                    return value;
                }
            } finally {
                ReadLoadContext.setInvokingLoader(false);
            }
            // Resolve the write before waking anyone, including for async JetCache adapters.
            (unit == null ? cache.PUT(key, value) : cache.PUT(key, value, ttl, unit)).getResultCode();
            return value;
        } finally {
            ReadLoadContext.exit();
        }
    }

    @Override
    public V get(K key) {
        CacheLoader<K, V> loader = config().getLoader();
        return loading && loader != null ? computeIfAbsent(key, loader) : super.get(key);
    }

    @Override
    public Map<K, V> getAll(Set<? extends K> keys) {
        CacheLoader<K, V> loader = config().getLoader();
        if (!loading || loader == null) {
            return super.getAll(keys);
        }
        CacheLoader<K, V> observed = observedLoader(loader);
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            return loadBatch(observed, new LinkedHashSet<>(keys));
        }
        if (config().isCachePenetrationProtect()) {
            // Match JetCache's per-key loading mode, without waiting while holding other keys.
            Map<K, V> result = new HashMap<>();
            for (K key : keys) {
                result.put(key, computeIfAbsent(key, observed));
            }
            return result;
        }
        if (refresh != null) {
            keys.forEach(key -> refresh.addOrUpdateRefreshTask(key, observed));
        }
        ReadLoadContext.enterAll(target, keys);
        try {
            Map<K, V> hits = cache.GET_ALL(keys).unwrapValues();
            Map<K, V> result = hits == null ? new HashMap<>() : new HashMap<>(hits);
            Set<K> missing = new LinkedHashSet<>(keys);
            missing.removeAll(result.keySet());
            if (!missing.isEmpty()) {
                Map<K, V> fills = new HashMap<>();
                ReadLoadContext.setInvokingLoader(true);
                try {
                    Map<K, V> loaded = loadBatch(observed, missing);
                    loaded.forEach((key, value) -> {
                        if (missing.contains(key)) {
                            result.put(key, value);
                            if ((value != null || config().isCacheNullValue()) && !observed.vetoCacheUpdate()) {
                                fills.put(key, value);
                            }
                        }
                    });
                } finally {
                    ReadLoadContext.setInvokingLoader(false);
                }
                if (!fills.isEmpty()) {
                    cache.PUT_ALL(fills).getResultCode();
                }
            }
            return result;
        } finally {
            ReadLoadContext.exit();
        }
    }

    private Map<K, V> loadBatch(CacheLoader<K, V> loader, Set<K> keys) {
        try {
            return new HashMap<>(loader.loadAll(keys));
        } catch (Throwable failure) {
            throw new CacheInvokeException(failure);
        }
    }

    private CacheLoader<K, V> observedLoader(Function<K, V> loader) {
        return CacheUtil.createProxyLoader(cache, loader, target::notify);
    }
}
