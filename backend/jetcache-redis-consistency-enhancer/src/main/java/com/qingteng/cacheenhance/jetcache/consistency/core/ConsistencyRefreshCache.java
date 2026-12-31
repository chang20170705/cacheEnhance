package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheException;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheLoader;
import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheUtil;
import com.alicp.jetcache.MultiLevelCache;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.RefreshCache;
import com.alicp.jetcache.RefreshPolicy;
import com.alicp.jetcache.embedded.AbstractEmbeddedCache;
import com.alicp.jetcache.external.AbstractExternalCache;
import com.alicp.jetcache.support.JetCacheExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.WriteSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Consistency-aware replacement for JetCache native {@link RefreshCache}.
 *
 * <p>Background refresh is treated as a write-side operation: it opens a write scope before the
 * loader runs, then either PUTs the trusted loaded value or removes stale cache when the value
 * should not be cached.</p>
 */
public class ConsistencyRefreshCache<K, V> extends RefreshCache<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(ConsistencyRefreshCache.class);
    private static final int REMOVE_RETRY_TIMES = 2;
    private static final long REMOVE_RETRY_DELAY_MILLIS = 100L;

    private final ConcurrentHashMap<Object, ConsistencyRefreshTask> consistencyTaskMap = new ConcurrentHashMap<>();
    private final boolean multiLevelCache;

    public ConsistencyRefreshCache(Cache<K, V> cache) {
        super(cache);
        this.multiLevelCache = isMultiLevelCache();
    }

    @Override
    protected void stopRefresh() {
        List<ConsistencyRefreshTask> tasks = new ArrayList<>(consistencyTaskMap.values());
        tasks.forEach(ConsistencyRefreshTask::cancel);
    }

    @Override
    protected void addOrUpdateRefreshTask(K key, CacheLoader<K, V> loader) {
        RefreshPolicy refreshPolicy = config.getRefreshPolicy();
        if (refreshPolicy == null) {
            return;
        }
        long refreshMillis = refreshPolicy.getRefreshMillis();
        if (refreshMillis <= 0) {
            return;
        }
        Object taskId = getTaskId(key);
        ConsistencyRefreshTask task = consistencyTaskMap.computeIfAbsent(taskId, ignored -> {
            logger.debug("add consistency refresh task. interval={}, key={}", refreshMillis, key);
            ConsistencyRefreshTask refreshTask = new ConsistencyRefreshTask(taskId, key, loader);
            refreshTask.lastAccessTime = System.currentTimeMillis();
            ScheduledFuture<?> future = JetCacheExecutor.heavyIOExecutor().scheduleWithFixedDelay(
                    refreshTask, refreshMillis, refreshMillis, TimeUnit.MILLISECONDS);
            refreshTask.future = future;
            return refreshTask;
        });
        task.lastAccessTime = System.currentTimeMillis();
    }

    private Object getTaskId(K key) {
        Cache concreteCache = concreteCache();
        if (concreteCache instanceof AbstractEmbeddedCache) {
            return ((AbstractEmbeddedCache) concreteCache).buildKey(key);
        }
        if (concreteCache instanceof AbstractExternalCache) {
            byte[] rawKey = ((AbstractExternalCache) concreteCache).buildKey(key);
            return ByteBuffer.wrap(rawKey);
        }
        logger.error("can't getTaskId from " + concreteCache.getClass());
        return key;
    }

    private boolean isMultiLevelCache() {
        Cache current = getTargetCache();
        while (current instanceof ProxyCache) {
            current = ((ProxyCache) current).getTargetCache();
        }
        return current instanceof MultiLevelCache;
    }

    @SuppressWarnings("unchecked")
    private ConsistentRedisCache<K, V> consistentRedisCache() {
        Cache current = cache;
        while (current instanceof ProxyCache) {
            current = ((ProxyCache) current).getTargetCache();
        }
        if (current instanceof ConsistentRedisCache) {
            return (ConsistentRedisCache<K, V>) current;
        }
        throw new CacheException("ConsistencyRefreshCache target is not ConsistentRedisCache: "
                + current.getClass().getName());
    }

    class ConsistencyRefreshTask implements Runnable {
        private final Object taskId;
        private final K key;
        private final CacheLoader<K, V> loader;

        private volatile long lastAccessTime;
        private ScheduledFuture<?> future;

        ConsistencyRefreshTask(Object taskId, K key, CacheLoader<K, V> loader) {
            this.taskId = taskId;
            this.key = key;
            this.loader = loader;
        }

        private void cancel() {
            logger.debug("cancel consistency refresh: {}", key);
            if (future != null) {
                future.cancel(false);
            }
            consistencyTaskMap.remove(taskId);
        }

        /**
         * Runs one refresh load with write-side consistency.
         *
         * <p>PUT normally clears the Redis write owner itself. The finally block is only the
         * defensive exit for loader failures, veto/null branches, or unexpected cache failures.</p>
         */
        private boolean load() throws Throwable {
            CacheLoader<K, V> currentLoader = loader == null ? config.getLoader() : loader;
            if (currentLoader == null) {
                return false;
            }
            currentLoader = CacheUtil.createProxyLoader(cache, currentLoader, eventConsumer);
            ConsistentRedisCache<K, V> consistentCache = consistentRedisCache();
            VersionContext context = null;
            boolean putAttempted = false;
            try {
                context = consistentCache.beginWriteUpdate(key, 0, null);
                V value = currentLoader.load(key);
                if (needUpdate(value, currentLoader)) {
                    putAttempted = true;
                    CacheResult result = cache.PUT(key, value);
                    if (!result.isSuccess()) {
                        logger.warn("consistency refresh put failed, key={}, result={}", key, result);
                        return false;
                    }
                    return true;
                }
                if (!putAttempted) {
                    removeWithRetry();
                }
                return true;
            } finally {
                if (context != null) {
                    try {
                        consistentCache.endWriteUpdate(context);
                    } finally {
                        ConsistencyCacheContext.pop(context);
                    }
                }
            }
        }

        private void removeWithRetry() {
            CacheResult lastResult = null;
            for (int attempt = 0; attempt <= REMOVE_RETRY_TIMES; attempt++) {
                if (attempt > 0) {
                    sleepBeforeRemoveRetry(attempt);
                }
                lastResult = cache.REMOVE(key);
                if (lastResult.isSuccess()) {
                    return;
                }
            }
            throw new CacheException("consistency refresh remove failed after "
                    + REMOVE_RETRY_TIMES + " retries, key=" + key + ", result=" + lastResult);
        }

        private void sleepBeforeRemoveRetry(int attempt) {
            try {
                TimeUnit.MILLISECONDS.sleep(REMOVE_RETRY_DELAY_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CacheException("consistency refresh remove retry interrupted, key=" + key
                        + ", attempt=" + attempt, e);
            }
        }

        private void externalLoad() throws Throwable {
            ConsistentRedisCache<K, V> target = consistentRedisCache();
            ConsistencyRedisExecutor executor = target.unwrap(ConsistencyRedisExecutor.class);
            // These are already physical keys. JetCache's public GET/PUT would add
            // the business prefix a second time and make metadata visible as data.
            byte[] physical = target.cacheKey(key);
            byte[] timestampKey = VersionKeyGenerator.refreshTimestampKey(physical);
            if (executor.get(timestampKey) != null) {
                if (multiLevelCache) {
                    refreshUpperCaches(key);
                }
                return;
            }

            RefreshPolicy policy = config.getRefreshPolicy();
            if (policy == null || policy.getRefreshMillis() <= 0) {
                return;
            }
            long interval = policy.getRefreshMillis();
            // A zero-millisecond Redis lease would disappear inside the acquisition script.
            long timeout = policy.getRefreshLockTimeoutMillis() > 0 ? policy.getRefreshLockTimeoutMillis() : interval;
            byte[] lockKey = VersionKeyGenerator.refreshLockKey(physical);
            byte[] lockVersionKey = VersionKeyGenerator.refreshLockVersionKey(physical);
            String owner = UUID.randomUUID().toString();
            // Use the executor's existing atomic lease primitives on a separate owner set.
            // Even after a timeout, finally can release only this contender's own token.
            WriteSnapshot lease = executor.beginWrite(lockVersionKey, lockKey, owner,
                    System.currentTimeMillis(), timeout, timeout, timeout);
            try {
                if (lease.isHadActiveWrite()) {
                    if (multiLevelCache) {
                        JetCacheExecutor.heavyIOExecutor().schedule(
                                () -> refreshUpperCaches(key), interval / 5, TimeUnit.MILLISECONDS);
                    }
                    return;
                }
                // Another instance may have finished between our first check and acquisition.
                // Let Redis expire the timestamp so JVM clock skew cannot suppress refresh.
                if (executor.get(timestampKey) == null && load()) {
                    byte[] timestamp = Long.toString(System.currentTimeMillis()).getBytes(StandardCharsets.US_ASCII);
                    executor.putIfAbsent(timestampKey, timestamp, interval);
                }
            } finally {
                executor.endWrite(lockKey, owner, System.currentTimeMillis(), timeout, timeout);
            }
        }

        private void refreshUpperCaches(K key) {
            MultiLevelCache<K, V> targetCache = (MultiLevelCache<K, V>) getTargetCache();
            Cache[] caches = targetCache.caches();
            int len = caches.length;

            CacheGetResult cacheGetResult = caches[len - 1].GET(key);
            if (!cacheGetResult.isSuccess()) {
                return;
            }
            for (int i = 0; i < len - 1; i++) {
                caches[i].PUT(key, cacheGetResult.getValue());
            }
        }

        @Override
        public void run() {
            try {
                if (config.getRefreshPolicy() == null || (loader == null && config.getLoader() == null)) {
                    cancel();
                    return;
                }
                long now = System.currentTimeMillis();
                long stopAfterLastAccessMillis = config.getRefreshPolicy().getStopRefreshAfterLastAccessMillis();
                if (stopAfterLastAccessMillis > 0 && lastAccessTime + stopAfterLastAccessMillis < now) {
                    logger.debug("cancel consistency refresh: {}", key);
                    cancel();
                    return;
                }
                logger.debug("consistency refresh key: {}", key);
                Cache concreteCache = concreteCache();
                if (concreteCache instanceof AbstractExternalCache) {
                    externalLoad();
                } else {
                    load();
                }
            } catch (Throwable e) {
                logger.error("consistency refresh error: key=" + key, e);
            }
        }
    }
}
