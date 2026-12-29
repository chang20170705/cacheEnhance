package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheInvokeException;
import com.alicp.jetcache.CacheLoader;
import com.alicp.jetcache.LoadingCache;
import com.alicp.jetcache.SimpleProxyCache;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.TestCacheFactory;
import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReadLoadScopeTest {
    private final InMemoryConsistencyRedisExecutor redis = new InMemoryConsistencyRedisExecutor();
    private final ConsistentRedisCache<String, String> raw = TestCacheFactory.newCache(redis);
    private final Cache<String, String> cache = new ConsistencyComputeIfAbsentCache<>(raw);

    private static <T> T inTransaction(Supplier<T> read) {
        boolean previous = TransactionSynchronizationManager.isActualTransactionActive();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            return read.get();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(previous);
        }
    }

    @Test
    void transactionBypassesHotEntriesForAllComputeOverloads() {
        assertTrue(raw.PUT("k", "committed").isSuccess());
        assertEquals("tx1", inTransaction(() -> cache.computeIfAbsent("k", key -> "tx1")));
        assertEquals("tx2", inTransaction(() -> cache.computeIfAbsent("k", key -> "tx2", false)));
        assertEquals("tx3", inTransaction(() -> cache.computeIfAbsent("k", key -> "tx3", true, 5, TimeUnit.SECONDS)));
        assertEquals("tx4", inTransaction(() -> cache.computeIfAbsent("miss", key -> "tx4")));
        assertEquals("committed", cache.computeIfAbsent("k", key -> "unexpected"));
        assertNull(raw.get("miss"));
        assertFalse(ReadLoadContext.isActive());
    }

    @Test
    void transactionalLoadingCacheLoadsEvenHotKeysAndPreservesBatchLoader() {
        assertTrue(raw.PUT("hit", "committed").isSuccess());
        raw.config().setLoader(new CacheLoader<String, String>() {
            @Override public String load(String key) {
                return "tx-single-" + key;
            }
            @Override public Map<String, String> loadAll(Set<String> keys) {
                Map<String, String> result = new HashMap<>();
                keys.forEach(key -> result.put(key, "tx-batch-" + key));
                return result;
            }
        });
        Cache<String, String> loading = new ConsistencyComputeIfAbsentCache<>(
                new SimpleProxyCache<>(new LoadingCache<>(raw)));
        assertEquals("tx-single-hit", inTransaction(() -> loading.get("hit")));
        Set<String> keys = new LinkedHashSet<>(Arrays.asList("hit", "miss"));
        Map<String, String> loaded = inTransaction(() -> loading.getAll(keys));
        assertEquals("tx-batch-hit", loaded.get("hit"));
        assertEquals("tx-batch-miss", loaded.get("miss"));
        assertEquals("committed", loading.get("hit"));
        assertNull(raw.get("miss"));
        assertFalse(ReadLoadContext.isActive());
    }

    @Test
    void transactionLoadNeverSharesUncommittedValueWithWaitingReader() throws Exception {
        raw.config().setCachePenetrationProtect(true);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CacheLoader<String, String> transactionLoader = key -> {
                started.countDown();
                assertTrue(release.await(10, TimeUnit.SECONDS));
                return "uncommitted";
            };
            Future<String> tx = pool.submit(() -> inTransaction(() -> cache.computeIfAbsent("k", transactionLoader)));
            assertTrue(started.await(3, TimeUnit.SECONDS));
            Future<String> outside = pool.submit(() -> cache.computeIfAbsent("k", key -> "committed"));
            assertEquals("committed", outside.get(3, TimeUnit.SECONDS));
            release.countDown();
            assertEquals("uncommitted", tx.get(3, TimeUnit.SECONDS));
            assertEquals("committed", raw.get("k"));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void transactionalFailuresPreserveOriginalLoaderCauses() {
        IOException checked = new IOException("load failed");
        raw.config().setLoader(key -> { throw checked; });
        Cache<String, String> loading = new ConsistencyComputeIfAbsentCache<>(new LoadingCache<>(raw));
        assertSame(checked, assertThrows(CacheInvokeException.class,
                () -> inTransaction(() -> loading.get("k"))).getCause());
        assertSame(checked, assertThrows(CacheInvokeException.class,
                () -> inTransaction(() -> loading.getAll(Collections.singleton("k")))).getCause());
        RuntimeException error = new IllegalStateException("plain function");
        assertSame(error, assertThrows(CacheInvokeException.class,
                () -> inTransaction(() -> cache.computeIfAbsent("k", key -> { throw error; }))).getCause());
        assertFalse(ReadLoadContext.isActive());
        assertNull(raw.get("k"));
    }

    @Test
    void sameKeyNestedFailureRestoresParentAndOuterFailureLeavesNoPendingState() {
        assertThrows(RuntimeException.class, () -> cache.computeIfAbsent("k", key -> {
            Object outer = ReadLoadContext.get(raw, key);
            Object frame = ReadLoadContext.currentFrame();
            assertNotNull(outer);
            assertNotNull(frame);
            assertThrows(RuntimeException.class, () -> cache.computeIfAbsent(key, inner -> {
                assertNotSame(frame, ReadLoadContext.currentFrame());
                throw new IllegalStateException("nested failure");
            }, false));
            assertSame(outer, ReadLoadContext.get(raw, key));
            assertSame(frame, ReadLoadContext.currentFrame());
            throw new IllegalStateException("outer failure");
        }, false, 10, TimeUnit.SECONDS));
        assertNull(ReadLoadContext.currentFrame());
        assertFalse(ReadLoadContext.isActive());
        assertTrue(cache.PUT("k", "new").isSuccess());
        assertEquals(1, redis.count("casPut:DIRECT_PUT"));
    }

    @Test
    void plainGetAfterInvalidateCannotReplaceOriginalSnapshot() {
        ConsistentRedisCache<String, String> writer = TestCacheFactory.newCache(redis);
        assertEquals("old", cache.computeIfAbsent("k", key -> {
            assertTrue(writer.remove(key));
            assertFalse(cache.GET(key).isSuccess());
            return "old";
        }));
        assertNull(raw.get("k"));
        assertEquals(0, redis.count("casPut:DIRECT_PUT"));
        assertFalse(ReadLoadContext.isActive());
    }

    @Test
    void batchLoadingThroughAdditionalProxyIsolatesEachKeyAndPreservesHits() {
        ConsistentRedisCache<String, String> writer = TestCacheFactory.newCache(redis);
        assertTrue(writer.PUT("hit", "cached").isSuccess());
        raw.config().setLoader(key -> {
            if ("changed".equals(key)) {
                assertTrue(writer.remove(key));
                assertFalse(raw.GET(key).isSuccess());
            }
            return "loaded-" + key;
        });
        Cache<String, String> loading = new ConsistencyComputeIfAbsentCache<>(
                new SimpleProxyCache<>(new LoadingCache<>(raw)));
        Map<String, String> loaded = loading.getAll(new LinkedHashSet<>(
                Arrays.asList("hit", "changed", "steady")));
        assertEquals("cached", loaded.get("hit"));
        assertEquals("loaded-changed", loaded.get("changed"));
        assertNull(raw.get("changed"));
        assertEquals("loaded-steady", raw.get("steady"));
        assertFalse(ReadLoadContext.isActive());
        assertEquals("loaded-single", loading.get("single"));
        assertEquals("loaded-single", raw.get("single"));
        assertEquals(1, redis.count("casPut:DIRECT_PUT"));
        assertFalse(ReadLoadContext.isActive());
    }

    @Test
    void nestedLoadCannotConsumeOuterWriteOrPublishRolledBackData() {
        VersionContext update = raw.beginWriteUpdate("k", 0, null);
        ConsistencyCacheContext.CacheUpdateInvocation invocation =
                ConsistencyCacheContext.pushCacheUpdateInvocation(Collections.singleton(
                        ConsistencyCacheContext.expectedUpdate(raw, "k")));
        try {
            assertEquals("uncommitted", cache.computeIfAbsent("k", key -> "uncommitted"));
            assertEquals(1, redis.markerCount(raw.writeMarkerKey("k")));
            assertNull(raw.get("k"));
        } finally {
            // Simulate a rollback. No final @CacheUpdate PUT should run.
            try {
                raw.endWriteUpdate(update);
            } finally {
                ConsistencyCacheContext.pop(update);
                ConsistencyCacheContext.popCacheUpdateInvocation(invocation);
            }
        }
        assertNull(raw.get("k"));
        assertEquals(0, redis.markerCount(raw.writeMarkerKey("k")));
        assertFalse(ReadLoadContext.isActive());
    }

    @Test
    void nestedUpdateMustPublishOrInvalidateBeforeOuterReadReturns() {
        ConsistentRedisCache<String, String> other = TestCacheFactory.newCache(redis);
        assertEquals("old", cache.computeIfAbsent("k", key -> {
            // Another client populated the previously empty key before this transaction began.
            assertTrue(other.PUT(key, "old").isSuccess());
            VersionContext update = raw.beginWriteUpdate(key, 0, null);
            ConsistencyCacheContext.CacheUpdateInvocation invocation =
                    ConsistencyCacheContext.pushCacheUpdateInvocation(Collections.singleton(
                            ConsistencyCacheContext.expectedUpdate(raw, key)));
            try {
                cache.put(key, "committed");
            } finally {
                try {
                    raw.endWriteUpdate(update);
                } finally {
                    ConsistencyCacheContext.pop(update);
                    ConsistencyCacheContext.popCacheUpdateInvocation(invocation);
                }
            }
            String afterWrite = other.get(key);
            assertTrue(afterWrite == null || "committed".equals(afterWrite));
            return "old";
        }));
        String afterRead = other.get("k");
        assertTrue(afterRead == null || "committed".equals(afterRead));
        assertEquals(0, redis.markerCount(raw.writeMarkerKey("k")));
        assertNull(ReadLoadContext.currentFrame());
    }

    @Test
    void unscopedApiDistinguishesCacheIdentityAndPinsFailedObservations() {
        Object a = new String("equal");
        Object b = new String("equal");
        ReadLoadContext.enter();
        try {
            ReadLoadContext.putIfAbsent(a, "k", null);
            ReadLoadContext.putIfAbsent(a, "k", "late");
            ReadLoadContext.putIfAbsent(b, "k", "other");
            assertNull(ReadLoadContext.get(a, "k"));
            assertEquals("other", ReadLoadContext.get(b, "k"));
        } finally {
            ReadLoadContext.exit();
        }
        assertFalse(ReadLoadContext.isActive());
    }
}
