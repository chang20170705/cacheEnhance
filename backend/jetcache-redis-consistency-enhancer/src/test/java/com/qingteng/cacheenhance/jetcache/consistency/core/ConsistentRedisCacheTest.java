// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheLoader;
import com.alicp.jetcache.CacheResult;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.TestCacheFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsistentRedisCacheTest {

    @Test
    void resultValidationIgnoresOtherParametersAndQuotedStrings() {
        assertFalse(ConsistencyCacheOperationService.containsResultReference("#resultId"));
        assertFalse(ConsistencyCacheOperationService.containsResultReference("'#result' + #id"));
        assertTrue(ConsistencyCacheOperationService.containsResultReference("#result.id"));
        assertTrue(ConsistencyCacheOperationService.containsResultReference("#x != null && #result"));
    }

    @Test
    void writeScopeDoesNotApplyToAnotherCacheWithSameKey() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> a = TestCacheFactory.newCache(executor);
        ConsistentRedisCache<String, String> b = TestCacheFactory.newCache(executor, cfg -> cfg.setKeyPrefix("b:"));
        VersionContext writer = a.beginWriteUpdate("id", 0, null);
        try {
            assertTrue(b.PUT("id", "other").isSuccess());
            assertEquals(1, executor.markerCount(a.writeMarkerKey("id")));
            assertTrue(a.PUT("id", "first").isSuccess());
            assertEquals("other", b.get("id"));
            assertEquals("first", a.get("id"));
        } finally {
            a.endWriteUpdate(writer);
            ConsistencyCacheContext.pop(writer);
        }
        assertEquals(0, executor.markerCount(a.writeMarkerKey("id")));
    }

    @Test
    void failedInitialReadCannotDowngradeToDirectWrite() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor() {
            @Override
            public byte[] get(byte[] key) {
                throw new IllegalStateException("unavailable");
            }
        };
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        assertEquals("db", client(cache).computeIfAbsent("k", key -> "db"));
        assertEquals(0, executor.count("casPut:DIRECT_PUT"));
        assertEquals(0, executor.count("casPut:READ_LOAD"));
    }

    @AfterEach
    void tearDown() {
        ConsistencyCacheContext.clear();
    }

    @Test
    @DisplayName("场景：@Cached miss 读回源；方式：内存 Redis 计数校验 C1 原子 readSnapshot、C2 走 READ_LOAD CAS，不递增 version")
    void cachedMissReadsVersionButDoesNotIncrement() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);

        String value = client(cache).computeIfAbsent("user:1", key -> "db-value", true);

        assertEquals("db-value", value);
        assertEquals(1, executor.count("readSnapshot"));
        assertEquals(0, executor.count("readVersion"));
        assertEquals(0, executor.count("hasActiveWrite"));
        assertEquals(0, executor.count("incrVersion"));
        assertEquals(1, executor.count("casPut:READ_LOAD"));
        assertEquals("db-value", cache.get("user:1"));
    }

    @Test
    @DisplayName("场景：无 ThreadLocal 的直接 put；方式：内存 Redis 计数校验 P1 先 incrVersion、P2 再 DIRECT_PUT CAS")
    void directPutIncrementsVersionBeforeCasPut() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);

        cache.put("user:1", "direct");

        assertEquals(1, executor.count("incrVersion"));
        assertEquals(1, executor.count("casPut:DIRECT_PUT"));
        assertEquals("direct", cache.get("user:1"));
    }

    @Test
    @DisplayName("场景：无 ThreadLocal 的直接 put 在 value 编码阶段失败；方式：让 encoder 抛异常，校验 P1 已创建的 writeMarker 被补偿清理")
    void directPutEncodingFailureCleansWriteMarker() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor,
                config -> config.setValueEncoder(value -> {
                    throw new IllegalStateException("encode failed");
                }));

        CacheResult result = cache.PUT("user:1", "direct");

        assertFalse(result.isSuccess());
        assertEquals(1, executor.count("beginWrite"));
        assertEquals(1, executor.count("endWrite"));
        assertEquals(0, executor.markerCount(cache.writeMarkerKey("user:1")));
    }

    @Test
    @DisplayName("场景：@CacheUpdate 写入；方式：手动 beginWriteUpdate 模拟 U1，put 模拟 U2，校验复用上下文 version，且写侧 Lua 已清理 marker 后 finally 不再 endWrite")
    void writeUpdateUsesExistingContextVersionWithoutSecondIncrement() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);

        VersionContext context = cache.beginWriteUpdate("user:1", 0, null);
        try {
            cache.put("user:1", "updated");
        } finally {
            cache.endWriteUpdate(context);
            ConsistencyCacheContext.pop(context);
        }

        assertEquals(1, executor.count("incrVersion"));
        assertEquals(1, executor.count("casPut:WRITE_UPDATE"));
        assertEquals(0, executor.count("endWrite"));
        assertEquals(0, executor.markerCount(cache.writeMarkerKey("user:1")));
        assertEquals("updated", cache.get("user:1"));
        assertTrue(ConsistencyCacheContext.isEmpty());
    }

    @Test
    @DisplayName("场景：@CacheUpdate 方法异常未进入最终 put；方式：beginWriteUpdate 后直接 endWriteUpdate，校验只在需要兜底时调用 endWrite 清理 marker")
    void writeUpdateWithoutFinalPutUsesEndWriteFallback() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);

        VersionContext context = cache.beginWriteUpdate("user:1", 0, null);
        try {
            cache.endWriteUpdate(context);
        } finally {
            ConsistencyCacheContext.pop(context);
        }

        assertEquals(1, executor.count("endWrite"));
        assertEquals(0, executor.markerCount(cache.writeMarkerKey("user:1")));
        assertTrue(ConsistencyCacheContext.isEmpty());
    }

    @Test
    @DisplayName("场景：@CacheUpdate 最终 PUT 丢失 WRITE_UPDATE 上下文；方式：仅压入 update 调用链上下文后 put，校验 fail closed 执行 invalidate 且不走 DIRECT_PUT")
    void cacheUpdatePutWithoutWriteContextInvalidatesInsteadOfDirectPut() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        ConsistencyCacheContext.CacheUpdateInvocation invocation =
                ConsistencyCacheContext.pushCacheUpdateInvocation(Collections.singleton(
                        ConsistencyCacheContext.expectedUpdate(cache, "user:1")));

        try {
            cache.put("user:1", "stale-update");
        } finally {
            ConsistencyCacheContext.popCacheUpdateInvocation(invocation);
        }

        assertEquals(0, executor.count("casPut:DIRECT_PUT"));
        assertEquals(1, executor.count("invalidate"));
        assertFalse(cache.GET("user:1").isSuccess());
        assertTrue(ConsistencyCacheContext.isEmpty());
    }

    @Test
    @DisplayName("场景：@CacheUpdate 最终 PUT key 与 U1 key 不一致；方式：active update 记录 expected key 后写 other key，校验不允许 fallback direct put")
    void cacheUpdatePutWithMismatchedKeyInvalidatesInsteadOfDirectPut() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        VersionContext update = cache.beginWriteUpdate("expected", 0, null);
        ConsistencyCacheContext.CacheUpdateInvocation invocation =
                ConsistencyCacheContext.pushCacheUpdateInvocation(Collections.singleton(
                        ConsistencyCacheContext.expectedUpdate(cache, "expected")));

        try {
            cache.put("other", "stale-update");
        } finally {
            ConsistencyCacheContext.popCacheUpdateInvocation(invocation);
            ConsistencyCacheContext.pop(update);
        }

        assertEquals(0, executor.count("casPut:DIRECT_PUT"));
        assertEquals(1, executor.count("invalidate"));
        assertFalse(cache.GET("other").isSuccess());
        assertTrue(ConsistencyCacheContext.isEmpty());
    }

    @Test
    @DisplayName("场景：@Cached 与 @CacheUpdate 并发，C1 在 U1 前、C2 在 U2 后；方式：CountDownLatch 阻塞 loader，校验旧回源不覆盖新值")
    void cachedC1BeforeUpdateAndC2AfterUpdateDoesNotOverwriteUpdatedValue() throws Exception {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        CountDownLatch loaderEntered = new CountDownLatch(1);
        CountDownLatch updateDone = new CountDownLatch(1);
        AtomicReference<String> loaded = new AtomicReference<>();

        Thread cached = new Thread(() -> loaded.set(client(cache).computeIfAbsent("user:1", key -> {
            loaderEntered.countDown();
            await(updateDone);
            return "old-db-value";
        }, true)));
        cached.start();

        assertTrue(loaderEntered.await(2, TimeUnit.SECONDS));
        VersionContext context = cache.beginWriteUpdate("user:1", 0, null);
        try {
            cache.put("user:1", "new-db-value");
        } finally {
            ConsistencyCacheContext.pop(context);
        }
        updateDone.countDown();
        cached.join(2000);

        assertEquals("old-db-value", loaded.get());
        assertEquals("new-db-value", cache.get("user:1"));
    }

    @Test
    @DisplayName("场景：@Cached 与 @CacheInvalidate 并发，C1 在 I2 前、C2 在 I2 后；方式：CountDownLatch 控制 invalidate 先完成，校验旧回源 CAS 失败")
    void cachedC1BeforeInvalidateAndC2AfterInvalidateLeavesCacheEmpty() throws Exception {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        CountDownLatch loaderEntered = new CountDownLatch(1);
        CountDownLatch invalidateDone = new CountDownLatch(1);

        Thread cached = new Thread(() -> client(cache).computeIfAbsent("user:1", key -> {
            loaderEntered.countDown();
            await(invalidateDone);
            return "old-db-value";
        }, true));
        cached.start();

        assertTrue(loaderEntered.await(2, TimeUnit.SECONDS));
        cache.remove("user:1");
        invalidateDone.countDown();
        cached.join(2000);

        assertFalse(cache.GET("user:1").isSuccess());
    }

    @Test
    @DisplayName("场景：两个 @CacheUpdate 同 key 交错，旧 U1 早于新 U1 但旧 U2 晚于新 U2；方式：手动压栈两个 WRITE_UPDATE 上下文，校验旧写冲突后删除兜底")
    void updateUpdateInterleavingDoesNotLeaveOlderValue() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);

        VersionContext older = cache.beginWriteUpdate("user:1", 0, null);
        VersionContext newer = cache.beginWriteUpdate("user:1", 0, null);
        try {
            cache.put("user:1", "newer");
            ConsistencyCacheContext.pop(newer);
            cache.put("user:1", "older");
        } finally {
            ConsistencyCacheContext.pop(older);
            ConsistencyCacheContext.clear();
        }

        CacheGetResult<String> result = cache.GET("user:1");
        assertFalse(result.isSuccess());
    }

    @Test
    @DisplayName("场景：@CacheUpdate 在 U1 前发现已有其他写操作；方式：先开启 older marker，再开启 newer，校验 newer 最终跳过 CAS 并只执行删除缓存/结束 marker 小脚本")
    void cacheUpdateSeenActiveWriterDeletesWithoutCasPut() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        cache.put("user:1", "old-cache");

        VersionContext older = cache.beginWriteUpdate("user:1", 0, null);
        VersionContext newer = cache.beginWriteUpdate("user:1", 0, null);
        try {
            cache.put("user:1", "newer");
        } finally {
            ConsistencyCacheContext.pop(newer);
            ConsistencyCacheContext.pop(older);
            ConsistencyCacheContext.clear();
        }

        assertEquals(0, executor.count("casPut:WRITE_UPDATE"));
        assertEquals(1, executor.count("invalidateAndEndWrite"));
        assertFalse(cache.GET("user:1").isSuccess());
        assertEquals(1, executor.markerCount(cache.writeMarkerKey("user:1")));
    }

    @Test
    @DisplayName("场景：@CacheUpdate 与 @CacheInvalidate 交错，U1 后 I2 先完成再 U2；方式：手动 update 上下文加 remove，校验不留下旧 update 值")
    void updateInvalidateInterleavingLeavesNoStaleValue() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);

        VersionContext update = cache.beginWriteUpdate("user:1", 0, null);
        try {
            cache.remove("user:1");
            cache.put("user:1", "stale-update");
        } finally {
            ConsistencyCacheContext.pop(update);
        }

        assertFalse(cache.GET("user:1").isSuccess());
    }

    @Test
    @DisplayName("场景：多个 @CacheInvalidate 同 key 连续执行；方式：直接 remove 两次，校验删除幂等且 version 单调推进")
    void invalidateInvalidateIsIdempotentAndOnlyAdvancesVersion() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);

        cache.put("user:1", "value");
        cache.remove("user:1");
        cache.remove("user:1");

        assertFalse(cache.GET("user:1").isSuccess());
        assertEquals(3, executor.version(cache.versionKey("user:1")));
    }

    @Test
    @DisplayName("场景：直接 put 与 @Cached 并发，P1/P2 位于 C1 与 C2 之间；方式：CountDownLatch 控制 direct put 先完成，校验读回源不覆盖直接写")
    void directPutBetweenCachedC1AndC2DoesNotGetOverwrittenByReadLoad() throws Exception {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        CountDownLatch loaderEntered = new CountDownLatch(1);
        CountDownLatch directPutDone = new CountDownLatch(1);

        Thread cached = new Thread(() -> client(cache).computeIfAbsent("user:1", key -> {
            loaderEntered.countDown();
            await(directPutDone);
            return "old-db-value";
        }, true));
        cached.start();

        assertTrue(loaderEntered.await(2, TimeUnit.SECONDS));
        cache.put("user:1", "direct-value");
        directPutDone.countDown();
        cached.join(2000);

        assertEquals("direct-value", cache.get("user:1"));
    }

    @Test
    @DisplayName("场景：@Cached miss 在读取 version 时已发现写操作；方式：预先 beginWrite 留下 marker，校验回源后 Java 层直接跳过 READ_LOAD CAS")
    void cachedMissSeenWriteMarkerSkipsCasPut() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        executor.beginWrite(cache.versionKey("user:1"), cache.writeMarkerKey("user:1"), "writer",
                System.currentTimeMillis(), TimeUnit.MINUTES.toMillis(1), TimeUnit.SECONDS.toMillis(90),
                TimeUnit.MINUTES.toMillis(6));

        String loaded = client(cache).computeIfAbsent("user:1", key -> "possibly-stale-db-value", true);

        assertEquals("possibly-stale-db-value", loaded);
        assertFalse(cache.GET("user:1").isSuccess());
        assertEquals(1, executor.count("readSnapshot"));
        assertEquals(0, executor.count("casPut:READ_LOAD"));
    }

    @Test
    @DisplayName("场景：写进程宕机遗留 writeMarker；方式：beginWrite 后不 endWrite，等待 marker timeout 过期，再 @Cached miss 回源并成功写缓存")
    void expiredWriteMarkerAllowsCachedLoadToWriteAgain() throws Exception {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor, config -> {
            config.setWriteMarkerTimeout(Duration.ofMillis(30));
            config.setWriteMarkerKeyTtl(Duration.ofMillis(200));
        });
        executor.beginWrite(cache.versionKey("user:1"), cache.writeMarkerKey("user:1"), "dead-owner",
                System.currentTimeMillis(), 30, 200, TimeUnit.MINUTES.toMillis(6));

        Thread.sleep(60);
        String loaded = client(cache).computeIfAbsent("user:1", key -> "recovered-db-value", true);

        assertEquals("recovered-db-value", loaded);
        assertEquals("recovered-db-value", cache.get("user:1"));
        assertEquals(0, executor.markerCount(cache.writeMarkerKey("user:1")));
        assertEquals(1, executor.count("casPut:READ_LOAD"));
    }

    @Test
    @DisplayName("场景：removeAll 批量入口；方式：单 key 集合调用 removeAll，校验收敛到单 key invalidate 且不影响其他 key")
    void removeAllConvergesToSingleKeyInvalidate() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        cache.put("a", "1");
        cache.put("b", "2");

        cache.removeAll(Collections.singleton("a"));

        assertFalse(cache.GET("a").isSuccess());
        assertEquals("2", cache.get("b"));
    }

    @Test
    @DisplayName("场景：loader veto/unless 类边界；方式：CacheLoader.vetoCacheUpdate 返回 true，校验不写缓存且 READ_LOAD 上下文清理")
    void vetoSkipsCacheWriteAndClearsReadContext() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);

        String value = client(cache).computeIfAbsent("user:1", new CacheLoader<String, String>() {
            @Override
            public String load(String key) {
                return "vetoed";
            }

            @Override
            public boolean vetoCacheUpdate() {
                return true;
            }
        }, true);

        assertEquals("vetoed", value);
        assertFalse(cache.GET("user:1").isSuccess());
        assertTrue(ConsistencyCacheContext.isEmpty());
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(2, TimeUnit.SECONDS)) {
                throw new AssertionError("timeout waiting for latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static Cache<String, String> client(ConsistentRedisCache<String, String> cache) {
        return new ConsistencyComputeIfAbsentCache<>(cache);
    }
}
