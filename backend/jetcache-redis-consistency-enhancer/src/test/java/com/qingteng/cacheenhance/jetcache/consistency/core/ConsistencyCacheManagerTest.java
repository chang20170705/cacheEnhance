package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheBuilder;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.RefreshCache;
import com.alicp.jetcache.RefreshPolicy;
import com.alicp.jetcache.SimpleProxyCache;
import com.alicp.jetcache.anno.CacheConsts;
import com.alicp.jetcache.anno.CacheType;
import com.alicp.jetcache.template.CacheBuilderTemplate;
import com.alicp.jetcache.template.QuickConfig;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.JavaSerialization;
import com.qingteng.cacheenhance.jetcache.core.CacheConvertContext;
import com.qingteng.cacheenhance.jetcache.core.CacheConvertPhase;
import com.qingteng.cacheenhance.jetcache.core.JetCacheEnhancerCacheConverter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsistencyCacheManagerTest {

    @Test
    @DisplayName("场景：CacheManager 通过 converter 接管一致性 refresh 包装；方式：QuickConfig 创建 refresh cache 后检查外层 computeIfAbsent proxy、内层 ConsistencyRefreshCache，且无原生 RefreshCache")
    void consistencyCacheManagerWrapsRefreshWithoutNativeDoubleWrapping() {
        ConsistencyCacheManager manager = newManager(new InMemoryConsistencyRedisExecutor());

        Cache<String, String> cache = manager.getOrCreateCache(QuickConfig
                .newBuilder(CacheConsts.DEFAULT_AREA, "refreshWrap")
                .cacheType(CacheType.REMOTE)
                .refreshPolicy(RefreshPolicy.newPolicy(1, TimeUnit.SECONDS))
                .build());

        assertTrue(cache instanceof ConsistencyComputeIfAbsentCache);
        Cache<String, String> refresh = ((ProxyCache<String, String>) cache).getTargetCache();
        assertTrue(refresh instanceof ConsistencyRefreshCache);
        Cache<String, String> target = ((ProxyCache<String, String>) refresh).getTargetCache();
        assertFalse(target instanceof RefreshCache);
        assertTrue(target instanceof ConsistentRedisCache);
    }

    @Test
    @DisplayName("场景：CacheManager 对一致性 remote 统一套 computeIfAbsent proxy；方式：QuickConfig 创建普通 remote cache 后校验 computeIfAbsent 走 READ_LOAD 标记")
    void consistencyCacheManagerWrapsComputeIfAbsentProxy() {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistencyCacheManager manager = newManager(executor);

        Cache<String, String> cache = manager.getOrCreateCache(QuickConfig
                .newBuilder(CacheConsts.DEFAULT_AREA, "computeWrap")
                .cacheType(CacheType.REMOTE)
                .build());

        assertTrue(cache instanceof ConsistencyComputeIfAbsentCache);
        assertEquals("v1", cache.computeIfAbsent("u1", key -> "v1"));
        assertEquals(1, executor.count("readSnapshot"));
        assertEquals(1, executor.count("casPut:READ_LOAD"));
    }

    @Test
    @DisplayName("场景：原生 @CacheRefresh 被一致性 refresh 接管；方式：触发真实刷新任务并断言刷新写入走 beginWrite 与 WRITE_UPDATE CAS")
    void consistencyRefreshTaskWritesThroughWriteUpdateProtocol() throws Exception {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        ConsistencyCacheManager manager = newManager(executor);
        AtomicReference<String> source = new AtomicReference<>("v1");

        Cache<String, String> cache = manager.getOrCreateCache(QuickConfig
                .newBuilder(CacheConsts.DEFAULT_AREA, "refreshWrite")
                .cacheType(CacheType.REMOTE)
                .refreshPolicy(RefreshPolicy.newPolicy(40, TimeUnit.MILLISECONDS)
                        .refreshLockTimeout(500, TimeUnit.MILLISECONDS)
                        .stopRefreshAfterLastAccess(1, TimeUnit.SECONDS))
                .build());

        assertEquals("v1", cache.computeIfAbsent("u1", key -> source.get()));
        source.set("v2");

        assertEventually(() -> executor.count("beginWrite") > 0
                && executor.count("casPut:WRITE_UPDATE") > 0
                && "v2".equals(cache.get("u1")));
        cache.close();
    }

    @Test
    @DisplayName("场景：原生 @CacheRefresh loader 返回 null 时删除旧缓存；方式：让前两次 REMOVE 失败，校验延迟重试后第三次 REMOVE 成功并清空旧值")
    void consistencyRefreshRetriesRemoveWhenLoaderReturnsNull() throws Exception {
        RetryRemoveExecutor executor = new RetryRemoveExecutor(2);
        ConsistencyCacheManager manager = newManager(executor);
        AtomicReference<String> source = new AtomicReference<>("v1");

        Cache<String, String> cache = manager.getOrCreateCache(QuickConfig
                .newBuilder(CacheConsts.DEFAULT_AREA, "refreshRemoveRetry")
                .cacheType(CacheType.REMOTE)
                .refreshPolicy(RefreshPolicy.newPolicy(40, TimeUnit.MILLISECONDS)
                        .refreshLockTimeout(500, TimeUnit.MILLISECONDS)
                        .stopRefreshAfterLastAccess(1, TimeUnit.SECONDS))
                .build());

        assertEquals("v1", cache.computeIfAbsent("u1", key -> source.get()));
        source.set(null);

        assertEventually(() -> executor.count("invalidate") >= 3 && !cache.GET("u1").isSuccess());
        cache.close();
    }

    @Test
    @DisplayName("场景：原生 @CacheRefresh 刷新 PUT 失败；方式：让 WRITE_UPDATE CAS 返回失败，校验 refresh timestamp 不会被推进")
    void consistencyRefreshDoesNotAdvanceTimestampWhenPutFails() throws Exception {
        FailWriteUpdateExecutor executor = new FailWriteUpdateExecutor();
        ConsistencyCacheManager manager = newManager(executor);
        AtomicReference<String> source = new AtomicReference<>("v1");

        Cache<String, String> cache = manager.getOrCreateCache(QuickConfig
                .newBuilder(CacheConsts.DEFAULT_AREA, "refreshPutFailure")
                .cacheType(CacheType.REMOTE)
                .refreshPolicy(RefreshPolicy.newPolicy(40, TimeUnit.MILLISECONDS)
                        .refreshLockTimeout(500, TimeUnit.MILLISECONDS)
                        .stopRefreshAfterLastAccess(1, TimeUnit.SECONDS))
                .build());

        assertEquals("v1", cache.computeIfAbsent("u1", key -> source.get()));
        source.set("v2");

        ConsistentRedisCache<String, String> consistentCache = unwrapConsistentCache(cache);
        byte[] timestampKey = VersionKeyGenerator.refreshTimestampKey(consistentCache.cacheKey("u1"));
        assertEventually(() -> executor.count("casPut:WRITE_UPDATE") > 0 && executor.count("endWrite") > 0);
        assertNull(executor.get(timestampKey));
        cache.close();
    }

    @Test
    void configuredLoaderRegistersRefreshForGetAndGetAll() throws Exception {
        InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        AtomicReference<String> source = new AtomicReference<>("A");
        Cache<String, String> cache = newManager(executor).getOrCreateCache(QuickConfig
                .newBuilder(CacheConsts.DEFAULT_AREA, "refreshReads")
                .cacheType(CacheType.REMOTE)
                .refreshPolicy(RefreshPolicy.newPolicy(40, TimeUnit.MILLISECONDS)
                        .refreshLockTimeout(500, TimeUnit.MILLISECONDS)
                        .stopRefreshAfterLastAccess(3, TimeUnit.SECONDS))
                .loader(key -> source.get())
                .build());
        try {
            assertEquals("A", cache.get("one"));
            assertEquals("A", cache.getAll(java.util.Collections.singleton("two")).get("two"));
            source.set("B");
            assertEventually(() -> "B".equals(cache.GET("one").getValue())
                    && "B".equals(cache.GET("two").getValue()));
        } finally {
            cache.close();
        }
    }

    @Test
    void customDecoratorCannotHideUnprotectedLoadingWrapper() {
        JetCacheEnhancerCacheConverter custom = new JetCacheEnhancerCacheConverter() {
            @Override public int getOrder() { return -1; }
            @Override public CacheConvertPhase phase() { return CacheConvertPhase.BEFORE_STANDARD_WRAPPERS; }
            @Override public boolean supports(CacheConvertContext ctx, Cache<?, ?> c) { return true; }
            @Override public Cache<?, ?> convert(CacheConvertContext ctx, Cache<?, ?> c) {
                return new SimpleProxyCache<>(c);
            }
        };
        InMemoryConsistencyRedisExecutor redis = new InMemoryConsistencyRedisExecutor();
        ConsistencyCacheManager manager = newManager(redis);
        manager.setCacheConverters(java.util.Arrays.asList(custom, new ConsistencyRefreshCacheConverter(),
                new ConsistencyComputeIfAbsentCacheConverter()));
        AtomicReference<Cache<String, String>> caller = new AtomicReference<>();
        Cache<String, String> cache = manager.getOrCreateCache(QuickConfig
                .newBuilder(CacheConsts.DEFAULT_AREA, "custom-proxy:")
                .cacheType(CacheType.REMOTE).loader(key -> {
                    assertTrue(caller.get().PUT((String) key, "B").isSuccess());
                    return "A";
                }).build());
        caller.set(cache);
        assertEquals("A", cache.get("k"));
        assertEquals("B", cache.get("k"));
        assertEquals(1, redis.count("casPut:READ_LOAD"));
    }

    private ConsistencyCacheManager newManager(InMemoryConsistencyRedisExecutor executor) {
        ConsistencyCacheManager manager = new ConsistencyCacheManager(java.util.Arrays.asList(
                new ConsistencyRefreshCacheConverter(),
                new ConsistencyComputeIfAbsentCacheConverter()));
        Map<String, CacheBuilder> localBuilders = new HashMap<>();
        Map<String, CacheBuilder> remoteBuilders = new HashMap<>();
        remoteBuilders.put(CacheConsts.DEFAULT_AREA, builder(executor));
        manager.setCacheBuilderTemplate(new CacheBuilderTemplate(false, localBuilders, remoteBuilders));
        return manager;
    }

    private ConsistencyRedisCacheBuilder<?> builder(InMemoryConsistencyRedisExecutor executor) {
        ConsistencyRedisCacheBuilder<?> builder = ConsistencyRedisCacheBuilder.createConsistencyRedisCacheBuilder();
        builder.getConfig().setKeyPrefix("manager:");
        builder.getConfig().setExpireAfterWriteInMillis(TimeUnit.MINUTES.toMillis(5));
        builder.getConfig().setValueEncoder(JavaSerialization::serialize);
        builder.getConfig().setValueDecoder(bytes -> JavaSerialization.deserialize((byte[]) bytes));
        builder.getConfig().setRedisExecutor(executor);
        return builder;
    }

    @SuppressWarnings("unchecked")
    private ConsistentRedisCache<String, String> unwrapConsistentCache(Cache<String, String> cache) {
        Cache<String, String> current = cache;
        while (current instanceof ProxyCache) {
            current = ((ProxyCache<String, String>) current).getTargetCache();
        }
        return (ConsistentRedisCache<String, String>) current;
    }

    private void assertEventually(Condition condition) throws Exception {
        long deadline = System.currentTimeMillis() + 3000;
        AssertionError last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                assertTrue(condition.matches());
                return;
            } catch (AssertionError e) {
                last = e;
                Thread.sleep(20);
            }
        }
        if (last != null) {
            throw last;
        }
    }

    private interface Condition {
        boolean matches() throws Exception;
    }

    private static class RetryRemoveExecutor extends InMemoryConsistencyRedisExecutor {
        private final AtomicInteger remainingFailures;

        RetryRemoveExecutor(int failures) {
            this.remainingFailures = new AtomicInteger(failures);
        }

        @Override
        public boolean invalidate(byte[] cacheKey,
                                  byte[] versionKey,
                                  byte[] writeMarkerKey,
                                  long versionTtlMillis,
                                  long nowMillis,
                                  long writeMarkerTimeoutMillis,
                                  long writeMarkerKeyTtlMillis) {
            if (remainingFailures.getAndUpdate(value -> value > 0 ? value - 1 : value) > 0) {
                return false;
            }
            return super.invalidate(cacheKey, versionKey, writeMarkerKey, versionTtlMillis, nowMillis,
                    writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis);
        }
    }

    private static class FailWriteUpdateExecutor extends InMemoryConsistencyRedisExecutor {
        @Override
        public CasPutOutcome casPut(byte[] cacheKey,
                                    byte[] versionKey,
                                    byte[] writeMarkerKey,
                                    long expectedVersion,
                                    String ownerId,
                                    byte[] value,
                                    long cacheTtlMillis,
                                    long versionTtlMillis,
                                    long nowMillis,
                                    long writeMarkerTimeoutMillis,
                                    long writeMarkerKeyTtlMillis,
                                    CasPutMode mode) {
            if (mode == CasPutMode.WRITE_UPDATE) {
                return super.casPut(cacheKey, versionKey, writeMarkerKey, -1L, ownerId, value, cacheTtlMillis,
                        versionTtlMillis, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis, mode);
            }
            return super.casPut(cacheKey, versionKey, writeMarkerKey, expectedVersion, ownerId, value, cacheTtlMillis,
                    versionTtlMillis, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis, mode);
        }
    }
}
