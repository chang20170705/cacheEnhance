// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.integration;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CacheRefresh;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.aop.CachePointcut;
import com.alicp.jetcache.anno.config.EnableMethodCache;
import com.alicp.jetcache.anno.method.CacheInvokeConfig;
import com.alicp.jetcache.anno.method.CacheInvokeContext;
import com.alicp.jetcache.anno.support.CacheAnnoConfig;
import com.alicp.jetcache.anno.support.ConfigMap;
import com.alicp.jetcache.anno.support.ConfigProvider;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRefreshCache;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ReadSnapshot;
import com.qingteng.cacheenhance.jetcache.consistency.redis.WriteSnapshot;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.test.util.AopTestUtils;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(
        classes = RedisAnnotationTimingMatrixIntegrationTest.TestApplication.class,
        properties = {
                "jetcache.remote.default.type=redis.consistency",
                "jetcache.remote.default.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
                "jetcache.remote.default.keyPrefix=${JETCACHE_REDIS_KEY_PREFIX:it:consistency:20260509:}",
                "jetcache.remote.default.expireAfterWriteInMillis=60000",
                "jetcache.remote.default.valueEncoder=JAVA",
                "jetcache.remote.default.valueDecoder=JAVA",
                "jetcache.remote.default.keyConvertor=FASTJSON2",
                "jetcache.remote.default.versionTtlExtraInMillis=30000",
                "jetcache.remote.default.poolConfig.maxTotal=4"
        }
)
@Execution(ExecutionMode.SAME_THREAD)
class RedisAnnotationTimingMatrixIntegrationTest {

    private static final String RUN_ID = UUID.randomUUID().toString();

    @Autowired
    private CacheManager cacheManager;

    @Autowired
    private TimingService timingService;

    @Autowired
    private ConfigMap cacheConfigMap;

    @Autowired
    private ConfigProvider configProvider;

    @TestFactory
    @DisplayName("真实 JetCache 注解链路时序矩阵：通过测试侧 blocking executor 控制 C1/C2/U1/U2/I2")
    Stream<DynamicTest> jetCacheAnnotationTimingMatrix() {
        return Stream.of(
                timing("5.1-1 @Cached/@Cached: C1a,C2a before C1b,C2b",
                        Scenario.CACHED_CACHED, steps("C1", "C2", "D1", "D2")),
                timing("5.1-2 @Cached/@Cached: C1a,C1b then C2a,C2b",
                        Scenario.CACHED_CACHED, steps("C1", "D1", "C2", "D2")),
                timing("5.1-3 @Cached/@Cached: C1a,C1b then C2b,C2a",
                        Scenario.CACHED_CACHED, steps("C1", "D1", "D2", "C2")),

                timing("5.2-1 @Cached/@CacheUpdate: C1,C2 before U1,U2",
                        Scenario.CACHED_UPDATE, steps("C1", "C2", "U1", "U2")),
                timing("5.2-2 @Cached/@CacheUpdate: C1 then U1 then C2 then U2",
                        Scenario.CACHED_UPDATE, steps("C1", "U1", "C2", "U2")),
                timing("5.2-3 @Cached/@CacheUpdate: C1 then U1,U2 then C2",
                        Scenario.CACHED_UPDATE, steps("C1", "U1", "U2", "C2")),
                timing("5.2-4 @Cached/@CacheUpdate: U1 then C1,C2 then U2",
                        Scenario.CACHED_UPDATE, steps("U1", "C1", "C2", "U2")),
                timing("5.2-5 @Cached/@CacheUpdate: U1 then C1 then U2 then C2",
                        Scenario.CACHED_UPDATE, steps("U1", "C1", "U2", "C2")),
                timing("5.2-6 @Cached/@CacheUpdate: U1,U2 before C1,C2",
                        Scenario.CACHED_UPDATE, steps("U1", "U2", "C1", "C2")),

                timing("5.3-1 @Cached/@CacheInvalidate: C1,C2 before I2",
                        Scenario.CACHED_INVALIDATE, steps("C1", "C2", "I2")),
                timing("5.3-2 @Cached/@CacheInvalidate: C1 then I2 then C2",
                        Scenario.CACHED_INVALIDATE, steps("C1", "I2", "C2")),
                timing("5.3-3 @Cached/@CacheInvalidate: I2 before C1,C2",
                        Scenario.CACHED_INVALIDATE, steps("I2", "C1", "C2")),

                timing("5.4-1 @CacheUpdate/@CacheUpdate: U1a,U2a before U1b,U2b",
                        Scenario.UPDATE_UPDATE, steps("U1", "U2", "V1", "V2")),
                timing("5.4-2 @CacheUpdate/@CacheUpdate: U1a,U1b then U2a,U2b",
                        Scenario.UPDATE_UPDATE, steps("U1", "V1", "U2", "V2")),
                timing("5.4-3 @CacheUpdate/@CacheUpdate: U1a,U1b then U2b,U2a",
                        Scenario.UPDATE_UPDATE, steps("U1", "V1", "V2", "U2")),

                timing("5.5-1 @CacheUpdate/@CacheInvalidate: U1,U2 before I2",
                        Scenario.UPDATE_INVALIDATE, steps("U1", "U2", "I2")),
                timing("5.5-2 @CacheUpdate/@CacheInvalidate: U1 then I2 then U2",
                        Scenario.UPDATE_INVALIDATE, steps("U1", "I2", "U2")),
                timing("5.5-3 @CacheUpdate/@CacheInvalidate: I2 before U1,U2",
                        Scenario.UPDATE_INVALIDATE, steps("I2", "U1", "U2")),

                timing("5.6-1 @CacheInvalidate/@CacheInvalidate: I2a before I2b",
                        Scenario.INVALIDATE_INVALIDATE, steps("I2", "J2")),

                timing("5.7-1 @CacheRefresh/@CacheUpdate: R1,R2 before U1,U2",
                        Scenario.REFRESH_UPDATE, steps("R1", "R2", "U1", "U2")),
                timing("5.7-2 @CacheRefresh/@CacheUpdate: R1 then U1 then R2 then U2",
                        Scenario.REFRESH_UPDATE, steps("R1", "U1", "R2", "U2")),
                timing("5.7-3 @CacheRefresh/@CacheUpdate: R1 then U1,U2 then R2",
                        Scenario.REFRESH_UPDATE, steps("R1", "U1", "U2", "R2")),
                timing("5.7-4 @CacheRefresh/@CacheUpdate: U1 then R1,R2 then U2",
                        Scenario.REFRESH_UPDATE, steps("U1", "R1", "R2", "U2")),
                timing("5.7-5 @CacheRefresh/@CacheUpdate: U1 then R1 then U2 then R2",
                        Scenario.REFRESH_UPDATE, steps("U1", "R1", "U2", "R2")),
                timing("5.7-6 @CacheRefresh/@CacheUpdate: U1,U2 before R1,R2",
                        Scenario.REFRESH_UPDATE, steps("U1", "U2", "R1", "R2")),

                timing("5.8-1 @CacheRefresh/@CacheInvalidate: R1,R2 before I2",
                        Scenario.REFRESH_INVALIDATE, steps("R1", "R2", "I2")),
                timing("5.8-2 @CacheRefresh/@CacheInvalidate: R1 then I2 then R2",
                        Scenario.REFRESH_INVALIDATE, steps("R1", "I2", "R2")),
                timing("5.8-3 @CacheRefresh/@CacheInvalidate: I2 before R1,R2",
                        Scenario.REFRESH_INVALIDATE, steps("I2", "R1", "R2")),

                timing("5.9-1 @CacheRefresh/@Cached: R1,R2 before C1,C2",
                        Scenario.REFRESH_CACHED, steps("R1", "R2", "C1", "C2")),
                timing("5.9-2 @CacheRefresh/@Cached: R1 then C1 then R2 then C2",
                        Scenario.REFRESH_CACHED, steps("R1", "C1", "R2", "C2")),
                timing("5.9-3 @CacheRefresh/@Cached: R1 then C1,C2 then R2",
                        Scenario.REFRESH_CACHED, steps("R1", "C1", "C2", "R2")),
                timing("5.9-4 @CacheRefresh/@Cached: C1 then R1,R2 then C2",
                        Scenario.REFRESH_CACHED, steps("C1", "R1", "R2", "C2")),
                timing("5.9-5 @CacheRefresh/@Cached: C1 then R1 then C2 then R2",
                        Scenario.REFRESH_CACHED, steps("C1", "R1", "C2", "R2")),
                timing("5.9-6 @CacheRefresh/@Cached: C1,C2 before R1,R2",
                        Scenario.REFRESH_CACHED, steps("C1", "C2", "R1", "R2"))
        ).map(testCase -> DynamicTest.dynamicTest(testCase.name, () -> runTimingCase(testCase)));
    }

    private void runTimingCase(TimingCase testCase) throws Exception {
        ConsistentRedisCache<String, String> cache = timingCache(testCase);
        List<BlockingConsistencyRedisExecutor> executors = new ArrayList<>();
        executors.add(installBlockingExecutor(cache));
        String id = RUN_ID + ":" + testCase.name.hashCode();
        timingService.reset(id, "old");
        assertTrue(cache.REMOVE(id).isSuccess());
        TimingController controller = new TimingController(testCase.steps);
        timingService.prepare(testCase, id);
        if (testCase.usesActor("R")) {
            timingService.getRefreshTiming(id, "R");
            assertTrue(cache.REMOVE(id).isSuccess());
            installRefreshAnnotationExecutors(testCase, id, executors);
        }
        executors.forEach(executor -> executor.setController(controller));

        ExecutorService pool = Executors.newFixedThreadPool(testCase.actors().size());
        Map<String, Future<String>> futures = new LinkedHashMap<>();
        try {
            for (String actor : testCase.actors()) {
                futures.put(actor, submit(pool, actor, () -> invokeActor(testCase, actor, id)));
            }
            // C1/D1 designate the snapshot after a miss. Let every reader
            // reach the snapshot before any actor can populate the cache.
            for (String actor : Arrays.asList("C", "D")) {
                if (futures.containsKey(actor)) {
                    controller.awaitArrival(actor + "1");
                }
            }
            for (String step : testCase.steps) {
                releaseStep(id, step, controller, futures);
            }
            for (Map.Entry<String, Future<String>> entry : futures.entrySet()) {
                entry.getValue().get(5, TimeUnit.SECONDS);
            }
        } finally {
            executors.forEach(executor -> executor.setController(null));
            pool.shutdownNow();
        }

        assertEquals(testCase.expectedFinalValue(), timingService.databaseValue(id), testCase.name);
        testCase.assertCache(cache, id);
        assertFalse(cache.unwrap(ConsistencyRedisExecutor.class).hasActiveWrite(cache.writeMarkerKey(id),
                System.currentTimeMillis(), cache.config().getWriteMarkerTimeout().toMillis(),
                cache.config().getWriteMarkerKeyTtl().toMillis()), testCase.name);
        String result = testCase.usesRefreshCache() ? timingService.getRefreshReadTiming(id, "final")
                : timingService.getTiming(id, "final");
        assertEquals(testCase.expectedFinalValue(), result, testCase.name);
    }

    private Future<String> submit(ExecutorService pool, String actor, Callable<String> callable) {
        return pool.submit(() -> {
            Thread.currentThread().setName("timing-" + actor);
            return callable.call();
        });
    }

    private String invokeActor(TimingCase testCase, String actor, String id) {
        if ("C".equals(actor) || "D".equals(actor)) {
            return testCase.usesRefreshCache()
                    ? timingService.getRefreshReadTiming(id, actor)
                    : timingService.getTiming(id, actor);
        }
        if ("U".equals(actor)) {
            return testCase.usesRefreshCache()
                    ? timingService.updateRefreshTiming(id, "updated", actor)
                    : timingService.updateTiming(id, "updated", actor);
        }
        if ("V".equals(actor)) {
            return timingService.updateTiming(id, "newer", actor);
        }
        if ("I".equals(actor)) {
            if (testCase.usesRefreshCache()) {
                timingService.invalidateRefreshTiming(id, "invalidated", actor);
            } else {
                timingService.invalidateTiming(id, "invalidated", actor);
            }
            return "invalidated";
        }
        if ("J".equals(actor)) {
            timingService.invalidateTiming(id, "invalidated-again", actor);
            return "invalidated-again";
        }
        if ("R".equals(actor)) {
            runRefreshTask(id);
            return "refreshed";
        }
        throw new IllegalArgumentException(actor);
    }

    private void runRefreshTask(String id) {
        Object task = findRefreshTask(refreshCache(), id);
        String originalName = Thread.currentThread().getName();
        try {
            Thread.currentThread().setName("JetCacheHeavyIOExecutor-timing-R");
            Method load = task.getClass().getDeclaredMethod("load");
            load.setAccessible(true);
            load.invoke(task);
        } catch (NoSuchMethodException | IllegalAccessException e) {
            throw new AssertionError("failed to invoke refresh task load for timing test", e);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new AssertionError(cause);
        } finally {
            Thread.currentThread().setName(originalName);
        }
    }

    private void installRefreshAnnotationExecutors(TimingCase testCase,
                                                   String id,
                                                   List<BlockingConsistencyRedisExecutor> executors) {
        if (testCase.usesActor("U")) {
            executors.add(installBlockingExecutor(annotationConsistentCache("updateRefreshTiming",
                    new Class<?>[]{String.class, String.class, String.class},
                    new Object[]{id, "updated", "U"},
                    AnnotationCacheKind.UPDATE)));
        }
        if (testCase.usesActor("I")) {
            executors.add(installBlockingExecutor(annotationConsistentCache("invalidateRefreshTiming",
                    new Class<?>[]{String.class, String.class, String.class},
                    new Object[]{id, "invalidated", "I"},
                    AnnotationCacheKind.INVALIDATE)));
        }
        if (testCase.usesActor("C")) {
            executors.add(installBlockingExecutor(annotationConsistentCache("getRefreshReadTiming",
                    new Class<?>[]{String.class, String.class},
                    new Object[]{id, "C"},
                    AnnotationCacheKind.CACHED)));
        }
    }

    @SuppressWarnings("unchecked")
    private ConsistentRedisCache<String, String> annotationConsistentCache(String methodName,
                                                                          Class<?>[] parameterTypes,
                                                                          Object[] args,
                                                                          AnnotationCacheKind kind) {
        try {
            Method method = TimingService.class.getDeclaredMethod(methodName, parameterTypes);
            Object target = AopTestUtils.getUltimateTargetObject(timingService);
            Class<?> targetClass = target.getClass();
            CacheInvokeConfig config = cacheConfigMap.getByMethodInfo(CachePointcut.getKey(method, targetClass));
            if (config == null) {
                config = cacheConfigMap.getByMethodInfo(CachePointcut.getKey(method, TimingService.class));
            }
            assertNotNull(config, methodName);
            CacheInvokeContext context = configProvider.newContext(cacheManager).createCacheInvokeContext(cacheConfigMap);
            context.setTargetObject(target);
            context.setMethod(method);
            context.setArgs(args);
            context.setCacheInvokeConfig(config);
            context.setHiddenPackages(configProvider.getGlobalCacheConfig().getHiddenPackages());
            CacheAnnoConfig annoConfig;
            if (kind == AnnotationCacheKind.UPDATE) {
                annoConfig = config.getUpdateAnnoConfig();
            } else if (kind == AnnotationCacheKind.INVALIDATE) {
                annoConfig = config.getInvalidateAnnoConfigs().get(0);
            } else {
                annoConfig = config.getCachedAnnoConfig();
            }
            Cache<String, String> cache = context.getCacheFunction().apply(context, annoConfig);
            while (cache instanceof ProxyCache) {
                cache = ((ProxyCache<String, String>) cache).getTargetCache();
            }
            assertTrue(cache instanceof ConsistentRedisCache, methodName);
            return (ConsistentRedisCache<String, String>) cache;
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("failed to resolve annotation cache for " + methodName, e);
        }
    }

    private enum AnnotationCacheKind {
        CACHED,
        UPDATE,
        INVALIDATE
    }

    @SuppressWarnings("unchecked")
    private ConsistencyRefreshCache<String, String> refreshCache() {
        Cache<String, String> cache = cacheManager.getCache("default", "refresh-timing:");
        while (cache instanceof ProxyCache && !(cache instanceof ConsistencyRefreshCache)) {
            cache = ((ProxyCache<String, String>) cache).getTargetCache();
        }
        assertTrue(cache instanceof ConsistencyRefreshCache);
        return (ConsistencyRefreshCache<String, String>) cache;
    }

    private Object findRefreshTask(ConsistencyRefreshCache<String, String> refreshCache, String id) {
        try {
            Field mapField = ConsistencyRefreshCache.class.getDeclaredField("consistencyTaskMap");
            mapField.setAccessible(true);
            Map<?, ?> tasks = (Map<?, ?>) mapField.get(refreshCache);
            for (Object task : tasks.values()) {
                Field keyField = task.getClass().getDeclaredField("key");
                keyField.setAccessible(true);
                if (id.equals(keyField.get(task))) {
                    return task;
                }
            }
            throw new AssertionError("refresh task not found for id=" + id);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("failed to access refresh task for timing test", e);
        }
    }

    private void releaseOriginBeforeStep(String id, String step) {
        if ("U2".equals(step)) {
            timingService.releaseUpdate(id, "U");
        } else if ("V2".equals(step)) {
            timingService.releaseUpdate(id, "V");
        } else if ("I2".equals(step)) {
            timingService.releaseInvalidate(id, "I");
        } else if ("J2".equals(step)) {
            timingService.releaseInvalidate(id, "J");
        } else if ("R2".equals(step)) {
            timingService.releaseRefresh(id, "R");
        }
    }

    private void releaseStep(String id, String step, TimingController controller,
                             Map<String, Future<String>> futures) throws Exception {
        releaseOriginBeforeStep(id, step);
        String actor = TimingCase.actor(step);
        boolean read = "C".equals(actor) || "D".equals(actor);
        if (!read) {
            controller.release(step);
            return;
        }
        ReadOrigin origin = timingService.readOrigin(id, actor);
        Future<String> reader = futures.get(actor);
        if (step.endsWith("1")) {
            controller.release(step);
            // Capture the DB value now but hold the loader until C2/D2,
            // including a read whose busy snapshot should veto the Redis CAS.
            assertEquals(timingService.databaseValue(id), origin.captured.get(5, TimeUnit.SECONDS), step);
            assertFalse(reader.isDone(), "reader returned before " + actor + "2");
            return;
        }
        assertFalse(reader.isDone(), "reader returned before " + step);
        origin.mayReturn.countDown();
        if (!controller.writerActiveAt(actor + "1")) {
            controller.release(step);
        }
        assertEquals(origin.captured.get(), reader.get(5, TimeUnit.SECONDS), step);
        if (controller.writerActiveAt(actor + "1")) {
            assertFalse(controller.hasArrived(step), "unexpected read CAS at " + step);
        }
    }

    private BlockingConsistencyRedisExecutor installBlockingExecutor(ConsistentRedisCache<String, String> cache) {
        ConsistencyRedisExecutor current = cache.unwrap(ConsistencyRedisExecutor.class);
        if (current instanceof BlockingConsistencyRedisExecutor) {
            return (BlockingConsistencyRedisExecutor) current;
        }
        BlockingConsistencyRedisExecutor blockingExecutor = new BlockingConsistencyRedisExecutor(current);
        cache.replaceRedisExecutor(blockingExecutor);
        return blockingExecutor;
    }

    @SuppressWarnings("unchecked")
    private ConsistentRedisCache<String, String> timingCache(TimingCase testCase) {
        String warmupId = RUN_ID + ":warmup:" + testCase.cacheName();
        timingService.reset(warmupId, "warmup");
        if (testCase.usesRefreshCache()) {
            timingService.getRefreshTiming(warmupId, "warmup");
        } else {
            timingService.getTiming(warmupId, "warmup");
        }
        Cache<String, String> cache = cacheManager.getCache("default", testCase.cacheName());
        while (cache instanceof ProxyCache) {
            cache = ((ProxyCache<String, String>) cache).getTargetCache();
        }
        assertNotNull(cache);
        assertTrue(cache instanceof ConsistentRedisCache);
        return (ConsistentRedisCache<String, String>) cache;
    }

    private static TimingCase timing(String name, Scenario scenario, List<String> steps) {
        return new TimingCase(name, scenario, steps);
    }

    private static List<String> steps(String... steps) {
        return Arrays.asList(steps);
    }

    @SpringBootApplication
    @EnableMethodCache(basePackages = "com.qingteng.cacheenhance.jetcache.consistency.integration", order = 0)
    static class TestApplication {

        @Bean
        TimingService timingService() {
            return new TimingService();
        }
    }

    private static final class ReadOrigin {
        private final CompletableFuture<String> captured = new CompletableFuture<>();
        private final CountDownLatch mayReturn = new CountDownLatch(1);
    }

    static class TimingService {

        private final Map<String, String> db = new ConcurrentHashMap<>();
        private final Map<String, ReadOrigin> reads = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> loads = new ConcurrentHashMap<>();
        private final Map<String, CountDownLatch> updateMayWrite = new ConcurrentHashMap<>();
        private final Map<String, CountDownLatch> invalidateMayWrite = new ConcurrentHashMap<>();
        private final Map<String, CountDownLatch> refreshMayReturn = new ConcurrentHashMap<>();

        void reset(String id, String value) {
            db.put(id, value);
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).set(0);
        }

        String databaseValue(String id) {
            return db.get(id);
        }

        ReadOrigin readOrigin(String id, String actor) {
            return reads.get(latchKey(id, actor));
        }

        private String captureRead(String id, String actor) {
            String value = db.get(id);
            ReadOrigin origin = readOrigin(id, actor);
            if (origin != null) {
                assertTrue(origin.captured.complete(value), "repeated read " + actor);
                await(origin.mayReturn);
            }
            return value;
        }

        void prepare(TimingCase testCase, String id) {
            for (String actor : Arrays.asList("C", "D")) {
                if (testCase.usesActor(actor)) {
                    reads.put(latchKey(id, actor), new ReadOrigin());
                }
            }
            clear(id, updateMayWrite);
            clear(id, invalidateMayWrite);
            clear(id, refreshMayReturn);
            if (testCase.usesActor("U")) {
                updateMayWrite.put(latchKey(id, "U"), new CountDownLatch(1));
            }
            if (testCase.usesActor("V")) {
                updateMayWrite.put(latchKey(id, "V"), new CountDownLatch(1));
            }
            if (testCase.usesActor("I")) {
                invalidateMayWrite.put(latchKey(id, "I"), new CountDownLatch(1));
            }
            if (testCase.usesActor("J")) {
                invalidateMayWrite.put(latchKey(id, "J"), new CountDownLatch(1));
            }
            if (testCase.usesActor("R")) {
                refreshMayReturn.put(latchKey(id, "R"), new CountDownLatch(1));
            }
        }

        @Cached(name = "timing:", key = "#id", expire = 60)
        public String getTiming(String id, String actor) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            return captureRead(id, actor);
        }

        @Cached(name = "refresh-timing:", key = "#id", expire = 60)
        public String getRefreshReadTiming(String id, String actor) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            return captureRead(id, actor);
        }

        @Cached(name = "refresh-timing:", key = "#id", expire = 60)
        @CacheRefresh(refresh = 1, stopRefreshAfterLastAccess = 1, timeUnit = TimeUnit.HOURS)
        public String getRefreshTiming(String id, String actor) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            CountDownLatch latch = refreshMayReturn.get(latchKey(id, actor));
            if (latch != null && Thread.currentThread().getName().contains("JetCacheHeavyIOExecutor")) {
                await(latch);
            }
            return db.get(id);
        }

        @CacheUpdate(name = "timing:", key = "#id", value = "#result")
        public String updateTiming(String id, String value, String actor) {
            await(updateMayWrite.get(latchKey(id, actor)));
            db.put(id, value);
            return value;
        }

        @CacheUpdate(name = "refresh-timing:", key = "#id", value = "#result")
        public String updateRefreshTiming(String id, String value, String actor) {
            await(updateMayWrite.get(latchKey(id, actor)));
            db.put(id, value);
            return value;
        }

        @CacheInvalidate(name = "timing:", key = "#id")
        public void invalidateTiming(String id, String value, String actor) {
            await(invalidateMayWrite.get(latchKey(id, actor)));
            db.put(id, value);
        }

        @CacheInvalidate(name = "refresh-timing:", key = "#id")
        public void invalidateRefreshTiming(String id, String value, String actor) {
            await(invalidateMayWrite.get(latchKey(id, actor)));
            db.put(id, value);
        }

        void releaseUpdate(String id, String actor) {
            CountDownLatch latch = updateMayWrite.get(latchKey(id, actor));
            if (latch != null) {
                latch.countDown();
            }
        }

        void releaseInvalidate(String id, String actor) {
            CountDownLatch latch = invalidateMayWrite.get(latchKey(id, actor));
            if (latch != null) {
                latch.countDown();
            }
        }

        void releaseRefresh(String id, String actor) {
            CountDownLatch latch = refreshMayReturn.get(latchKey(id, actor));
            if (latch != null) {
                latch.countDown();
            }
        }

        private static String latchKey(String id, String actor) {
            return id + ":" + actor;
        }

        private static void clear(String id, Map<String, CountDownLatch> latches) {
            latches.keySet().removeIf(key -> key.startsWith(id + ":"));
        }

        private void await(CountDownLatch latch) {
            if (latch == null) {
                return;
            }
            try {
                if (!latch.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("timeout waiting origin latch");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    private enum Scenario {
        CACHED_CACHED {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return "old";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                CacheGetResult<String> result = cache.GET(id);
                assertTrue(result.isSuccess(), testCase.name);
                assertEquals("old", result.getValue(), testCase.name);
            }
        },
        CACHED_UPDATE {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return "updated";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                CacheGetResult<String> result = cache.GET(id);
                assertTrue(result.isSuccess(), testCase.name);
                assertEquals("updated", result.getValue(), testCase.name);
            }
        },
        CACHED_INVALIDATE {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return "invalidated";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                if (testCase.steps.indexOf("I2") < testCase.steps.indexOf("C1")) {
                    CacheGetResult<String> result = cache.GET(id);
                    assertTrue(result.isSuccess(), testCase.name);
                    assertEquals("invalidated", result.getValue(), testCase.name);
                } else {
                    assertAbsent(cache, id, testCase.name);
                }
            }
        },
        UPDATE_UPDATE {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return testCase.steps.equals(steps("U1", "V1", "V2", "U2")) ? "updated" : "newer";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                if (testCase.steps.indexOf("U2") < testCase.steps.indexOf("V1")) {
                    assertValue(cache, id, "newer", testCase.name);
                } else {
                    assertAbsent(cache, id, testCase.name);
                }
            }
        },
        UPDATE_INVALIDATE {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return testCase.steps.equals(steps("U1", "I2", "U2")) ? "updated"
                        : testCase.steps.equals(steps("I2", "U1", "U2")) ? "updated" : "invalidated";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                CacheGetResult<String> result = cache.GET(id);
                if (testCase.steps.equals(steps("I2", "U1", "U2"))) {
                    assertTrue(result.isSuccess(), testCase.name);
                    assertEquals("updated", result.getValue(), testCase.name);
                } else {
                    assertEquals(CacheResultCode.NOT_EXISTS, result.getResultCode(), testCase.name);
                }
            }
        },
        INVALIDATE_INVALIDATE {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return "invalidated-again";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                assertAbsent(cache, id, testCase.name);
            }
        },
        REFRESH_UPDATE {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return "updated";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                if (testCase.steps.indexOf("R2") < testCase.steps.indexOf("U1")
                        || testCase.steps.indexOf("U2") < testCase.steps.indexOf("R1")) {
                    assertValue(cache, id, "updated", testCase.name);
                } else {
                    assertAbsent(cache, id, testCase.name);
                }
            }
        },
        REFRESH_INVALIDATE {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return "invalidated";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                if (testCase.steps.indexOf("I2") < testCase.steps.indexOf("R1")) {
                    assertValue(cache, id, "invalidated", testCase.name);
                } else {
                    assertAbsent(cache, id, testCase.name);
                }
            }
        },
        REFRESH_CACHED {
            @Override
            String expectedFinalValue(TimingCase testCase) {
                return "old";
            }

            @Override
            void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id) {
                assertValue(cache, id, "old", testCase.name);
            }
        };

        abstract String expectedFinalValue(TimingCase testCase);

        abstract void assertCache(TimingCase testCase, ConsistentRedisCache<String, String> cache, String id);

        private static void assertAbsent(ConsistentRedisCache<String, String> cache, String id, String message) {
            assertEquals(CacheResultCode.NOT_EXISTS, cache.GET(id).getResultCode(), message);
        }

        private static void assertValue(ConsistentRedisCache<String, String> cache, String id,
                                        String expected, String message) {
            CacheGetResult<String> result = cache.GET(id);
            assertEquals(CacheResultCode.SUCCESS, result.getResultCode(), message);
            assertEquals(expected, result.getValue(), message);
        }
    }

    private static final class TimingCase {
        private final String name;
        private final Scenario scenario;
        private final List<String> steps;

        private TimingCase(String name, Scenario scenario, List<String> steps) {
            this.name = name;
            this.scenario = scenario;
            this.steps = steps;
        }

        private List<String> actors() {
            Map<String, Boolean> actors = new LinkedHashMap<>();
            for (String step : steps) {
                actors.put(actor(step), Boolean.TRUE);
            }
            return Arrays.asList(actors.keySet().toArray(new String[0]));
        }

        private boolean usesActor(String actor) {
            for (String step : steps) {
                if (actor.equals(actor(step))) {
                    return true;
                }
            }
            return false;
        }

        private String expectedFinalValue() {
            return scenario.expectedFinalValue(this);
        }

        private void assertCache(ConsistentRedisCache<String, String> cache, String id) {
            scenario.assertCache(this, cache, id);
        }

        private boolean usesRefreshCache() {
            return scenario == Scenario.REFRESH_UPDATE
                    || scenario == Scenario.REFRESH_INVALIDATE
                    || scenario == Scenario.REFRESH_CACHED;
        }

        private String cacheName() {
            return usesRefreshCache() ? "refresh-timing:" : "timing:";
        }

        private static String actor(String step) {
            if (step.startsWith("C")) {
                return "C";
            }
            if (step.startsWith("D")) {
                return "D";
            }
            if (step.startsWith("U")) {
                return "U";
            }
            if (step.startsWith("V")) {
                return "V";
            }
            if (step.startsWith("I")) {
                return "I";
            }
            if (step.startsWith("J")) {
                return "J";
            }
            if (step.startsWith("R")) {
                return "R";
            }
            throw new IllegalArgumentException(step);
        }
    }

    private static final class TimingController {
        private final Map<String, Gate> gates = new HashMap<>();
        private final List<String> steps;

        private TimingController(List<String> steps) {
            this.steps = steps;
            for (String step : steps) {
                gates.put(step, new Gate());
            }
        }

        private boolean writerActiveAt(String step) {
            int index = steps.indexOf(step);
            for (String writer : Arrays.asList("U", "V", "R")) {
                int begin = steps.indexOf(writer + "1");
                if (begin >= 0 && begin < index && index < steps.indexOf(writer + "2")) {
                    return true;
                }
            }
            return false;
        }

        private <T> T execute(String step, Supplier<T> command) {
            Gate gate = gates.get(step);
            assertNotNull(gate, step);
            gate.arrived.countDown();
            if ("C2".equals(step) || "D2".equals(step)) {
                assertFalse(writerActiveAt(TimingCase.actor(step) + "1"), "unexpected read CAS at " + step);
            }
            try {
                assertTrue(gate.proceed.await(5, TimeUnit.SECONDS), "timeout waiting release for " + step);
                T result = command.get();
                assertTrue(gate.completed.complete(result), "duplicate command " + step);
                return result;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            } catch (RuntimeException | Error e) {
                gate.completed.completeExceptionally(e);
                throw e;
            }
        }

        private void awaitArrival(String step) throws InterruptedException {
            Gate gate = gates.get(step);
            assertNotNull(gate, step);
            assertTrue(gate.arrived.await(5, TimeUnit.SECONDS), "timeout waiting arrival for " + step);
        }

        private void release(String step) throws Exception {
            awaitArrival(step);
            Gate gate = gates.get(step);
            gate.proceed.countDown();
            // Releasing a latch alone does not order commands on different Redis connections.
            Object result = gate.completed.get(5, TimeUnit.SECONDS);
            if (step.endsWith("1")) {
                boolean busy = result instanceof ReadSnapshot ? ((ReadSnapshot) result).isReadDuringWrite()
                        : ((WriteSnapshot) result).isHadActiveWrite();
                assertEquals(writerActiveAt(step), busy, "unexpected active owner at " + step);
                return;
            }
            String begin = TimingCase.actor(step) + "1";
            if ("I2".equals(step) || "J2".equals(step) || writerActiveAt(begin)) {
                assertEquals(Boolean.TRUE, result, "expected successful invalidation at " + step);
                return;
            }
            List<String> between = steps.subList(steps.indexOf(begin) + 1, steps.indexOf(step));
            boolean fenced = between.stream().anyMatch(Arrays.asList("U1", "V1", "R1", "I2", "J2")::contains);
            assertEquals(fenced ? CasPutOutcome.VERSION_CONFLICT : CasPutOutcome.SUCCESS, result, step);
        }

        private boolean hasArrived(String step) {
            Gate gate = gates.get(step);
            return gate != null && gate.arrived.getCount() == 0L;
        }
    }

    private static final class Gate {
        private final CountDownLatch arrived = new CountDownLatch(1);
        private final CountDownLatch proceed = new CountDownLatch(1);
        private final CompletableFuture<Object> completed = new CompletableFuture<>();
    }

    private static final class BlockingConsistencyRedisExecutor implements ConsistencyRedisExecutor {
        private final ConsistencyRedisExecutor delegate;
        private volatile TimingController controller;

        private BlockingConsistencyRedisExecutor(ConsistencyRedisExecutor delegate) {
            this.delegate = delegate;
        }

        private void setController(TimingController controller) {
            this.controller = controller;
        }

        @Override
        public byte[] get(byte[] cacheKey) {
            return delegate.get(cacheKey);
        }

        @Override
        public long readVersion(byte[] versionKey, long versionTtlMillis) {
            return delegate.readVersion(versionKey, versionTtlMillis);
        }

        @Override
        public ReadSnapshot readSnapshot(byte[] versionKey, byte[] writeMarkerKey, long versionTtlMillis,
                                         long nowMillis, long writeMarkerTimeoutMillis,
                                         long writeMarkerKeyTtlMillis) {
            return execute(readSnapshotStep(), () -> delegate.readSnapshot(versionKey, writeMarkerKey,
                    versionTtlMillis, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis));
        }

        @Override
        public boolean hasActiveWrite(byte[] writeMarkerKey, long nowMillis, long writeMarkerTimeoutMillis,
                                      long writeMarkerKeyTtlMillis) {
            return delegate.hasActiveWrite(writeMarkerKey, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis);
        }

        @Override
        public long incrVersion(byte[] versionKey, long versionTtlMillis) {
            return delegate.incrVersion(versionKey, versionTtlMillis);
        }

        @Override
        public WriteSnapshot beginWrite(byte[] versionKey, byte[] writeMarkerKey, String ownerId, long nowMillis,
                                        long writeMarkerTimeoutMillis, long writeMarkerKeyTtlMillis,
                                        long versionTtlMillis) {
            return execute(updateBeginStep(), () -> delegate.beginWrite(versionKey, writeMarkerKey, ownerId,
                    nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis, versionTtlMillis));
        }

        @Override
        public CasPutOutcome casPut(byte[] cacheKey, byte[] versionKey, byte[] writeMarkerKey, long expectedVersion,
                                    String ownerId, byte[] value, long cacheTtlMillis, long versionTtlMillis,
                                    long nowMillis, long writeMarkerTimeoutMillis, long writeMarkerKeyTtlMillis,
                                    CasPutMode mode) {
            return execute(casPutStep(mode), () -> delegate.casPut(cacheKey, versionKey, writeMarkerKey,
                    expectedVersion, ownerId, value, cacheTtlMillis, versionTtlMillis, nowMillis,
                    writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis, mode));
        }

        @Override
        public boolean endWrite(byte[] writeMarkerKey, String ownerId, long nowMillis, long writeMarkerTimeoutMillis,
                                long writeMarkerKeyTtlMillis) {
            return delegate.endWrite(writeMarkerKey, ownerId, nowMillis, writeMarkerTimeoutMillis,
                    writeMarkerKeyTtlMillis);
        }

        @Override
        public boolean deleteAndEndWrite(byte[] cacheKey, byte[] writeMarkerKey, String ownerId, long nowMillis,
                                         long writeMarkerTimeoutMillis, long writeMarkerKeyTtlMillis) {
            return execute(casPutStep(CasPutMode.WRITE_UPDATE), () -> delegate.deleteAndEndWrite(
                    cacheKey, writeMarkerKey, ownerId, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis));
        }

        @Override
        public boolean invalidateAndEndWrite(byte[] cacheKey, byte[] versionKey, byte[] writeMarkerKey, String ownerId,
                                             long versionTtlMillis, long nowMillis, long writeMarkerTimeoutMillis,
                                             long writeMarkerKeyTtlMillis) {
            return execute(casPutStep(CasPutMode.WRITE_UPDATE), () -> delegate.invalidateAndEndWrite(
                    cacheKey, versionKey, writeMarkerKey, ownerId, versionTtlMillis, nowMillis,
                    writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis));
        }

        @Override
        public boolean invalidate(byte[] cacheKey, byte[] versionKey, byte[] writeMarkerKey, long versionTtlMillis,
                                  long nowMillis, long writeMarkerTimeoutMillis, long writeMarkerKeyTtlMillis) {
            return execute(invalidateStep(), () -> delegate.invalidate(cacheKey, versionKey, writeMarkerKey,
                    versionTtlMillis, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis));
        }

        @Override
        public boolean putIfAbsent(byte[] cacheKey, byte[] value, long cacheTtlMillis) {
            return delegate.putIfAbsent(cacheKey, value, cacheTtlMillis);
        }

        private <T> T execute(String step, Supplier<T> command) {
            TimingController current = controller;
            return current == null || step == null ? command.get() : current.execute(step, command);
        }

        private String readSnapshotStep() {
            String name = Thread.currentThread().getName();
            return name.contains("timing-D") ? "D1" : name.contains("timing-C") ? "C1" : null;
        }

        private String updateBeginStep() {
            String name = Thread.currentThread().getName();
            if (name.contains("JetCacheHeavyIOExecutor")) {
                return "R1";
            }
            return name.contains("timing-V") ? "V1" : name.contains("timing-U") ? "U1" : null;
        }

        private String casPutStep(CasPutMode mode) {
            String name = Thread.currentThread().getName();
            if (mode == CasPutMode.READ_LOAD) {
                return name.contains("timing-D") ? "D2" : name.contains("timing-C") ? "C2" : null;
            }
            if (mode == CasPutMode.WRITE_UPDATE) {
                if (name.contains("JetCacheHeavyIOExecutor")) {
                    return "R2";
                }
                return name.contains("timing-V") ? "V2" : name.contains("timing-U") ? "U2" : null;
            }
            return null;
        }

        private String invalidateStep() {
            String name = Thread.currentThread().getName();
            if (name.contains("JetCacheHeavyIOExecutor")) {
                return "R2";
            }
            return name.contains("timing-J") ? "J2" : name.contains("timing-I") ? "I2" : null;
        }
    }
}
