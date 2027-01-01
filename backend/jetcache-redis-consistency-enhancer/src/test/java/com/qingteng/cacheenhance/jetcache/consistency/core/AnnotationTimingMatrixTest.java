package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheResultCode;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyOperationType;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ReadSnapshot;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.TestCacheFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AnnotationTimingMatrixTest {

    @AfterEach
    void tearDown() {
        ConsistencyCacheContext.clear();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cachedVsCachedOrders")
    @DisplayName("场景：@Cached(C1/C2) vs @Cached(C1/C2) 时序矩阵；方式：排除对称后枚举 3 种交错，校验读加载之间不制造写后旧缓存")
    void cachedVsCachedTimingMatrixDoesNotCreateWriteAfterStaleValue(String name, List<String> order) {
        Matrix matrix = new Matrix();

        matrix.run(order);

        String value = matrix.cache.get("k");
        assertTrue("old-a".equals(value) || "old-b".equals(value), name);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cachedVsUpdateOrders")
    @DisplayName("场景：@Cached(C1/C2) vs @CacheUpdate(U1/U2) 时序矩阵；方式：枚举 6 种交错，校验 update 后不留下旧 loader 值")
    void cachedVsUpdateTimingMatrixDoesNotLeaveOldValue(String name, List<String> order) {
        Matrix matrix = new Matrix();

        matrix.run(order);

        assertEquals("updated", matrix.cache.get("k"), name);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cachedVsInvalidateOrders")
    @DisplayName("场景：@Cached(C1/C2) vs @CacheInvalidate(I2) 时序矩阵；方式：枚举 I2 相对 C1/C2 的位置，校验 I2 后旧 loader 不恢复旧缓存")
    void cachedVsInvalidateTimingMatrixDoesNotLeaveOldValue(String name, List<String> order) {
        Matrix matrix = new Matrix();

        matrix.run(order);

        if (order.indexOf("I2") < order.indexOf("C1")) {
            assertEquals("new-after-invalidate", matrix.cache.get("k"), name);
        } else {
            assertEquals(CacheResultCode.NOT_EXISTS, matrix.cache.GET("k").getResultCode(), name);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("updateVsUpdateOrders")
    @DisplayName("场景：@CacheUpdate(U1/U2) vs @CacheUpdate(U1/U2) 时序矩阵；方式：排除对称后枚举 3 种交错，校验低 version update 不覆盖高 version update")
    void updateVsUpdateTimingMatrixDoesNotLeaveOlderValue(String name, List<String> order) {
        Matrix matrix = new Matrix();

        matrix.run(order);

        assertCacheState(matrix, expectedUpdateVsUpdateValue(order), name);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("updateVsInvalidateOrders")
    @DisplayName("场景：@CacheUpdate(U1/U2) vs @CacheInvalidate(I2) 时序矩阵；方式：枚举 3 种交错，校验 invalidate 后不留下 update 旧值")
    void updateVsInvalidateTimingMatrixDoesNotLeaveStaleValue(String name, List<String> order) {
        Matrix matrix = new Matrix();

        matrix.run(order);

        if (order.indexOf("I2") < order.indexOf("U1")) {
            assertEquals("updated", matrix.cache.get("k"), name);
        } else {
            assertEquals(CacheResultCode.NOT_EXISTS, matrix.cache.GET("k").getResultCode(), name);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidateVsInvalidateOrders")
    @DisplayName("场景：@CacheInvalidate(I2) vs @CacheInvalidate(I2) 时序矩阵；方式：排除对称后执行一个删除顺序，校验删除幂等且不会恢复旧缓存")
    void invalidateVsInvalidateTimingMatrixKeepsCacheRemoved(String name, List<String> order) {
        Matrix matrix = new Matrix();

        matrix.run(order);

        assertEquals(CacheResultCode.NOT_EXISTS, matrix.cache.GET("k").getResultCode(), name);
    }

    static Stream<Object[]> cachedVsCachedOrders() {
        return Stream.of(
                args("5.1-1 C1a,C2a before C1b,C2b", Arrays.asList("C1", "C2", "D1", "D2")),
                args("5.1-2 C1a,C1b then C2a,C2b", Arrays.asList("C1", "D1", "C2", "D2")),
                args("5.1-3 C1a,C1b then C2b,C2a", Arrays.asList("C1", "D1", "D2", "C2"))
        );
    }

    static Stream<Object[]> cachedVsUpdateOrders() {
        return Stream.of(
                args("5.2-1 C1,C2 before U1,U2", Arrays.asList("C1", "C2", "U1", "U2")),
                args("5.2-2 C1 then U1 then C2 then U2", Arrays.asList("C1", "U1", "C2", "U2")),
                args("5.2-3 C1 then U1,U2 then C2", Arrays.asList("C1", "U1", "U2", "C2")),
                args("5.2-4 U1 then C1,C2 then U2", Arrays.asList("U1", "C1", "C2", "U2")),
                args("5.2-5 U1 then C1 then U2 then C2", Arrays.asList("U1", "C1", "U2", "C2")),
                args("5.2-6 U1,U2 before C1,C2", Arrays.asList("U1", "U2", "C1", "C2"))
        );
    }

    static Stream<Object[]> cachedVsInvalidateOrders() {
        return Stream.of(
                args("5.3-1 C1,C2 before I2", Arrays.asList("C1", "C2", "I2")),
                args("5.3-2 C1 then I2 then C2", Arrays.asList("C1", "I2", "C2")),
                args("5.3-3 I2 before C1,C2", Arrays.asList("I2", "C1", "C2"))
        );
    }

    static Stream<Object[]> updateVsUpdateOrders() {
        return Stream.of(
                args("5.4-1 U1a,U2a before U1b,U2b", Arrays.asList("U1", "U2", "V1", "V2")),
                args("5.4-2 U1a,U1b then U2a,U2b", Arrays.asList("U1", "V1", "U2", "V2")),
                args("5.4-3 U1a,U1b then U2b,U2a", Arrays.asList("U1", "V1", "V2", "U2"))
        );
    }

    static Stream<Object[]> updateVsInvalidateOrders() {
        return Stream.of(
                args("5.5-1 U1,U2 before I2", Arrays.asList("U1", "U2", "I2")),
                args("5.5-2 U1 then I2 then U2", Arrays.asList("U1", "I2", "U2")),
                args("5.5-3 I2 before U1,U2", Arrays.asList("I2", "U1", "U2"))
        );
    }

    static Stream<Object[]> invalidateVsInvalidateOrders() {
        return Stream.<Object[]>of(
                args("5.6-1 I2a before I2b; symmetric order omitted", Arrays.asList("I2", "J2"))
        );
    }

    private static Object[] args(String name, List<String> order) {
        return new Object[]{name, order};
    }

    private static String expectedUpdateVsUpdateValue(List<String> order) {
        if (order.equals(Arrays.asList("U1", "U2", "V1", "V2"))) {
            return "newer";
        }
        if (order.equals(Arrays.asList("U1", "V1", "U2", "V2"))) {
            return null;
        }
        if (order.equals(Arrays.asList("U1", "V1", "V2", "U2"))) {
            return null;
        }
        throw new IllegalArgumentException("Unknown update/update order: " + order);
    }

    private static void assertCacheState(Matrix matrix, String expectedValue, String message) {
        CacheGetResult<String> result = matrix.cache.GET("k");
        if (expectedValue == null) {
            assertEquals(CacheResultCode.NOT_EXISTS, result.getResultCode(), message);
            return;
        }
        assertTrue(result.isSuccess(), message);
        assertEquals(expectedValue, result.getValue(), message);
    }

    private static final class Matrix {
        private final InMemoryConsistencyRedisExecutor executor = new InMemoryConsistencyRedisExecutor();
        private final ConsistentRedisCache<String, String> cache = TestCacheFactory.newCache(executor);
        private Long cachedVersion;
        private String cachedOwnerId;
        private boolean cachedHit;
        private Long secondCachedVersion;
        private String secondCachedOwnerId;
        private boolean secondCachedHit;
        private VersionContext updateContext;
        private VersionContext newerUpdateContext;
        private boolean invalidated;

        private void run(List<String> order) {
            try {
                for (String step : order) {
                    step(step);
                }
                assertEquals(0, executor.markerCount(cache.writeMarkerKey("k")), order.toString());
                assertTrue(ConsistencyCacheContext.isEmpty(), order.toString());
            } finally {
                ConsistencyCacheContext.clear();
            }
        }

        private void step(String step) {
            switch (step) {
                case "C1":
                    ReadStepSnapshot first = readLoadSnapshot();
                    cachedVersion = first.version;
                    cachedOwnerId = first.ownerId;
                    cachedHit = first.hit;
                    return;
                case "C2":
                    readLoadCas(cachedVersion, cachedOwnerId, cachedHit, invalidated ? "new-after-invalidate" : "old-a");
                    return;
                case "D1":
                    ReadStepSnapshot second = readLoadSnapshot();
                    secondCachedVersion = second.version;
                    secondCachedOwnerId = second.ownerId;
                    secondCachedHit = second.hit;
                    return;
                case "D2":
                    readLoadCas(secondCachedVersion, secondCachedOwnerId, secondCachedHit, "old-b");
                    return;
                case "U1":
                    updateContext = beginWriter();
                    return;
                case "U2":
                    writeUpdateCas(updateContext, "updated");
                    return;
                case "V1":
                    newerUpdateContext = beginWriter();
                    return;
                case "V2":
                    writeUpdateCas(newerUpdateContext, "newer");
                    return;
                case "I2":
                    assertTrue(cache.REMOVE("k").isSuccess());
                    invalidated = true;
                    return;
                case "J2":
                    assertTrue(cache.REMOVE("k").isSuccess());
                    return;
                default:
                    throw new IllegalArgumentException(step);
            }
        }

        private ReadStepSnapshot readLoadSnapshot() {
            if (executor.get(cache.cacheKey("k")) != null) {
                return new ReadStepSnapshot(null, null, true);
            }
            ReadSnapshot snapshot = executor.readSnapshot(cache.versionKey("k"), cache.writeMarkerKey("k"),
                    versionTtlMillis(), now(), markerTimeoutMillis(), markerKeyTtlMillis());
            return new ReadStepSnapshot(snapshot.getVersion(),
                    snapshot.isReadDuringWrite() ? "READ_DURING_WRITE" : null, false);
        }

        private void readLoadCas(Long version, String ownerId, boolean hit, String value) {
            if (hit) {
                return;
            }
            VersionContext context = ConsistencyCacheContext.push("k", version, ConsistencyOperationType.READ_LOAD, ownerId);
            try {
                boolean permitted = ownerId == null && version == executor.version(cache.versionKey("k"));
                assertEquals(permitted, cache.PUT("k", value).isSuccess(), "unexpected read fill result");
            } finally {
                ConsistencyCacheContext.pop(context);
            }
        }

        // This driver interleaves actors on one thread. Only the actor owning
        // the current step may be on the stack, even for U1,V1,U2,V2.
        private VersionContext beginWriter() {
            VersionContext writer = cache.beginWriteUpdate("k", 0, null);
            ConsistencyCacheContext.pop(writer);
            return writer;
        }

        private void writeUpdateCas(VersionContext context, String value) {
            ConsistencyCacheContext.push(context);
            try {
                assertSame(context, ConsistencyCacheContext.peek(cache, "k"));
                boolean permitted = !context.isWriteStartedWithActiveMarker()
                        && context.getVersion() == executor.version(cache.versionKey("k"));
                assertEquals(permitted, cache.PUT("k", value).isSuccess(), "unexpected update result");
                assertTrue(context.isWriteMarkerCleared(), "writer did not consume its own marker");
            } finally {
                try {
                    cache.endWriteUpdate(context);
                } finally {
                    ConsistencyCacheContext.pop(context);
                }
            }
        }

        private long versionTtlMillis() {
            return java.util.concurrent.TimeUnit.MINUTES.toMillis(6);
        }

        private long markerTimeoutMillis() {
            return java.util.concurrent.TimeUnit.MINUTES.toMillis(1);
        }

        private long markerKeyTtlMillis() {
            return java.util.concurrent.TimeUnit.SECONDS.toMillis(90);
        }

        private long now() {
            return System.currentTimeMillis();
        }

        private static final class ReadStepSnapshot {
            private final Long version;
            private final String ownerId;
            private final boolean hit;

            private ReadStepSnapshot(Long version, String ownerId, boolean hit) {
                this.version = version;
                this.ownerId = ownerId;
                this.hit = hit;
            }
        }
    }
}
