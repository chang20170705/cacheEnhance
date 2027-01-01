// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.integration;

import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheConfig;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics;
import com.qingteng.cacheenhance.jetcache.consistency.metrics.MicrometerConsistencyMetrics;
import com.qingteng.cacheenhance.jetcache.consistency.support.JavaSerialization;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ReadSnapshot;
import com.qingteng.cacheenhance.jetcache.consistency.redis.WriteSnapshot;
import com.qingteng.cacheenhance.jetcache.redis.RedisScriptOutput;
import com.qingteng.cacheenhance.jetcache.redis.lettuce.LettuceJetCacheEnhancerRedisService;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RedisLuaIntegrationTest {

    private static RedisClient client;
    private static StatefulRedisConnection<byte[], byte[]> connection;
    private static RedisCommands<byte[], byte[]> commands;
    private static LettuceConsistencyRedisExecutor executor;
    private static String prefix;

    @BeforeAll
    static void beforeAll() {
        String uri = System.getenv().getOrDefault("JETCACHE_REDIS_URI",
                "redis://127.0.0.1:6379/0");
        client = RedisClient.create(RedisURI.create(uri));
        connection = client.connect(ByteArrayCodec.INSTANCE);
        commands = connection.sync();
        executor = new LettuceConsistencyRedisExecutor(commands);
        prefix = "lua-it:" + UUID.randomUUID() + ":";
    }

    @AfterAll
    static void afterAll() {
        if (connection != null) {
            connection.close();
        }
        if (client != null) {
            client.shutdown();
        }
    }

    private static ConsistentRedisCache<String, String> withFailures(ConsistencyMetrics metrics, AtomicInteger faults) {
        ConsistencyRedisCacheConfig<String, String> config = new ConsistencyRedisCacheConfig<>();
        config.setKeyPrefix(prefix);
        config.setExpireAfterWriteInMillis(60_000);
        config.setValueEncoder(JavaSerialization::serialize);
        config.setValueDecoder(JavaSerialization::deserialize);
        config.setMetrics(metrics);
        config.setRedisService(new LettuceJetCacheEnhancerRedisService(commands) {
            @Override
            public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
                if (keys.length == 3 && args.length == 4 && faults.getAndDecrement() > 0) {
                    throw new IllegalStateException("injected invalidation failure");
                }
                return super.eval(script, output, keys, args);
            }
        });
        return new ConsistentRedisCache<>(config);
    }

    @Test
    void countRetriesSeparatelyFromFinalFailures() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try {
            AtomicInteger faults = new AtomicInteger(1);
            ConsistentRedisCache<String, String> cache = withFailures(new MicrometerConsistencyMetrics(registry), faults);
            assertTrue(cache.PUT("retry", "A").isSuccess());
            assertTrue(cache.REMOVE("retry").isSuccess());
            assertNull(commands.get(cache.cacheKey("retry")));
            assertEquals(1, registry.get("cache.consistency.invalidate.retry").counter().count());
            assertEquals(0, registry.get("cache.consistency.invalidate.failure").counter().count());
            faults.set(2);
            assertTrue(cache.PUT("retry", "B").isSuccess());
            assertFalse(cache.REMOVE("retry").isSuccess());
            assertEquals("B", cache.GET("retry").getValue());
            assertEquals(2, registry.get("cache.consistency.invalidate.retry").counter().count());
            assertEquals(1, registry.get("cache.consistency.invalidate.failure").counter().count());
        } finally {
            registry.close();
        }
    }

    @Test
    void brokenObserverCannotCancelCleanupOrChangeItsOutcome() {
        AtomicInteger observed = new AtomicInteger();
        AtomicInteger faults = new AtomicInteger(1);
        ConsistentRedisCache<String, String> cache = withFailures((event, count) -> {
            observed.incrementAndGet();
            throw new IllegalStateException("observer unavailable");
        }, faults);
        assertTrue(cache.PUT("observer", "A").isSuccess());
        assertTrue(cache.REMOVE("observer").isSuccess());
        assertNull(commands.get(cache.cacheKey("observer")));
        assertEquals(1, observed.get());
        faults.set(2);
        assertFalse(cache.REMOVE("observer").isSuccess());
        assertEquals(3, observed.get());
    }

    @Test
    void invalidateRepairsAnActualLuaErrorBetweenDeleteAndIncrement() {
        byte[] cache = key("partial:value");
        byte[] version = key("partial:version");
        byte[] marker = key("partial:marker");
        commands.set(cache, bytes("A"));
        long snapshot = executor.incrVersion(version, 60_000);
        AtomicInteger calls = new AtomicInteger();
        LettuceConsistencyRedisExecutor faulty = new LettuceConsistencyRedisExecutor(
                new LettuceJetCacheEnhancerRedisService(commands) {
                    @Override
                    public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
                        if (calls.incrementAndGet() == 1) {
                            String delete = "redis.call('del', KEYS[1]);";
                            String broken = new String(script, StandardCharsets.UTF_8)
                                    .replace(delete, delete + "error('injected after DEL');");
                            RedisCommandExecutionException error = assertThrows(RedisCommandExecutionException.class,
                                    () -> super.eval(bytes(broken), output, keys, args));
                            assertTrue(error.getMessage().contains("injected after DEL"));
                            assertNull(commands.get(cache), "Redis retained the effect of DEL");
                            assertArrayEquals(bytes("1"), commands.get(version));
                            throw error;
                        }
                        return super.eval(script, output, keys, args);
                    }
                });

        assertTrue(faulty.invalidate(cache, version, marker, 60_000, now(), 60_000, 90_000));
        assertEquals(2, calls.get());
        assertArrayEquals(bytes("2"), commands.get(version), "Invalidation must fence the older fill");
        assertEquals(CasPutOutcome.VERSION_CONFLICT, executor.casPut(cache, version, marker, snapshot, null,
                bytes("A"), 60_000, 90_000, now(), 60_000, 90_000, CasPutMode.READ_LOAD));
        assertNull(commands.get(cache));
    }

    @Test
    void retriedInvalidationFencesAnInterveningWriteAndKeepsItsOwner() {
        byte[] cache = key("between:value");
        byte[] version = key("between:version");
        byte[] marker = key("between:marker");
        executor.beginWrite(version, marker, "original", now(), 60_000, 90_000, 60_000);
        AtomicInteger calls = new AtomicInteger();
        LettuceConsistencyRedisExecutor faulty = new LettuceConsistencyRedisExecutor(
                new LettuceJetCacheEnhancerRedisService(commands) {
                    @Override
                    public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
                        Object reply = super.eval(script, output, keys, args);
                        if (calls.incrementAndGet() == 1) {
                            assertEquals(0L, commands.zcard(marker));
                            WriteSnapshot peer = executor.beginWrite(version, marker, "peer", now(),
                                    60_000, 90_000, 60_000);
                            assertEquals(3L, peer.getVersion());
                            throw new IllegalStateException("lost invalidation reply");
                        }
                        return reply;
                    }
                });
        assertTrue(faulty.invalidateAndEndWrite(cache, version, marker, "original",
                60_000, now(), 60_000, 90_000));
        assertEquals(2, calls.get());
        assertEquals(1L, commands.zcard(marker));
        assertNotNull(commands.zscore(marker, bytes("peer")));
        assertArrayEquals(bytes("4"), commands.get(version));
        assertEquals(CasPutOutcome.VERSION_CONFLICT, executor.casPut(cache, version, marker, 3L, "peer",
                bytes("B"), 60_000, 90_000, now(), 60_000, 90_000, CasPutMode.WRITE_UPDATE));
        assertNull(commands.get(cache));
        assertEquals(0L, commands.zcard(marker));
    }

    @Test
    void interruptedCleanupDoesNotRetryOrConsumeTheInterrupt() {
        AtomicInteger attempts = new AtomicInteger();
        RuntimeException original = new IllegalStateException("cancelled");
        LettuceConsistencyRedisExecutor faulty = new LettuceConsistencyRedisExecutor(
                new LettuceJetCacheEnhancerRedisService(commands) {
                    @Override
                    public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
                        attempts.incrementAndGet();
                        Thread.currentThread().interrupt();
                        throw original;
                    }
                });
        try {
            assertEquals(original, assertThrows(IllegalStateException.class,
                    () -> faulty.endWrite(key("cancelled"), "owner", now(), 60_000, 90_000)));
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(1, attempts.get());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    @DisplayName("场景：Lua readVersion 默认值和 TTL 刷新；方式：真实 Redis 读取不存在的 versionKey，校验返回 0 并设置 versionTTL")
    void readVersionReturnsZeroAndRefreshesTtlWhenVersionMissing() {
        byte[] versionKey = key("read-version");

        long version = executor.readVersion(versionKey, 60_000);

        assertEquals(0L, version);
        assertArrayEquals(bytes("0"), commands.get(versionKey));
        assertTrue(commands.pttl(versionKey) > 0);
    }

    @Test
    @DisplayName("场景：Lua readSnapshot 原子读取 marker/version；方式：真实 Redis 先 beginWrite，再快照读取，校验同时看到新 version 和 active marker")
    void readSnapshotReturnsVersionAndActiveWriteMarkerAtomically() {
        byte[] versionKey = key("read-snapshot:version");
        byte[] markerKey = key("read-snapshot:marker");
        executor.beginWrite(versionKey, markerKey, "snapshot-owner", now(), 60_000, 90_000, 60_000);

        ReadSnapshot snapshot = executor.readSnapshot(versionKey, markerKey, 60_000, now(), 60_000, 90_000);

        assertEquals(1L, snapshot.getVersion());
        assertTrue(snapshot.isReadDuringWrite());
        assertTrue(commands.pttl(versionKey) > 0L);
        assertTrue(commands.pttl(markerKey) > 0L);
    }

    @Test
    @DisplayName("场景：Lua incrVersion 首次递增；方式：真实 Redis 递增不存在的 versionKey，校验首次返回 1 并刷新 TTL")
    void incrVersionReturnsOneAndRefreshesTtlWhenVersionMissing() {
        byte[] versionKey = key("incr-version");

        long version = executor.incrVersion(versionKey, 60_000);

        assertEquals(1L, version);
        assertArrayEquals(bytes("1"), commands.get(versionKey));
        assertTrue(commands.pttl(versionKey) > 0);
    }

    @Test
    @DisplayName("场景：Lua casPut 成功分支；方式：真实 Redis expectedVersion 匹配，校验 value、cacheTTL、versionTTL 同脚本写入")
    void casPutSuccessWritesValueAndRefreshesBothTtls() {
        byte[] cacheKey = key("cas-success:value");
        byte[] versionKey = key("cas-success:version");
        byte[] markerKey = key("cas-success:marker");
        String owner = "owner-cas-success";
        long version = executor.beginWrite(versionKey, markerKey, owner, now(), 60_000, 90_000, 60_000).getVersion();

        CasPutOutcome outcome = executor.casPut(cacheKey, versionKey, markerKey, version, owner, bytes("v1"),
                60_000, 90_000, now(), 60_000, 90_000, CasPutMode.DIRECT_PUT);

        assertEquals(CasPutOutcome.SUCCESS, outcome);
        assertArrayEquals(bytes("v1"), commands.get(cacheKey));
        assertEquals(0L, commands.zcard(markerKey));
        assertTrue(commands.pttl(cacheKey) > 0);
        assertTrue(commands.pttl(versionKey) > 0);
    }

    @Test
    @DisplayName("场景：Lua casPut READ_LOAD 冲突分支；方式：真实 Redis 当前 version 不匹配，校验旧 loader 不写 value")
    void casPutReadLoadConflictDoesNotWriteValue() {
        byte[] cacheKey = key("read-conflict:value");
        byte[] versionKey = key("read-conflict:version");
        byte[] markerKey = key("read-conflict:marker");
        executor.incrVersion(versionKey, 60_000);

        CasPutOutcome outcome = executor.casPut(cacheKey, versionKey, markerKey, 0L, null, bytes("old"),
                60_000, 90_000, now(), 60_000, 90_000, CasPutMode.READ_LOAD);

        assertEquals(CasPutOutcome.VERSION_CONFLICT, outcome);
        assertNull(commands.get(cacheKey));
    }

    @Test
    @DisplayName("版本零快照对应的版本键丢失后，旧读不再拥有回填资格")
    void missingVersionDoesNotMatchInitialSnapshot() {
        byte[] cacheKey = key("missing-version:value");
        byte[] versionKey = key("missing-version:version");
        byte[] markerKey = key("missing-version:marker");
        ReadSnapshot reader = executor.readSnapshot(versionKey, markerKey, 90_000, now(), 60_000, 90_000);
        assertEquals(0L, reader.getVersion());
        commands.del(versionKey);

        assertEquals(CasPutOutcome.VERSION_CONFLICT,
                executor.casPut(cacheKey, versionKey, markerKey, reader.getVersion(), null, bytes("old"),
                        60_000, 90_000, now(), 60_000, 90_000, CasPutMode.READ_LOAD));
        assertNull(commands.get(cacheKey));
        assertNull(commands.get(versionKey));
    }

    @Test
    @DisplayName("切换到永久缓存时，清除版本键已有的过期时间")
    void permanentWriteClearsPreviousExpiry() {
        byte[] cacheKey = key("permanent:value");
        byte[] versionKey = key("permanent:version");
        byte[] markerKey = key("permanent:marker");
        String owner = "permanent-writer";
        try {
            WriteSnapshot writer = executor.beginWrite(versionKey, markerKey, owner, now(), 60_000, 90_000, 90_000);
            assertTrue(commands.pttl(versionKey) > 0);
            assertEquals(CasPutOutcome.SUCCESS,
                    executor.casPut(cacheKey, versionKey, markerKey, writer.getVersion(), owner, bytes("new"),
                            -1, -1, now(), 60_000, 90_000, CasPutMode.WRITE_UPDATE));
            assertEquals(-1L, commands.pttl(cacheKey));
            assertEquals(-1L, commands.pttl(versionKey));
        } finally {
            commands.del(cacheKey, versionKey, markerKey);
        }
    }

    @Test
    @DisplayName("场景：Lua casPut READ_LOAD 不处理 writeMarker；方式：真实 Redis 存在 marker 但 version 匹配，校验 READ_LOAD 脚本只按 version CAS 写入")
    void casPutReadLoadOnlyChecksVersion() {
        byte[] cacheKey = key("read-load-version-only:value");
        byte[] versionKey = key("read-load-version-only:version");
        byte[] markerKey = key("read-load-version-only:marker");
        long version = executor.beginWrite(versionKey, markerKey, "owner-writing", now(), 60_000, 90_000, 60_000)
                .getVersion();

        CasPutOutcome outcome = executor.casPut(cacheKey, versionKey, markerKey, version, null, bytes("old"),
                60_000, 90_000, now(), 60_000, 90_000, CasPutMode.READ_LOAD);

        assertEquals(CasPutOutcome.SUCCESS, outcome);
        assertArrayEquals(bytes("old"), commands.get(cacheKey));
        assertEquals(1L, commands.zcard(markerKey));
        assertTrue(commands.pttl(markerKey) > 0L);
    }

    @Test
    @DisplayName("逐一回拨写标记的时间，验证过期清理后恢复读回填")
    void writeMarkerRemovesExpiredOwnersAndAllowsReadLoadAfterAllOwnersTimeout() {
        byte[] cacheKey = key("marker-timeout:value");
        byte[] versionKey = key("marker-timeout:version");
        byte[] markerKey = key("marker-timeout:marker");

        WriteSnapshot oldWrite = executor.beginWrite(versionKey, markerKey, "dead-owner", 1L, 60_000, 90_000, 120_000);
        WriteSnapshot activeWrite = executor.beginWrite(versionKey, markerKey, "active-owner", 1L, 60_000, 90_000, 120_000);

        assertEquals(1L, oldWrite.getVersion());
        assertFalse(oldWrite.isHadActiveWrite());
        assertEquals(2L, activeWrite.getVersion());
        assertTrue(activeWrite.isHadActiveWrite());
        assertEquals(2L, commands.zcard(markerKey));
        expireOwner(markerKey, "dead-owner");
        assertTrue(executor.hasActiveWrite(markerKey, 1L, 60_000, 90_000));
        assertEquals(1L, commands.zcard(markerKey));
        assertTrue(commands.pttl(markerKey) > 0L);

        expireOwner(markerKey, "active-owner");
        assertFalse(executor.hasActiveWrite(markerKey, 1L, 60_000, 90_000));
        assertEquals(0L, commands.zcard(markerKey));

        ReadSnapshot reader = executor.readSnapshot(versionKey, markerKey, 90_000, 1L, 60_000, 90_000);
        assertFalse(reader.isReadDuringWrite());
        CasPutOutcome outcome = executor.casPut(cacheKey, versionKey, markerKey, reader.getVersion(), null,
                bytes("recovered"), 60_000, 90_000, 1L, 60_000, 90_000, CasPutMode.READ_LOAD);

        assertEquals(CasPutOutcome.SUCCESS, outcome);
        assertArrayEquals(bytes("recovered"), commands.get(cacheKey));
    }

    @Test
    @DisplayName("直接写超时后拒绝发布，即使版本匹配也保留已有值")
    void expiredDirectPutDoesNotReplaceOrDeleteExistingValue() {
        byte[] cacheKey = key("direct-timeout:value");
        byte[] versionKey = key("direct-timeout:version");
        byte[] markerKey = key("direct-timeout:marker");
        String owner = "slow-direct";
        WriteSnapshot writer = executor.beginWrite(versionKey, markerKey, owner, now(), 60_000, 90_000, 90_000);
        commands.psetex(cacheKey, 60_000, bytes("current"));
        expireOwner(markerKey, owner);

        assertEquals(CasPutOutcome.VERSION_CONFLICT,
                executor.casPut(cacheKey, versionKey, markerKey, writer.getVersion(), owner, bytes("late"),
                        60_000, 90_000, now(), 60_000, 90_000, CasPutMode.DIRECT_PUT));
        assertArrayEquals(bytes("current"), commands.get(cacheKey));
        assertEquals(0L, commands.zcard(markerKey));
    }

    @Test
    @DisplayName("慢更新的写标记超时后，新写先提交，两个更新均不得发布未经确认的结果")
    void expiredUpdateFencesASecondWriterThatAlreadyCommitted() {
        byte[] cacheKey = key("overlap:value");
        byte[] versionKey = key("overlap:version");
        byte[] markerKey = key("overlap:marker");
        WriteSnapshot slow = executor.beginWrite(versionKey, markerKey, "slow", now(), 60_000, 90_000, 90_000);
        expireOwner(markerKey, "slow");
        WriteSnapshot fast = executor.beginWrite(versionKey, markerKey, "fast", now(), 60_000, 90_000, 90_000);
        assertFalse(fast.isHadActiveWrite());

        // Fast commits first but pauses before CAS. Slow then commits and finishes first.
        assertEquals(CasPutOutcome.VERSION_CONFLICT,
                executor.casPut(cacheKey, versionKey, markerKey, slow.getVersion(), "slow", bytes("final"),
                        60_000, 90_000, now(), 60_000, 90_000, CasPutMode.WRITE_UPDATE));
        assertNotNull(commands.zscore(markerKey, bytes("fast")));
        assertEquals(CasPutOutcome.VERSION_CONFLICT,
                executor.casPut(cacheKey, versionKey, markerKey, fast.getVersion(), "fast", bytes("stale"),
                        60_000, 90_000, now(), 60_000, 90_000, CasPutMode.WRITE_UPDATE));
        assertNull(commands.get(cacheKey));
        assertEquals(0L, commands.zcard(markerKey));
    }

    @Test
    @DisplayName("并发更新保守失效时，推进版本并且只移除自己的写标记")
    void invalidateAndEndWritePreservesOtherOwners() {
        byte[] cacheKey = key("concurrent:value");
        byte[] versionKey = key("concurrent:version");
        byte[] markerKey = key("concurrent:marker");
        executor.beginWrite(versionKey, markerKey, "first", now(), 60_000, 90_000, 90_000);
        WriteSnapshot second = executor.beginWrite(versionKey, markerKey, "second", now(), 60_000, 90_000, 90_000);
        assertTrue(second.isHadActiveWrite());
        commands.psetex(cacheKey, 60_000, bytes("old"));
        assertTrue(executor.invalidateAndEndWrite(cacheKey, versionKey, markerKey, "second",
                90_000, now(), 60_000, 90_000));
        assertNull(commands.get(cacheKey));
        assertArrayEquals(bytes(Long.toString(second.getVersion() + 1)), commands.get(versionKey));
        assertNotNull(commands.zscore(markerKey, bytes("first")));
        assertNull(commands.zscore(markerKey, bytes("second")));
        assertTrue(commands.pttl(versionKey) > 0);
    }

    @Test
    @DisplayName("版本计数器异常时，开始写失败不能遗留写标记")
    void failedBeginWriteDoesNotLeaveOwner() {
        byte[] versionKey = key("invalid-counter:version");
        byte[] markerKey = key("invalid-counter:marker");
        commands.psetex(versionKey, 60_000, bytes("malformed"));
        assertThrows(RuntimeException.class, () ->
                executor.beginWrite(versionKey, markerKey, "failed-writer", now(), 60_000, 90_000, 90_000));
        assertEquals(0L, commands.zcard(markerKey));
    }

    @Test
    @DisplayName("场景：Lua writeMarker 使用 Redis TIME；方式：beginWrite 传入明显错误的 JVM now，校验 ZSET score 仍接近 Redis 服务器当前时间")
    void writeMarkerUsesRedisTimeInsteadOfCallerNowMillis() {
        byte[] versionKey = key("marker-boundary:version");
        byte[] markerKey = key("marker-boundary:marker");
        long before = serverMillis();
        executor.beginWrite(versionKey, markerKey, "boundary-owner", 1L, 1_000, 2_000, 60_000);

        Double score = commands.zscore(markerKey, bytes("boundary-owner"));
        long after = serverMillis();
        assertNotNull(score);
        assertTrue(score >= before && score <= after, "expected Redis time in [" + before + ", " + after + "], got " + score);
    }

    private long serverMillis() {
        List<byte[]> time = commands.time();
        return Long.parseLong(new String(time.get(0), StandardCharsets.US_ASCII)) * 1000
                + Long.parseLong(new String(time.get(1), StandardCharsets.US_ASCII)) / 1000;
    }

    @Test
    @DisplayName("场景：Lua casPut WRITE_UPDATE 冲突分支；方式：真实 Redis 先写缓存再制造 version 冲突，校验冲突时删除缓存兜底")
    void casPutWriteUpdateConflictDeletesExistingValue() {
        byte[] cacheKey = key("write-conflict:value");
        byte[] versionKey = key("write-conflict:version");
        byte[] markerKey = key("write-conflict:marker");
        String owner = "owner-write-conflict";
        commands.set(cacheKey, bytes("existing"));
        executor.beginWrite(versionKey, markerKey, owner, now(), 60_000, 90_000, 60_000);

        CasPutOutcome outcome = executor.casPut(cacheKey, versionKey, markerKey, 0L, owner, bytes("stale"),
                60_000, 90_000, now(), 60_000, 90_000, CasPutMode.WRITE_UPDATE);

        assertEquals(CasPutOutcome.VERSION_CONFLICT, outcome);
        assertNull(commands.get(cacheKey));
        assertEquals(0L, commands.zcard(markerKey));
        assertArrayEquals(bytes("2"), commands.get(versionKey));
    }

    @Test
    @DisplayName("场景：Lua invalidate 原子分支；方式：真实 Redis 删除 value 并递增 version，校验缓存为空且 version 单调推进")
    void invalidateDeletesValueAndIncrementsVersion() {
        byte[] cacheKey = key("invalidate:value");
        byte[] versionKey = key("invalidate:version");
        byte[] markerKey = key("invalidate:marker");
        commands.set(cacheKey, bytes("existing"));
        executor.incrVersion(versionKey, 60_000);

        assertTrue(executor.invalidate(cacheKey, versionKey, markerKey, 90_000, now(), 60_000, 90_000));

        assertNull(commands.get(cacheKey));
        assertArrayEquals(bytes("2"), commands.get(versionKey));
        assertTrue(commands.pttl(versionKey) > 0);
    }

    @Test
    @DisplayName("场景：Lua putIfAbsent 分支；方式：真实 Redis 连续 NX 写入，校验首次成功、第二次失败且不覆盖旧值")
    void putIfAbsentOnlyWritesWhenValueMissing() {
        byte[] cacheKey = key("put-if-absent:value");

        assertTrue(executor.putIfAbsent(cacheKey, bytes("first"), 60_000));
        assertFalse(executor.putIfAbsent(cacheKey, bytes("second"), 60_000));
        assertArrayEquals(bytes("first"), commands.get(cacheKey));
    }

    private static void expireOwner(byte[] markerKey, String owner) {
        Double started = commands.zscore(markerKey, bytes(owner));
        assertNotNull(started);
        commands.zadd(markerKey, started - 61_000L, bytes(owner));
    }

    private static byte[] key(String suffix) {
        return bytes(prefix + suffix);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static long now() {
        return System.currentTimeMillis();
    }
}
