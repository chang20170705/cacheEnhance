package com.qingteng.cacheenhance.jetcache.consistency.integration;

import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ReadSnapshot;
import com.qingteng.cacheenhance.jetcache.consistency.redis.WriteSnapshot;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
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
    @DisplayName("场景：Lua writeMarker 多 owner 与超时恢复；方式：真实 Redis TIME 记录 score，等待 timeout 后校验过期 owner 被清理且 @Cached 可恢复写缓存")
    void writeMarkerRemovesExpiredOwnersAndAllowsReadLoadAfterAllOwnersTimeout() throws Exception {
        byte[] cacheKey = key("marker-timeout:value");
        byte[] versionKey = key("marker-timeout:version");
        byte[] markerKey = key("marker-timeout:marker");

        WriteSnapshot oldWrite = executor.beginWrite(versionKey, markerKey, "dead-owner", 1L, 1_000, 2_000, 60_000);
        Thread.sleep(400);
        WriteSnapshot activeWrite = executor.beginWrite(versionKey, markerKey, "active-owner", 1L, 1_000, 2_000, 60_000);

        assertEquals(1L, oldWrite.getVersion());
        assertFalse(oldWrite.isHadActiveWrite());
        assertEquals(2L, activeWrite.getVersion());
        assertTrue(activeWrite.isHadActiveWrite());
        assertEquals(2L, commands.zcard(markerKey));
        Thread.sleep(700);
        assertTrue(executor.hasActiveWrite(markerKey, 1L, 1_000, 2_000));
        assertEquals(1L, commands.zcard(markerKey));
        assertTrue(commands.pttl(markerKey) > 0L);

        Thread.sleep(400);
        assertFalse(executor.hasActiveWrite(markerKey, 1L, 1_000, 2_000));
        assertEquals(0L, commands.zcard(markerKey));

        CasPutOutcome outcome = executor.casPut(cacheKey, versionKey, markerKey, activeWrite.getVersion(), null,
                bytes("recovered"), 60_000, 90_000, 1L, 1_000, 2_000, CasPutMode.READ_LOAD);

        assertEquals(CasPutOutcome.SUCCESS, outcome);
        assertArrayEquals(bytes("recovered"), commands.get(cacheKey));
    }

    @Test
    @DisplayName("场景：Lua writeMarker 使用 Redis TIME；方式：beginWrite 传入明显错误的 JVM now，校验 ZSET score 仍接近 Redis 服务器当前时间")
    void writeMarkerUsesRedisTimeInsteadOfCallerNowMillis() {
        byte[] versionKey = key("marker-boundary:version");
        byte[] markerKey = key("marker-boundary:marker");
        executor.beginWrite(versionKey, markerKey, "boundary-owner", 1L, 1_000, 2_000, 60_000);

        Double score = commands.zscore(markerKey, bytes("boundary-owner"));
        assertTrue(score != null && score > 1_000_000_000_000D, "score should be Redis epoch millis, actual=" + score);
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
