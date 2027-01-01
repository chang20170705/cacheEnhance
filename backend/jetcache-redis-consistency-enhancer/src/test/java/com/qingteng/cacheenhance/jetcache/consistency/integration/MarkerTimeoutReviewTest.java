package com.qingteng.cacheenhance.jetcache.consistency.integration;

import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ReadSnapshot;
import com.qingteng.cacheenhance.jetcache.consistency.redis.WriteSnapshot;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class MarkerTimeoutReviewTest {
    private static final long TIMEOUT = 60_000L;
    private static final long MARKER_TTL = 90_000L;
    private static final long CACHE_TTL = 60_000L;
    private static final long VERSION_TTL = CACHE_TTL + 1_800_000L;

    @Test
    @DisplayName("写标记超时后，慢写提交前读出的旧值不应在提交后重新写入缓存")
    void expiredOwnerMustNotLetOldReadOverwriteCommittedUpdate() {
        String uri = System.getenv().getOrDefault("JETCACHE_REDIS_URI", "redis://127.0.0.1:6379/0");
        RedisClient client = RedisClient.create(RedisURI.create(uri));
        try (StatefulRedisConnection<byte[], byte[]> connection = client.connect(ByteArrayCodec.INSTANCE)) {
            RedisCommands<byte[], byte[]> commands = connection.sync();
            LettuceConsistencyRedisExecutor redis = new LettuceConsistencyRedisExecutor(commands);
            String prefix = "review:{" + UUID.randomUUID() + "}:";
            byte[] cache = bytes(prefix + "value");
            byte[] version = bytes(prefix + "version");
            byte[] marker = bytes(prefix + "marker");
            String owner = "slow-update";
            try {
                WriteSnapshot writer = redis.beginWrite(version, marker, owner, now(), TIMEOUT,
                        MARKER_TTL, VERSION_TTL);
                assertFalse(writer.isHadActiveWrite());

                // Lua uses Redis TIME. Backdate only this test owner's ZSET score instead of sleeping.
                Double started = commands.zscore(marker, bytes(owner));
                assertNotNull(started);
                commands.zadd(marker, started - TIMEOUT - 1_000L, bytes(owner));
                ReadSnapshot reader = redis.readSnapshot(version, marker, VERSION_TTL, now(),
                        TIMEOUT, MARKER_TTL);
                assertFalse(reader.isReadDuringWrite(), "expired owner should have been pruned");
                String loadedBeforeCommit = "old";

                // The writer commits, finishes its Redis action, then the delayed loader returns.
                CasPutOutcome update = redis.casPut(cache, version, marker, writer.getVersion(), owner,
                        bytes("new"), CACHE_TTL, VERSION_TTL, now(), TIMEOUT, MARKER_TTL, CasPutMode.WRITE_UPDATE);
                assertEquals(CasPutOutcome.VERSION_CONFLICT, update);
                assertNull(commands.get(cache));
                assertEquals(String.valueOf(reader.getVersion() + 1), value(commands.get(version)));
                assertEquals(0L, commands.zcard(marker));
                CasPutOutcome read = redis.casPut(cache, version, marker, reader.getVersion(), null,
                        bytes(loadedBeforeCommit), CACHE_TTL, VERSION_TTL, now(), TIMEOUT, MARKER_TTL, CasPutMode.READ_LOAD);
                assertEquals(CasPutOutcome.VERSION_CONFLICT, read);
                assertNull(commands.get(cache), "A late fill must leave the expired writer's key absent");
            } finally {
                commands.del(cache, version, marker);
            }
        } finally {
            client.shutdown();
        }
    }

    private static long now() {
        return System.currentTimeMillis();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String value(byte[] raw) {
        return raw == null ? null : new String(raw, StandardCharsets.UTF_8);
    }
}
