package com.qingteng.cacheenhance.jetcache.consistency.integration;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.RefreshPolicy;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyComputeIfAbsentCache;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheConfig;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRefreshCache;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.core.VersionKeyGenerator;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.JavaSerialization;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RedisMetadataIsolationTest {
    private static RedisClient client;
    private static StatefulRedisConnection<byte[], byte[]> connection;
    private static RedisCommands<byte[], byte[]> redis;
    private static LettuceConsistencyRedisExecutor executor;
    private final String prefix = "metadata-it:" + UUID.randomUUID() + ":";
    private final List<byte[]> keys = new ArrayList<>();

    @BeforeAll
    static void connect() {
        String uri = System.getenv().getOrDefault("JETCACHE_REDIS_URI", "redis://127.0.0.1:6379/0");
        client = RedisClient.create(RedisURI.create(uri));
        connection = client.connect(ByteArrayCodec.INSTANCE);
        redis = connection.sync();
        executor = new LettuceConsistencyRedisExecutor(redis);
    }

    @AfterAll
    static void close() {
        if (connection != null) connection.close();
        if (client != null) client.shutdown();
    }

    @AfterEach
    void cleanup() {
        ConsistencyCacheContext.clear();
        keys.forEach(key -> redis.del(key));
    }

    private ConsistentRedisCache<String, String> cache(String keyPrefix, String... logicalKeys) {
        ConsistencyRedisCacheConfig<String, String> config = new ConsistencyRedisCacheConfig<>();
        config.setKeyPrefix(keyPrefix);
        config.setValueEncoder(JavaSerialization::serialize);
        config.setValueDecoder(JavaSerialization::deserialize);
        config.setExpireAfterWriteInMillis(60_000);
        ConsistentRedisCache<String, String> cache = new ConsistentRedisCache<>(config, executor);
        for (String key : logicalKeys) {
            keys.add(cache.cacheKey(key));
            keys.add(cache.versionKey(key));
            keys.add(cache.writeMarkerKey(key));
        }
        return cache;
    }

    @Test
    void oldPlainKeyMetadataIsReusedButTaggedWriterIsIndependent() {
        String plain = prefix + "x";
        String tagged = "{" + plain + "}";
        ConsistentRedisCache<String, String> cache = cache("", plain, tagged);
        byte[] legacyVersion = ("__jc_ver__:" + tagged).getBytes(StandardCharsets.UTF_8);
        redis.psetex(legacyVersion, 60_000, new byte[]{'7'});
        VersionContext first = cache.beginWriteUpdate(plain, 0, null);
        try {
            VersionContext second = cache.beginWriteUpdate(tagged, 0, null);
            try {
                assertEquals(8, first.getVersion());
                assertEquals(1, second.getVersion());
                assertFalse(second.isWriteStartedWithActiveMarker());
                assertTrue(cache.PUT(tagged, "tagged").isSuccess());
            } finally {
                cache.endWriteUpdate(second);
                ConsistencyCacheContext.pop(second);
            }
            assertTrue(cache.PUT(plain, "plain").isSuccess());
        } finally {
            cache.endWriteUpdate(first);
            ConsistencyCacheContext.pop(first);
        }
        assertEquals("tagged", cache.get(tagged));
        assertEquals("plain", cache.get(plain));
        assertEquals(0L, redis.zcard(cache.writeMarkerKey(tagged)));
        assertEquals(0L, redis.zcard(cache.writeMarkerKey(plain)));
    }

    @Test
    void cancelledShortWriteAndSnapshotPreserveLongAndPermanentVersions() {
        ConsistentRedisCache<String, String> cache = cache(prefix, "k");
        byte[] value = cache.cacheKey("k");
        byte[] version = cache.versionKey("k");
        byte[] marker = cache.writeMarkerKey("k");
        assertTrue(cache.PUT("k", "A", 2, TimeUnit.HOURS).isSuccess());
        cancelWrite(cache);
        assertEquals("A", cache.get("k"));
        assertTrue(redis.pttl(version) > redis.pttl(value));
        executor.readSnapshot(version, marker, 30_000, 0, 60_000, 90_000);
        executor.readVersion(version, 30_000);
        executor.incrVersion(version, 30_000);
        assertTrue(redis.pttl(version) > redis.pttl(value));

        cache.config().setExpireAfterWriteInMillis(0);
        assertTrue(cache.PUT("k", "B").isSuccess());
        assertEquals(-1L, redis.pttl(value));
        cache.config().setExpireAfterWriteInMillis(60_000);
        cancelWrite(cache);
        assertEquals(-1L, redis.pttl(version));
        assertEquals("B", cache.get("k"));
        assertTrue(cache.PUT("k", "C").isSuccess());
        assertTrue(redis.pttl(version) > redis.pttl(value));
        assertTrue(redis.pttl(version) <= 1_860_000L);
    }

    private void cancelWrite(ConsistentRedisCache<String, String> cache) {
        VersionContext update = cache.beginWriteUpdate("k", 0, null);
        try {
            cache.endWriteUpdate(update);
        } finally {
            ConsistencyCacheContext.pop(update);
        }
    }

    @Test
    void refreshLeaseAndTimestampNeverUseBusinessKeys() throws Exception {
        String oldLockAlias = prefix + "k_#RL#";
        String oldTimestampAlias = prefix + "k_#TS#";
        ConsistentRedisCache<String, String> raw = cache(prefix, "k", oldLockAlias, oldTimestampAlias);
        raw.config().setRefreshPolicy(RefreshPolicy.newPolicy(400, TimeUnit.MILLISECONDS)
                .refreshLockTimeout(10, TimeUnit.SECONDS));
        Cache<String, String> cache = new ConsistencyComputeIfAbsentCache<>(new ConsistencyRefreshCache<>(raw));
        byte[] physical = raw.cacheKey("k");
        byte[] lock = VersionKeyGenerator.markerKey(physical, "__jc_refresh_lock__:owners:");
        byte[] timestamp = VersionKeyGenerator.versionKey(physical, "__jc_refresh_ts__:");
        keys.add(lock);
        keys.add(timestamp);
        keys.add(VersionKeyGenerator.versionKey(physical, "__jc_refresh_lock__:v:"));
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        try {
            assertEquals("A", cache.computeIfAbsent("k", ignored -> {
                if (attempts.incrementAndGet() == 1) return "A";
                loading.countDown();
                try {
                    if (!resume.await(5, TimeUnit.SECONDS)) throw new AssertionError("refresh not released");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                return "B";
            }));
            assertTrue(loading.await(5, TimeUnit.SECONDS));
            assertEquals(1L, redis.zcard(lock));
            assertEquals(CacheResultCode.NOT_EXISTS, raw.GET(oldLockAlias).getResultCode());
            assertNull(redis.get(timestamp));
            resume.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (redis.zcard(lock) > 0 && System.nanoTime() < deadline) Thread.sleep(10);
            assertEquals(0L, redis.zcard(lock));
            assertEquals("B", raw.get("k"));
            assertTrue(redis.pttl(timestamp) > 0);
            assertEquals(CacheResultCode.NOT_EXISTS, raw.GET(oldTimestampAlias).getResultCode());
        } finally {
            resume.countDown();
            cache.close();
        }
    }
}
