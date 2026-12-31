package com.qingteng.cacheenhance.jetcache.consistency.integration;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheValueHolder;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyComputeIfAbsentCache;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheConfig;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.JavaSerialization;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "JETCACHE_REDIS_INTEGRATION", matches = "true")
class ExplicitPutVersionTest {
    @Test
    void loaderPutAdvancesVersionBeforeReturningOldResult() {
        RedisClient client = RedisClient.create(System.getenv("JETCACHE_REDIS_URI"));
        try (StatefulRedisConnection<byte[], byte[]> connection = client.connect(ByteArrayCodec.INSTANCE)) {
            RedisCommands<byte[], byte[]> redis = connection.sync();
            List<String> calls = new ArrayList<>();
            LettuceConsistencyRedisExecutor executor = new LettuceConsistencyRedisExecutor(redis) {
                @Override
                public CasPutOutcome casPut(byte[] key, byte[] version, byte[] marker, long expected,
                                            String owner, byte[] value, long ttl, long versionTtl, long now,
                                            long timeout, long markerTtl, CasPutMode mode) {
                    CasPutOutcome outcome = super.casPut(key, version, marker, expected, owner, value,
                            ttl, versionTtl, now, timeout, markerTtl, mode);
                    String actual = new String(redis.get(version), UTF_8);
                    Object cached = ((CacheValueHolder<?>) JavaSerialization.deserialize(redis.get(key))).getValue();
                    String event = mode + " expected=" + expected + " " + outcome + " version=" + actual + " value=" + cached;
                    System.out.println("TRACE " + event);
                    calls.add(event);
                    return outcome;
                }
            };
            ConsistencyRedisCacheConfig<String, String> config = new ConsistencyRedisCacheConfig<>();
            config.setKeyPrefix("explicit-put:" + UUID.randomUUID() + ":");
            config.setExpireAfterWriteInMillis(60000);
            config.setValueEncoder(JavaSerialization::serialize);
            config.setValueDecoder(JavaSerialization::deserialize);
            ConsistentRedisCache<String, String> raw = new ConsistentRedisCache<>(config, executor);
            Cache<String, String> cache = new ConsistencyComputeIfAbsentCache<>(raw);
            redis.psetex(raw.versionKey("k"), 60000, "10".getBytes(UTF_8));
            assertEquals("A", cache.computeIfAbsent("k", key -> {
                assertTrue(cache.PUT(key, "B").isSuccess());
                assertEquals("B", cache.get(key));
                return "A";
            }));
            assertEquals(Arrays.asList("DIRECT_PUT expected=11 SUCCESS version=11 value=B",
                    "READ_LOAD expected=10 VERSION_CONFLICT version=11 value=B"), calls);
            assertEquals("B", cache.get("k"));
        } finally {
            client.shutdown();
        }
    }
}
