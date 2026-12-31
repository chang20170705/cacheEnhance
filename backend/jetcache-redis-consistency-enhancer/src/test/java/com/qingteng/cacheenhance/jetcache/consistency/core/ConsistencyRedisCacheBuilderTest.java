package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheBuilder;
import com.alicp.jetcache.CacheLoader;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.JavaSerialization;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;
import com.alicp.jetcache.autoconfigure.RedisLettuceAutoConfiguration;
import com.qingteng.cacheenhance.jetcache.consistency.autoconfigure.ConsistencyRedisAutoConfiguration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsistencyRedisCacheBuilderTest {

    @Test
    @DisplayName("场景：JetCache remote 类型注册；方式：向 AutoConfigureBeans remote builder map 注册 redis.consistency 并校验 builder 引用")
    void registrarAddsRedisConsistencyRemoteType() {
        AutoConfigureBeans beans = new AutoConfigureBeans();
        Map<String, CacheBuilder> remoteBuilders = new HashMap<>();
        beans.setRemoteCacheBuilders(remoteBuilders);
        ConsistencyRedisCacheBuilder<?> builder = ConsistencyRedisCacheBuilder.createConsistencyRedisCacheBuilder();

        ConsistencyJetCacheRegistrar.register(beans, builder);

        assertTrue(remoteBuilders.containsKey(ConsistencyJetCacheRegistrar.REMOTE_TYPE));
        assertSame(builder, remoteBuilders.get(ConsistencyJetCacheRegistrar.REMOTE_TYPE));
    }

    @Test
    @DisplayName("场景：按 JetCache Lettuce 类型定义新 remote 类型；方式：校验 Consistency AutoInit 继承 RedisLettuceAutoInit 以复用 uri/mode/readFrom 配置解析")
    void autoInitUsesJetCacheLettuceDefinition() {
        ConsistencyRedisAutoConfiguration.ConsistencyRedisAutoInit autoInit =
                new ConsistencyRedisAutoConfiguration.ConsistencyRedisAutoInit();

        assertTrue(autoInit instanceof RedisLettuceAutoConfiguration.RedisLettuceAutoInit);
    }

    @Test
    @DisplayName("场景：writeMarker TTL 配置边界；方式：构造 TTL 小于等于 timeout 的配置，校验构建 cache 前直接失败")
    void writeMarkerTtlMustBeGreaterThanTimeout() {
        ConsistencyRedisCacheBuilder<?> builder = ConsistencyRedisCacheBuilder.createConsistencyRedisCacheBuilder();
        builder.setWriteMarkerTimeout(Duration.ofSeconds(60));
        builder.setWriteMarkerKeyTtl(Duration.ofSeconds(60));

        assertThrows(IllegalArgumentException.class, builder::buildCache);
    }

    @Test
    void publicBuilderProtectsAllLoadingEntrypointsAndRemainsReusable() {
        InMemoryConsistencyRedisExecutor redis = new InMemoryConsistencyRedisExecutor();
        ConsistencyRedisCacheBuilder<?> builder = ConsistencyRedisCacheBuilder.createConsistencyRedisCacheBuilder();
        builder.setKeyPrefix("builder:");
        builder.setExpireAfterWriteInMillis(60000);
        builder.setValueEncoder(JavaSerialization::serialize);
        builder.setValueDecoder(JavaSerialization::deserialize);
        builder.getConfig().setRedisExecutor(redis);
        Cache<String, String> writer = builder.buildCache();
        Cache<String, String> reader = builder.buildCache();
        CacheLoader<String, String> slow = key -> {
            assertTrue(writer.PUT(key, "B").isSuccess());
            return "A";
        };
        assertEquals("A", reader.computeIfAbsent("manual", slow));
        assertEquals("B", writer.get("manual"));
        builder.getConfig().setLoader(slow);
        Cache<String, String> single = builder.buildCache();
        Cache<String, String> batch = builder.buildCache();
        assertEquals("A", single.get("one"));
        assertEquals("B", writer.get("one"));
        assertEquals("A", batch.getAll(java.util.Collections.singleton("many")).get("many"));
        assertEquals("B", writer.get("many"));
        assertSame(slow, builder.getConfig().getLoader());
        assertEquals(3, redis.count("casPut:DIRECT_PUT"));
        assertEquals(3, redis.count("casPut:READ_LOAD"));
    }
}
