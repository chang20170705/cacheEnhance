package com.qingteng.cacheenhance.jetcache.consistency.support;

import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheConfig;

import java.util.function.Consumer;
import java.util.concurrent.TimeUnit;

public final class TestCacheFactory {

    private TestCacheFactory() {
    }

    public static ConsistentRedisCache<String, String> newCache(InMemoryConsistencyRedisExecutor executor) {
        return newCache(executor, config -> {
        });
    }

    public static ConsistentRedisCache<String, String> newCache(InMemoryConsistencyRedisExecutor executor,
                                                                Consumer<ConsistencyRedisCacheConfig<String, String>> customizer) {
        ConsistencyRedisCacheConfig<String, String> config = new ConsistencyRedisCacheConfig<>();
        config.setKeyPrefix("test:");
        config.setExpireAfterWriteInMillis(TimeUnit.MINUTES.toMillis(5));
        config.setValueEncoder(JavaSerialization::serialize);
        config.setValueDecoder(JavaSerialization::deserialize);
        customizer.accept(config);
        return new ConsistentRedisCache<>(config, executor);
    }
}
