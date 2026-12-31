package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.TestCacheFactory;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DirectPutInLoaderTest {
    @Test
    void explicitWriteTakesANewVersionAndRejectsTheOlderFill() {
        InMemoryConsistencyRedisExecutor redis = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String,String> raw = TestCacheFactory.newCache(redis);
        Cache<String,String> cache = new ConsistencyComputeIfAbsentCache<>(raw);
        byte[] version = raw.versionKey("k");
        String loaded = cache.computeIfAbsent("k", key -> {
            assertEquals(0, redis.version(version));
            assertTrue(cache.PUT(key, "B").isSuccess());
            assertEquals("B", cache.get(key));
            trace(redis, version, "explicit", cache.get(key));
            return "A";
        });
        trace(redis, version, "fill", cache.get("k"));
        assertEquals("A", loaded);
        assertEquals("B", cache.get("k"));
        assertEquals(1, redis.version(version));
        assertEquals(1, redis.count("casPut:DIRECT_PUT"));
        assertEquals(1, redis.count("casPut:READ_LOAD"));
        assertEquals(0, redis.markerCount(raw.writeMarkerKey("k")));
    }

    private static void trace(InMemoryConsistencyRedisExecutor redis, byte[] version, String step, String value) {
        System.out.printf("PUT %s version=%d DIRECT_PUT=%d READ_LOAD=%d value=%s%n", step, redis.version(version),
                redis.count("casPut:DIRECT_PUT"), redis.count("casPut:READ_LOAD"), value);
    }
}
