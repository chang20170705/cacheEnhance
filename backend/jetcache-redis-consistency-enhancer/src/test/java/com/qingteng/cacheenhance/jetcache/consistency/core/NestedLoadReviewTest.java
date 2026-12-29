package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.TestCacheFactory;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NestedLoadReviewTest {
    @Test
    void nestedHitInDifferentCacheMustNotDropOuterReadSnapshot() throws Exception {
        InMemoryConsistencyRedisExecutor redis = new InMemoryConsistencyRedisExecutor();
        ConsistentRedisCache<String, String> rawA = TestCacheFactory.newCache(redis, c -> c.setKeyPrefix("A:"));
        ConsistentRedisCache<String, String> rawB = TestCacheFactory.newCache(redis, c -> c.setKeyPrefix("B:"));
        Cache<String, String> a = new ConsistencyComputeIfAbsentCache<>(rawA);
        Cache<String, String> b = new ConsistencyComputeIfAbsentCache<>(rawB);
        assertTrue(b.PUT("42", "inner").isSuccess());
        AtomicReference<String> database = new AtomicReference<>("old");
        CountDownLatch nestedHit = new CountDownLatch(1);
        CountDownLatch writerFinished = new CountDownLatch(1);
        ExecutorService reader = Executors.newSingleThreadExecutor();
        try {
            Future<String> read = reader.submit(() -> a.computeIfAbsent("42", key -> {
                String snapshot = database.get();
                assertEquals("inner", b.computeIfAbsent(key, ignored -> "unexpected miss"));
                nestedHit.countDown();
                try {
                    assertTrue(writerFinished.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                return snapshot;
            }));
            assertTrue(nestedHit.await(10, TimeUnit.SECONDS));
            VersionContext update = rawA.beginWriteUpdate("42", 0, null);
            try {
                database.set("new");
                assertTrue(a.PUT("42", database.get()).isSuccess());
            } finally {
                rawA.endWriteUpdate(update);
                ConsistencyCacheContext.pop(update);
            }
            assertEquals("new", a.get("42"));
            writerFinished.countDown();
            assertEquals("old", read.get(10, TimeUnit.SECONDS));
            String actual = a.get("42");
            assertTrue(actual == null || database.get().equals(actual),
                    "Expected new or absent after nested B hit, got " + actual);
        } finally {
            writerFinished.countDown();
            reader.shutdownNow();
        }
    }
}
