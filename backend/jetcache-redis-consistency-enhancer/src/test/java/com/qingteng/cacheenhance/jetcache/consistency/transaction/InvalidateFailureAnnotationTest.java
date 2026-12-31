package com.qingteng.cacheenhance.jetcache.consistency.transaction;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CacheType;
import com.alicp.jetcache.template.QuickConfig;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyCacheOperationService;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = {TransactionReviewTest.Config.class, InvalidateFailureAnnotationTest.Commands.class},
        properties = {
                "jetcache.remote.default.type=redis.consistency",
                "jetcache.remote.default.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
                "jetcache.remote.default.keyPrefix=invalidate-enhanced:",
                "jetcache.remote.default.valueEncoder=JAVA",
                "jetcache.remote.default.valueDecoder=JAVA",
                "jetcache.remote.default.keyConvertor=FASTJSON2",
                "jetcache.remote.plain.type=redis.lettuce",
                "jetcache.remote.plain.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
                "jetcache.remote.plain.keyPrefix=invalidate-plain:",
                "jetcache.remote.plain.valueEncoder=JAVA",
                "jetcache.remote.plain.valueDecoder=JAVA",
                "jetcache.remote.plain.keyConvertor=FASTJSON2"
        })
class InvalidateFailureAnnotationTest {
    private static final String NAME = "invalidate-annotations:";

    public static class Commands {
        @Transactional
        @CacheInvalidate(name = NAME, key = "#id + ':denied'", condition = "false")
        @CacheInvalidate(name = NAME, key = "#result ?: (#id + ':fallback')")
        @CacheInvalidate(name = NAME, key = "#id + ':guard'", condition = "#result != 'skip'")
        @CacheInvalidate(area = "plain", name = NAME, key = "#id")
        @CacheInvalidate(name = NAME, key = "#ids", multi = true)
        public String evict(String id, String[] ids, IOException failure) throws IOException {
            if (failure != null) {
                throw failure;
            }
            return id + ":result";
        }
    }

    @Autowired
    private Commands commands;
    @Autowired
    private CacheManager manager;
    private Cache<String, String> enhanced;
    private Cache<String, String> plain;
    private final String id = UUID.randomUUID().toString();
    private final String[] ids = {id, id + ":second", id};

    @BeforeEach
    void seed() {
        enhanced = cache("default");
        plain = cache("plain");
        for (String suffix : new String[]{"", ":second", ":denied", ":fallback", ":guard", ":result"}) {
            assertTrue(enhanced.PUT(id + suffix, "old").isSuccess());
        }
        assertTrue(plain.PUT(id, "old").isSuccess());
    }

    @Test
    void checkedFailureInvalidatesOnlyEligibleEnhancedKeys() {
        IOException failure = new IOException("committed with a checked exception");
        assertSame(failure, assertThrows(IOException.class, () -> commands.evict(id, ids, failure)));

        assertMissing(enhanced, id, id + ":second");
        // Evaluating the expressions with a null result would evict both fallback and guard.
        assertEquals("old", enhanced.get(id + ":fallback"));
        assertEquals("old", enhanced.get(id + ":guard"));
        assertEquals("old", enhanced.get(id + ":result"));
        assertEquals("old", enhanced.get(id + ":denied"));
        assertEquals("old", plain.get(id));
    }

    @Test
    void redisErrorDoesNotMaskBusinessFailureOrPreventRemainingKeys() {
        ConsistencyCacheOperationService<?, ?> operations = enhanced.unwrap(ConsistencyCacheOperationService.class);
        ConsistencyRedisExecutor original = operations.getRedisExecutor();
        AtomicInteger attempts = new AtomicInteger();
        operations.replaceRedisExecutor(new InMemoryConsistencyRedisExecutor() {
            @Override
            public boolean invalidate(byte[] key, byte[] version, byte[] marker, long ttl, long now,
                                      long timeout, long markerTtl) {
                if (attempts.incrementAndGet() == 1) {
                    throw new IllegalStateException("simulated Redis failure");
                }
                return original.invalidate(key, version, marker, ttl, now, timeout, markerTtl);
            }
        });
        IOException failure = new IOException("original exception");
        try {
            assertSame(failure, assertThrows(IOException.class, () -> commands.evict(id, ids, failure)));
        } finally {
            operations.replaceRedisExecutor(original);
        }
        assertEquals(2, attempts.get(), "Only one attempt per distinct key");
        assertEquals("old", enhanced.get(id));
        assertMissing(enhanced, id + ":second");
    }

    @Test
    void normalReturnUsesResultAndInvalidatesBothAreas() throws IOException {
        assertEquals(id + ":result", commands.evict(id, ids, null));

        assertMissing(enhanced, id, id + ":second", id + ":guard", id + ":result");
        assertMissing(plain, id);
        assertEquals("old", enhanced.get(id + ":fallback"));
        assertEquals("old", enhanced.get(id + ":denied"));
    }

    private Cache<String, String> cache(String area) {
        return manager.getOrCreateCache(QuickConfig.newBuilder(area, NAME)
                .cacheType(CacheType.REMOTE).expire(Duration.ofMinutes(1)).build());
    }

    private static void assertMissing(Cache<String, String> cache, String... keys) {
        for (String key : keys) {
            assertEquals(CacheResultCode.NOT_EXISTS, cache.GET(key).getResultCode(), key);
        }
    }
}
