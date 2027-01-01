package com.qingteng.cacheenhance.jetcache.consistency.transaction;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheException;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.transaction.SeededConcurrencyTest.Actor;
import io.lettuce.core.api.sync.RedisCommands;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronization;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

@Execution(ExecutionMode.SAME_THREAD)
@SpringBootTest(classes = {TransactionReviewTest.Config.class, ConsistencyMetricsTest.Config.class}, properties = {
        "jetcache.remote.default.type=redis.consistency",
        "jetcache.remote.default.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
        "jetcache.remote.default.keyPrefix=metrics:",
        "jetcache.remote.default.expireAfterWriteInMillis=60000",
        "jetcache.remote.default.valueEncoder=JAVA",
        "jetcache.remote.default.valueDecoder=JAVA",
        "jetcache.remote.default.keyConvertor=FASTJSON2"
})
class ConsistencyMetricsTest {
    @Configuration(proxyBeanMethods = false)
    static class Config {
        @Bean SimpleMeterRegistry meters() { return new SimpleMeterRegistry(); }
        @Bean SeededConcurrencyTest.Service history() { return new SeededConcurrencyTest.Service(); }
        @Bean SharedLoadIntegrationTest.Service protectedReads() { return new SharedLoadIntegrationTest.Service(); }
    }

    @Autowired private SimpleMeterRegistry meters;
    @Autowired private SeededConcurrencyTest.Service history;
    @Autowired private SharedLoadIntegrationTest.Service protectedReads;
    @Autowired private JdbcTemplate db;
    @Autowired private CacheManager manager;
    @Autowired private AutoConfigureBeans beans;
    private final String id = UUID.randomUUID().toString();
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private RedisCommands<byte[], byte[]> redis;
    private ConsistentRedisCache<String, String> cache;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void prepare() {
        db.execute("create table if not exists seeded_history(id varchar(64) primary key, label varchar(8))");
        assertEquals(1, db.update("insert into seeded_history values(?, 'A')", id));
        assertEquals("A", history.read(id, null));
        Cache<?, ?> current = manager.getCache("history:");
        while (current instanceof ProxyCache) current = ((ProxyCache<?, ?>) current).getTargetCache();
        cache = (ConsistentRedisCache<String, String>) current;
        redis = (RedisCommands<byte[], byte[]>) beans.getCustomContainer().get("remote.default.commands");
        for (String suffix : new String[]{"cas.conflict", "fill.rejected", "write.overlap",
                "invalidate.retry", "invalidate.failure", "load.wait", "marker.expired"}) {
            assertNotNull(meters.find("cache.consistency." + suffix).counter(), "Missing counter " + suffix);
        }
        double retries = count("invalidate.retry");
        double failures = count("invalidate.failure");
        assertTrue(cache.REMOVE(id).isSuccess());
        assertEquals(retries, count("invalidate.retry"));
        assertEquals(failures, count("invalidate.failure"));
    }

    @AfterEach
    void clean() throws InterruptedException {
        worker.shutdownNow();
        assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
        db.update("delete from seeded_history where id=?", id);
        if (cache != null && redis != null) redis.del(cache.cacheKey(id), cache.versionKey(id), cache.writeMarkerKey(id));
    }

    // Reading via find() never creates a meter on behalf of the auto-configuration.
    private double count(String suffix) {
        return meters.find("cache.consistency." + suffix).counters().stream().mapToDouble(Counter::count).sum();
    }

    private void commitB() {
        Actor writer = new Actor('B');
        writer.executeSql.countDown();
        writer.finish.countDown();
        assertEquals("B", history.update(id, writer));
        assertEquals(TransactionSynchronization.STATUS_COMMITTED, writer.transaction.getNow(-1));
    }

    @Test
    void slowReadCountsOneConflictAndOneRejectedFill() throws Exception {
        double conflicts = count("cas.conflict");
        double rejected = count("fill.rejected");
        Actor slow = new Actor('R');
        Future<String> reader = worker.submit(() -> history.read(id, slow));
        try {
            assertEquals("A", slow.reached.get(5, TimeUnit.SECONDS));
            commitB();
            assertEquals("B", cache.GET(id).getValue());
            assertEquals(conflicts, count("cas.conflict"));
            assertEquals(rejected, count("fill.rejected"));
        } finally {
            slow.finish.countDown();
        }
        assertEquals("A", reader.get(5, TimeUnit.SECONDS));
        assertEquals("B", cache.GET(id).getValue());
        assertEquals(conflicts + 1, count("cas.conflict"));
        assertEquals(rejected + 1, count("fill.rejected"));
    }

    @Test
    void secondWriterSeesAnOverlappingTransactionEvenIfTheFirstRollsBack() throws Exception {
        double overlaps = count("write.overlap");
        Actor first = new Actor('X');
        Future<String> rollingBack = worker.submit(() -> history.update(id, first));
        try {
            assertEquals("X", first.reached.get(5, TimeUnit.SECONDS));
            assertEquals(1L, redis.zcard(cache.writeMarkerKey(id)));
            assertEquals(overlaps, count("write.overlap"));
            commitB();
            assertEquals(CacheResultCode.NOT_EXISTS, cache.GET(id).getResultCode());
            assertEquals(1L, redis.zcard(cache.writeMarkerKey(id)));
        } finally {
            first.executeSql.countDown();
            first.finish.countDown();
        }
        assertEquals("X", rollingBack.get(5, TimeUnit.SECONDS));
        assertEquals(TransactionSynchronization.STATUS_ROLLED_BACK, first.transaction.getNow(-1));
        assertEquals(0L, redis.zcard(cache.writeMarkerKey(id)));
        assertEquals("B", history.read(id, null));
        assertEquals(overlaps + 1, count("write.overlap"));
    }

    @Test
    void snapshotCountsExpiredOwnersRatherThanCleanupCalls() {
        double expired = count("marker.expired");
        byte[] marker = cache.writeMarkerKey(id);
        // Scores are epoch milliseconds. No sleeps or changes to the server clock.
        redis.zadd(marker, 1, new byte[]{1});
        redis.zadd(marker, 2, new byte[]{2});
        assertEquals(2L, redis.zcard(marker));
        assertEquals("A", history.read(id, null));
        assertEquals(0L, redis.zcard(marker));
        assertEquals("A", cache.GET(id).getValue());
        assertEquals(expired + 2, count("marker.expired"));
        assertTrue(cache.REMOVE(id).isSuccess());
        assertEquals("A", history.read(id, null));
        assertEquals(expired + 2, count("marker.expired"));
    }

    @Test
    void timedWaitCountsOnceAndDoesNotStartAnotherLoader() throws Exception {
        double waits = count("load.wait");
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Future<String> owner = worker.submit(() -> protectedReads.timed(id, () -> {
            loading.countDown();
            try {
                assertTrue(release.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }));
        try {
            assertTrue(loading.await(5, TimeUnit.SECONDS));
            assertEquals(waits, count("load.wait"));
            CacheException timeout = assertThrows(CacheException.class,
                    () -> protectedReads.timed(id, () -> fail("waiter started a loader")));
            assertTrue(timeout.getCause() instanceof TimeoutException);
        } finally {
            release.countDown();
        }
        assertEquals("ready", owner.get(5, TimeUnit.SECONDS));
        assertEquals("ready", protectedReads.timed(id, () -> fail("owner did not publish")));
        assertEquals(waits + 1, count("load.wait"));
    }
}
