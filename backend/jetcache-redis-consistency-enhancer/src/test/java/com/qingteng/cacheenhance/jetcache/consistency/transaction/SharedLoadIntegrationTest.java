package com.qingteng.cacheenhance.jetcache.consistency.transaction;

import com.alicp.jetcache.CacheException;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CachePenetrationProtect;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "JETCACHE_REDIS_INTEGRATION", matches = "true")
@SpringBootTest(classes = {TransactionReviewTest.Config.class, SharedLoadIntegrationTest.Service.class},
        properties = {
                "jetcache.remote.default.type=redis.consistency",
                "jetcache.remote.default.uri=${JETCACHE_REDIS_URI}",
                "jetcache.remote.default.keyPrefix=wait:",
                "jetcache.remote.default.expireAfterWriteInMillis=60000",
                "jetcache.remote.default.valueEncoder=JAVA",
                "jetcache.remote.default.valueDecoder=JAVA",
                "jetcache.remote.default.keyConvertor=FASTJSON2"
        })
class SharedLoadIntegrationTest {
    private static final String NAME = "wait-user:";
    @Autowired private JdbcTemplate db;
    @Autowired private Service service;
    @Autowired private CacheManager manager;

    public static class Service {
        @Autowired private JdbcTemplate db;

        @Cached(name = NAME, key = "#id", expire = 60)
        @CachePenetrationProtect
        public String read(String id, Runnable afterSelect) {
            String value = db.queryForObject("select label from wait_items where id=?", String.class, id);
            afterSelect.run();
            return value;
        }

        @Cached(name = "wait-timeout:", key = "#id", expire = 60)
        @CachePenetrationProtect(timeout = 50, timeUnit = TimeUnit.MILLISECONDS)
        public String timed(String id, Runnable hook) {
            hook.run();
            return "ready";
        }

        @CacheInvalidate(name = NAME, key = "#id")
        @Transactional
        public void invalidate(String id) {
            change(id);
        }

        @CacheUpdate(name = NAME, key = "#id", value = "#result")
        @Transactional
        public String publish(String id) {
            change(id);
            return "B";
        }

        @CacheInvalidate(name = NAME, key = "#id")
        @Transactional
        public void reject(String id) {
            throw new IllegalArgumentException("rejected before SQL");
        }

        private void change(String id) {
            assertEquals(1, db.update("update wait_items set label='B' where id=?", id));
        }
    }

    @Test
    void annotationTimeoutDoesNotLeakCheckedExceptionsOrStartAnotherLoad() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        String id = UUID.randomUUID().toString();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<String> first = pool.submit(() -> service.timed(id, () -> {
                started.countDown();
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }));
            assertTrue(started.await(3, TimeUnit.SECONDS));
            CacheException error = assertThrows(CacheException.class,
                    () -> service.timed(id, () -> fail("parallel load on timeout")));
            assertTrue(error.getCause() instanceof TimeoutException);
            release.countDown();
            assertEquals("ready", first.get(3, TimeUnit.SECONDS));
            assertEquals("ready", service.timed(id, () -> fail("owner did not publish")));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @RepeatedTest(5)
    void committedInvalidationDoesNotShareAnOldLoad() throws Exception {
        lateReader(false);
    }

    @RepeatedTest(5)
    void failedWriteEvictingAPublishedValueDoesNotShareAnOldLoad() throws Exception {
        lateReader(true);
    }

    private void lateReader(boolean rejection) throws Exception {
        String id = UUID.randomUUID().toString();
        db.execute("create table if not exists wait_items(id varchar(64) primary key,label varchar(8))");
        db.update("insert into wait_items values(?, 'A')", id);
        ExecutorService readers = Executors.newFixedThreadPool(2);
        CountDownLatch loaded = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> waiter = new AtomicReference<>();
        AtomicInteger reloads = new AtomicInteger();
        try {
            Future<String> old = readers.submit(() -> service.read(id, () -> {
                loaded.countDown();
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }));
            assertTrue(loaded.await(5, TimeUnit.SECONDS));
            if (rejection) {
                assertEquals("B", service.publish(id));
                assertEquals("B", manager.getCache(NAME).get(id));
                assertThrows(IllegalArgumentException.class, () -> service.reject(id));
            } else {
                service.invalidate(id);
            }
            assertEquals("B", db.queryForObject("select label from wait_items where id=?", String.class, id));
            assertEquals(CacheResultCode.NOT_EXISTS, manager.getCache(NAME).GET(id).getResultCode());
            Future<String> late = readers.submit(() -> {
                waiter.set(Thread.currentThread());
                return service.read(id, reloads::incrementAndGet);
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!waiting(waiter.get()) && !late.isDone() && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertTrue(waiting(waiter.get()), "R2 must wait for R1");
            assertEquals(0, reloads.get());
            release.countDown();
            assertEquals("A", old.get(5, TimeUnit.SECONDS));
            assertEquals("B", late.get(5, TimeUnit.SECONDS));
            assertEquals(1, reloads.get());
            assertEquals("B", manager.getCache(NAME).get(id));
            assertEquals("B", service.read(id, () -> fail("R3 must hit Redis")));
        } finally {
            release.countDown();
            readers.shutdownNow();
        }
    }

    private boolean waiting(Thread thread) {
        if (thread == null || thread.getState() != Thread.State.WAITING) {
            return false;
        }
        for (StackTraceElement entry : thread.getStackTrace()) {
            if (entry.getClassName().endsWith(".LocalLoadCoordinator")
                    || entry.getMethodName().equals("synchronizedLoad")) {
                return true;
            }
        }
        return false;
    }
}
