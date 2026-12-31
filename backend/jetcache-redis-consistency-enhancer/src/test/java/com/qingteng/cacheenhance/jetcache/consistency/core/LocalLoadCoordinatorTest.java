package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheException;
import com.alicp.jetcache.CacheInvokeException;
import com.alicp.jetcache.CacheLoader;
import com.alicp.jetcache.LoadingCache;
import com.qingteng.cacheenhance.jetcache.consistency.support.InMemoryConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.TestCacheFactory;
import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class LocalLoadCoordinatorTest {
    private final InMemoryConsistencyRedisExecutor redis = new InMemoryConsistencyRedisExecutor();
    private final ConsistentRedisCache<String, String> raw = TestCacheFactory.newCache(redis,
            config -> config.setCachePenetrationProtect(true));
    private final Cache<String, String> cache = new ConsistencyComputeIfAbsentCache<>(raw);
    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch finish = new CountDownLatch(1);

    @AfterEach
    void stop() throws Exception {
        finish.countDown();
        pool.shutdownNow();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        assertFalse(ReadLoadContext.isActive());
    }

    private Future<String> first(Supplier<String> result, boolean cacheNull) throws Exception {
        CacheLoader<String, String> loader = k -> {
            started.countDown();
            assertTrue(finish.await(10, TimeUnit.SECONDS));
            return result.get();
        };
        Future<String> f = pool.submit(() -> cache.computeIfAbsent("k", loader, cacheNull));
        assertTrue(started.await(3, TimeUnit.SECONDS));
        return f;
    }

    // Do not release the owner until the other thread really is waiting on it.
    private Future<String> waiter(Supplier<String> read, AtomicReference<Thread> thread) throws Exception {
        Future<String> f = pool.submit(() -> {
            thread.set(Thread.currentThread());
            return read.get();
        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!f.isDone() && System.nanoTime() < deadline) {
            Thread t = thread.get();
            if (t != null && (t.getState() == Thread.State.WAITING || t.getState() == Thread.State.TIMED_WAITING)) {
                for (StackTraceElement frame : t.getStackTrace()) {
                    if (frame.getClassName().equals(LocalLoadCoordinator.class.getName())) {
                        return f;
                    }
                }
            }
            Thread.sleep(1);
        }
        throw new AssertionError("Reader never waited for the owner");
    }

    @Test
    void staleFillIsRejectedAndOnlyOneOfTwelveWaitersReloads() throws Exception {
        Future<String> old = first(() -> "A", false);
        assertTrue(cache.REMOVE("k").isSuccess());
        AtomicInteger loads = new AtomicInteger();
        List<Future<String>> readers = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            readers.add(waiter(() -> cache.computeIfAbsent("k", k -> {
                loads.incrementAndGet();
                return "B";
            }), new AtomicReference<>()));
        }
        assertEquals(0, loads.get());
        assertEquals("different", cache.computeIfAbsent("other", k -> "different"));
        finish.countDown();
        assertEquals("A", old.get());
        for (Future<String> f : readers) {
            assertEquals("B", f.get());
        }
        assertEquals(1, loads.get());
        assertEquals("B", raw.get("k"));
        assertEquals(3, redis.count("readSnapshot"), "waiters do not retain stale snapshots");
    }

    @Test
    void getAndGetAllWaitOnTheSamePhysicalKeyAsCompute() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        raw.config().setLoader(k -> { calls.incrementAndGet(); return "new"; });
        Cache<String, String> loading = new ConsistencyComputeIfAbsentCache<>(new LoadingCache<>(raw));
        Future<String> old = first(() -> "old", false);
        Future<String> one = waiter(() -> loading.get("k"), new AtomicReference<>());
        Future<String> many = waiter(() -> loading.getAll(Collections.singleton("k")).get("k"), new AtomicReference<>());
        assertTrue(raw.PUT("k", "published").isSuccess());
        finish.countDown();
        assertEquals("old", old.get());
        assertEquals("published", one.get());
        assertEquals("published", many.get());
        assertEquals(0, calls.get());
    }

    @Test
    void onlyOneOwnerForACacheableResult() throws Exception {
        Future<String> f = first(() -> "A", false);
        Future<String> waiting = waiter(() -> cache.computeIfAbsent("k", k -> fail("second load")), new AtomicReference<>());
        finish.countDown();
        assertEquals("A", f.get());
        assertEquals("A", waiting.get());
        assertEquals(1, redis.count("readSnapshot"));
    }

    @Test
    void cachedNullIsAHit() throws Exception {
        Future<String> f = first(() -> null, true);
        Future<String> waiting = waiter(() -> cache.computeIfAbsent("k", k -> fail("cached null")), new AtomicReference<>());
        finish.countDown();
        assertNull(f.get());
        assertNull(waiting.get());
        assertTrue(raw.GET("k").isSuccess());
    }

    @Test
    void uncachedNullIsNotShared() throws Exception {
        Future<String> f = first(() -> null, false);
        Future<String> waiting = waiter(() -> cache.computeIfAbsent("k", k -> "found"), new AtomicReference<>());
        finish.countDown();
        assertNull(f.get());
        assertEquals("found", waiting.get());
    }

    @Test
    void exceptionReleasesTheSlotAndDoesNotLeakToWaiters() throws Exception {
        Future<String> f = first(() -> {throw new IllegalArgumentException("failed");}, false);
        Future<String> waiting = waiter(() -> cache.computeIfAbsent("k", k -> "retried"), new AtomicReference<>());
        finish.countDown();
        assertTrue(assertThrows(ExecutionException.class, f::get).getCause() instanceof CacheInvokeException);
        assertEquals("retried", waiting.get());
    }

    @Test
    void timeoutCannotStartASecondLoaderOrReleaseTheOwner() throws Exception {
        Future<String> f = first(() -> "winner", false);
        raw.config().setPenetrationProtectTimeout(Duration.ofMillis(20));
        CacheException e = assertThrows(CacheException.class,
                () -> cache.computeIfAbsent("k", k -> fail("concurrent load")));
        assertTrue(e.getCause() instanceof TimeoutException);
        raw.config().setPenetrationProtectTimeout(null);
        Future<String> following = waiter(() -> cache.computeIfAbsent("k", k -> fail()), new AtomicReference<>());
        finish.countDown();
        assertEquals("winner", f.get());
        assertEquals("winner", following.get());
    }

    @Test
    void interruptedWaiterPreservesInterruptionAndOwner() throws Exception {
        Future<String> f = first(() -> "winner", false);
        AtomicReference<Thread> thread = new AtomicReference<>();
        Future<String> waiting = waiter(() -> {
            CacheException e = assertThrows(CacheException.class,
                    () -> cache.computeIfAbsent("k", k -> fail("concurrent load")));
            assertTrue(e.getCause() instanceof InterruptedException);
            assertTrue(Thread.currentThread().isInterrupted());
            return "interrupted";
        }, thread);
        thread.get().interrupt();
        assertEquals("interrupted", waiting.get());
        finish.countDown();
        assertEquals("winner", f.get());
        assertEquals("winner", raw.get("k"));
    }

    @Test
    void sameThreadReentryDoesNotDeadlockOrReleaseOuterSlot() {
        assertEquals("outer", cache.computeIfAbsent("k", k -> {
            assertEquals("nested", cache.computeIfAbsent(k, inner -> "nested"));
            return "outer";
        }));
        assertFalse(ReadLoadContext.isActive());
    }
}
