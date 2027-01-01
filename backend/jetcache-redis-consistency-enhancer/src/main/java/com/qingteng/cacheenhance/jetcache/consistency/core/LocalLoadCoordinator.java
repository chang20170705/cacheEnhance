package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics;
import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics.Event;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheException;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/** One in-flight load per physical key on this cache. A signal never carries data. */
final class LocalLoadCoordinator {
    private final ConcurrentHashMap<ByteBuffer, Load> active = new ConcurrentHashMap<>();

    private final ConsistencyMetrics metrics;

    LocalLoadCoordinator() {
        this(ConsistencyMetrics.NONE);
    }

    LocalLoadCoordinator(ConsistencyMetrics metrics) {
        this.metrics = metrics;
    }

    private static final class Load {
        final Thread owner = Thread.currentThread();
        final CountDownLatch done = new CountDownLatch(1);
    }

    <V> V load(byte[] physicalKey, Duration timeout, Supplier<CacheGetResult<V>> read,
               Supplier<V> doubleCheckAndLoad) {
        ByteBuffer key = ByteBuffer.wrap(physicalKey);
        Load mine = new Load();
        long start = timeout == null ? 0 : System.nanoTime();
        for (;;) {
            Load current = active.putIfAbsent(key, mine);
            if (current == null) {
                try {
                    return doubleCheckAndLoad.get();
                } finally {
                    active.remove(key, mine);
                    mine.done.countDown();
                }
            }
            if (current.owner == Thread.currentThread()) {
                // A nested call cannot wait for itself or release its parent's slot.
                return doubleCheckAndLoad.get();
            }
            ConsistencyMetrics.record(metrics, Event.LOAD_WAIT, 1);
            boolean completed;
            try {
                if (timeout == null) {
                    current.done.await();
                    completed = true;
                } else {
                    long remaining = timeout.toNanos() - (System.nanoTime() - start);
                    completed = current.done.await(remaining, TimeUnit.NANOSECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CacheException("Interrupted while waiting for cache load", e);
            }
            // A previous load may have failed, vetoed its fill, or lost its version.
            CacheGetResult<V> result = read.get();
            if (result.isSuccess()) {
                return result.getValue();
            }
            if (!completed) {
                throw new CacheException(new TimeoutException("Timed out waiting for cache load"));
            }
        }
    }
}
