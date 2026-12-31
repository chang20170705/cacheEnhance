package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.alicp.jetcache.SimpleCacheManager;
import com.alicp.jetcache.anno.support.SpringConfigProvider;
import com.alicp.jetcache.embedded.LinkedHashMapCacheBuilder;
import com.qingteng.cacheenhance.jetcache.redis.RedisLeaseService;
import org.junit.jupiter.api.Test;
import org.springframework.context.support.GenericApplicationContext;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AutoRefreshAuditTest {
    private static final long HOUR = TimeUnit.HOURS.toMillis(1);

    // Both nodes use the default key. Each test stays well inside the 120 s lease.
    private static final class SharedLease implements RedisLeaseService {
        private String owner;
        private final AtomicInteger releases = new AtomicInteger();

        synchronized void expire() {
            owner = null;
        }

        @Override
        public synchronized boolean acquireOrRenew(byte[] key, byte[] token, long ttl) {
            if (owner == null) {
                owner = new String(token, StandardCharsets.UTF_8);
            }
            return renew(key, token, ttl);
        }

        @Override
        public synchronized boolean renew(byte[] key, byte[] token, long ttl) {
            return new String(token, StandardCharsets.UTF_8).equals(owner);
        }

        @Override
        public synchronized boolean release(byte[] key, byte[] token) {
            if (!new String(token, StandardCharsets.UTF_8).equals(owner)) {
                return false;
            }
            owner = null;
            releases.incrementAndGet();
            return true;
        }
    }

    private static class Node extends CachedAutoRefreshManager implements AutoCloseable {
        Node(SharedLease lease, Recorder recorder) {
            super(properties(), lease, recorder);
        }

        private static CachedAutoRefreshProperties properties() {
            CachedAutoRefreshProperties properties = new CachedAutoRefreshProperties();
            properties.setPoolSize(1);
            return properties;
        }

        @Override
        public void close() {
            destroy();
        }
    }

    private static final class Recorder extends PreAutoRefreshCache {
        final List<Object> keys = new CopyOnWriteArrayList<>();
        final CountDownLatch freshRan = new CountDownLatch(1);

        @Override
        public void refresh(AutoRefreshTaskDefinition definition, AutoRefreshTaskEntry entry) {
            keys.add(entry.getCacheKey());
            if ("fresh".equals(entry.getCacheKey())) {
                freshRan.countDown();
            }
        }
    }

    private static List<AutoRefreshTaskDefinition> tasks(String key, long initialDelay) throws Exception {
        AutoRefreshTaskEntry entry = new AutoRefreshTaskEntry(new Object[]{key}, key);
        return Collections.singletonList(new AutoRefreshTaskDefinition(
                "task", "service", "service", String.class.getMethod("concat", String.class),
                LinkedHashMapCacheBuilder.createLinkedHashMapCacheBuilder().buildCache(),
                Collections.singletonList(entry), initialDelay, HOUR, 0L, false));
    }

    @Test
    void controlHealthyLeaderExcludesFollowerUntilDisabled() throws Exception {
        SharedLease lease = new SharedLease();
        Recorder recorder = new Recorder();
        try (Node leader = new Node(lease, recorder); Node follower = new Node(lease, recorder)) {
            leader.registerTasks(tasks("leader", HOUR));
            follower.registerTasks(tasks("follower", HOUR));
            follower.refreshNow();
            assertTrue(recorder.keys.isEmpty());
            leader.refreshNow();
            assertEquals(Collections.singletonList("leader"), recorder.keys);
            leader.setEnabled(false);
            recorder.keys.clear();
            follower.refreshNow();
            assertEquals(Collections.singletonList("follower"), recorder.keys);
        }
    }

    @Test
    void emptySpringScanShouldNotKeepHealthyNodeFromRefreshing() throws Exception {
        SharedLease lease = new SharedLease();
        Recorder recorder = new Recorder();
        try (GenericApplicationContext app = new GenericApplicationContext();
             Node empty = new Node(lease, recorder); Node healthy = new Node(lease, recorder)) {
            app.refresh();
            CachedAutoRefreshScanner scanner = new CachedAutoRefreshScanner(
                    empty, Node.properties(), new SpringConfigProvider(), new SimpleCacheManager());
            scanner.setApplicationContext(app);
            synchronized (empty) {
                // Do not let a background retry race the healthy node's first attempt.
                scanner.afterSingletonsInstantiated();
                assertTrue(empty.getDefinitions().isEmpty());
                healthy.registerTasks(tasks("healthy", HOUR));
            }
            healthy.refreshNow();
            assertEquals(Collections.singletonList("healthy"), recorder.keys,
                    "a scan with no tasks must yield the lease to a node with work");
        }
    }

    @Test
    void failingScanShouldReleaseAcquiredLeaseOnShutdown() throws Exception {
        SharedLease lease = new SharedLease();
        Recorder recorder = new Recorder();
        AtomicInteger scans = new AtomicInteger();
        try (Node broken = new Node(lease, recorder)) {
            broken.registerTaskSource(() -> {
                scans.incrementAndGet();
                throw new IllegalStateException("scan failed after acquiring the lease");
            });
            assertTrue(scans.get() > 0);
        }
        try (Node healthy = new Node(lease, recorder)) {
            healthy.registerTasks(tasks("healthy", HOUR));
            healthy.refreshNow();
            assertEquals(Collections.singletonList("healthy"), recorder.keys,
                    "the failed candidate has shut down, so there is no owner left");
        }
    }

    @Test
    void emptyAndFailedScansShouldYieldAndRetryInBackground() throws Exception {
        SharedLease lease = new SharedLease();
        Recorder recorder = new Recorder();
        CachedAutoRefreshProperties properties = Node.properties();
        properties.setLeaderAcquireJitterInMillis(0L);
        properties.setLeaderAcquireIntervalInMillis(1_000L);
        CachedAutoRefreshManager node = new CachedAutoRefreshManager(properties, lease, recorder);
        List<AutoRefreshTaskDefinition> valid = tasks("fresh", 0L);
        AtomicInteger scans = new AtomicInteger();
        try {
            node.registerTaskSource(() -> {
                int attempt = scans.incrementAndGet();
                if (attempt == 1) {
                    return Collections.emptyList();
                }
                if (attempt == 2) {
                    throw new IllegalStateException("transient scan failure");
                }
                return valid;
            });
            assertTrue(recorder.freshRan.await(5, TimeUnit.SECONDS));
            assertEquals(3, scans.get());
            assertEquals(2, lease.releases.get(), "both unusable scans must release before retrying");
            assertEquals(Collections.singletonList("fresh"), recorder.keys);
        } finally {
            node.destroy();
        }
    }

    @Test
    void expiredCandidateShouldNotReleaseTheSuccessorsLease() throws Exception {
        SharedLease lease = new SharedLease();
        Recorder recorder = new Recorder();
        List<AutoRefreshTaskDefinition> stale = tasks("stale", 0L);
        List<AutoRefreshTaskDefinition> valid = tasks("healthy", HOUR);
        try (Node candidate = new Node(lease, recorder); Node successor = new Node(lease, recorder)) {
            candidate.registerTaskSource(() -> {
                lease.expire();
                successor.registerTasks(valid);
                return stale;
            });
            assertTrue(candidate.getDefinitions().isEmpty());
            successor.refreshNow();
            assertEquals(Collections.singletonList("healthy"), recorder.keys);
            assertEquals(0, lease.releases.get(), "the expired token must not delete its successor's lease");
        }
    }

    @Test
    void reloadShouldDiscardEntriesFromAnOldRoundStillPreparingItsDelay() throws Exception {
        CountDownLatch preparingOldEntry = new CountDownLatch(1);
        CountDownLatch resumeOldRound = new CountDownLatch(1);
        Recorder recorder = new Recorder();
        try (Node node = new Node(new SharedLease(), recorder) {
            @Override
            long executionDelay(AutoRefreshTaskDefinition task, int index, int total) {
                if ("old".equals(task.getEntries().get(index).getCacheKey())) {
                    preparingOldEntry.countDown();
                    try {
                        if (!resumeOldRound.await(5, TimeUnit.SECONDS)) {
                            throw new AssertionError("reload did not finish");
                        }
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(ex);
                    }
                }
                return 0L;
            }
        }) {
            node.registerTasks(tasks("old", 0));
            try {
                assertTrue(preparingOldEntry.await(5, TimeUnit.SECONDS));
                node.registerTasks(tasks("fresh", 0));
            } finally {
                resumeOldRound.countDown();
            }
            // One worker: any stale callback is enqueued before the new round's callback.
            assertTrue(recorder.freshRan.await(5, TimeUnit.SECONDS));
            assertEquals(Collections.singletonList("fresh"), recorder.keys,
                    "no old key should be removed or reloaded under the new registration");
        }
    }
}
