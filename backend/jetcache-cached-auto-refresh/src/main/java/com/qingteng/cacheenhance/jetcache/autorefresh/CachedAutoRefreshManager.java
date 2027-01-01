// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.qingteng.cacheenhance.jetcache.redis.RedisLeaseService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantLock;

public class CachedAutoRefreshManager implements DisposableBean {

    private static final Logger logger = LoggerFactory.getLogger(CachedAutoRefreshManager.class);

    private final ScheduledThreadPoolExecutor executor;
    private final ScheduledThreadPoolExecutor leadershipExecutor;
    private final CachedAutoRefreshProperties properties;
    private final RedisLeaseService leaseService;
    private final PreAutoRefreshCache preAutoRefreshCache;
    private final AtomicBoolean enabled;
    private final AtomicBoolean leader = new AtomicBoolean(false);
    private final String ownerToken = UUID.randomUUID().toString();
    private final List<ScheduledFuture<?>> refreshFutures = Collections.synchronizedList(new ArrayList<>());
    private final Set<RunningKey> runningKeys = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<Boolean> refreshThread = ThreadLocal.withInitial(() -> false);
    private final ReentrantLock manualRefreshLock = new ReentrantLock();
    private volatile List<AutoRefreshTaskDefinition> definitions = Collections.emptyList();
    private Supplier<List<AutoRefreshTaskDefinition>> taskSource;
    private volatile ScheduledFuture<?> leadershipFuture;
    private volatile AutoRefreshLeadership leaderLock;
    // A candidate already owns a lease while the scanner is still resolving business arguments.
    private AutoRefreshLeadership heldLease;
    // Incremented under the manager monitor when a schedule is cancelled. A running
    // round can outlive its cancelled future and must not publish into its successor.
    private volatile long scheduleGeneration;

    public CachedAutoRefreshManager(CachedAutoRefreshProperties properties, RedisLeaseService leaseService) {
        this(properties, leaseService, new PreAutoRefreshCache());
    }

    public CachedAutoRefreshManager(CachedAutoRefreshProperties properties,
                                    RedisLeaseService leaseService,
                                    PreAutoRefreshCache preAutoRefreshCache) {
        this.properties = properties;
        this.leaseService = leaseService;
        this.preAutoRefreshCache = preAutoRefreshCache;
        int poolSize = Math.max(1, properties.getPoolSize());
        this.executor = new ScheduledThreadPoolExecutor(poolSize, new AutoRefreshThreadFactory());
        this.executor.setRemoveOnCancelPolicy(true);
        this.leadershipExecutor = new ScheduledThreadPoolExecutor(1, new AutoRefreshThreadFactory("jetcache-auto-refresh-leader-"));
        this.leadershipExecutor.setRemoveOnCancelPolicy(true);
        this.enabled = new AtomicBoolean(properties.isEnabled());
    }

    public boolean isEnabled() {
        return enabled.get();
    }

    public synchronized void setEnabled(boolean enabled) {
        boolean old = this.enabled.getAndSet(enabled);
        if (old && !enabled) {
            stopLeadership();
        } else if (!old && enabled) {
            startLeadership();
        }
    }

    public void registerTasks(List<AutoRefreshTaskDefinition> definitions) {
        List<AutoRefreshTaskDefinition> fixed = new ArrayList<>(definitions);
        registerTaskSource(fixed.isEmpty() ? null : () -> fixed);
    }

    synchronized void registerTaskSource(Supplier<List<AutoRefreshTaskDefinition>> source) {
        stopLeadership();
        taskSource = source;
        startLeadership();
    }

    private void startLeadership() {
        if (!enabled.get() || taskSource == null) {
            return;
        }
        // The first attempt can fail while Redis is starting. Always install the retry task.
        electLeaderSafely();
        if (!enabled.get() || taskSource == null || leadershipFuture != null) {
            return; // A scan may have disabled or re-registered this manager.
        }
        long interval = Math.max(1_000L, Math.min(
                positive(properties.getLeaderRenewIntervalInMillis(), 30_000L),
                positive(properties.getLeaderAcquireIntervalInMillis(), 10_000L)));
        long initialDelay = randomJitter();
        leadershipFuture = leadershipExecutor.scheduleWithFixedDelay(this::electLeaderSafely,
                initialDelay, interval, TimeUnit.MILLISECONDS);
    }

    public List<AutoRefreshTaskDefinition> getDefinitions() {
        return definitions;
    }

    public void refreshNow() {
        // Serialise manual rounds separately from the monitor used by workers and lease renewal.
        // Cancelling a running Future with cancel(false) wakes its caller before the load finishes.
        boolean inline = Boolean.TRUE.equals(refreshThread.get());
        if (inline) {
            // A worker must never wait for the round that is waiting for this worker.
            if (!manualRefreshLock.tryLock()) {
                return;
            }
        } else {
            manualRefreshLock.lock();
        }
        try {
            runManualRefresh(inline);
        } finally {
            manualRefreshLock.unlock();
        }
    }

    private void runManualRefresh(boolean inline) {
        final long generation;
        final List<AutoRefreshTaskDefinition> snapshot;
        synchronized (this) {
            if (!enabled.get() || !ensureLeader() || !confirmLeader(scheduleGeneration)) {
                return;
            }
            cancelRefreshTasks();
            generation = scheduleGeneration;
            snapshot = definitions;
        }

        // Never wait for workers or call business code while holding the manager monitor.
        List<ScheduledFuture<?>> immediateFutures = new ArrayList<>();
        for (AutoRefreshTaskDefinition definition : snapshot) {
            for (AutoRefreshTaskEntry entry : definition.getEntries()) {
                if (inline) {
                    if (!confirmLeader(generation)) {
                        return;
                    }
                    refreshOne(definition, entry);
                } else {
                    ScheduledFuture<?> future = scheduleEntry(generation, definition, entry, 0L);
                    if (future == null) {
                        return; // A newer schedule has already cancelled this batch.
                    }
                    immediateFutures.add(future);
                }
            }
        }
        waitImmediateRefreshTasks(immediateFutures);
        synchronized (this) {
            if (confirmLeader(generation)) {
                scheduleRefreshTasks(false);
            }
        }
    }

    private void waitImmediateRefreshTasks(List<ScheduledFuture<?>> immediateFutures) {
        for (ScheduledFuture<?> future : immediateFutures) {
            try {
                future.get();
            } catch (CancellationException e) {
                logger.debug("cached auto refresh immediate task cancelled");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("cached auto refresh immediate task interrupted", e);
                return;
            } catch (ExecutionException e) {
                logger.warn("cached auto refresh immediate task failed", e.getCause());
            } finally {
                refreshFutures.remove(future);
            }
        }
    }

    void scheduleRound(AutoRefreshTaskDefinition definition) {
        scheduleRound(definition, scheduleGeneration);
    }

    private void scheduleRound(AutoRefreshTaskDefinition definition, long generation) {
        if (!confirmLeader(generation)) {
            return;
        }
        List<AutoRefreshTaskEntry> entries = definition.getEntries();
        for (int i = 0; i < entries.size(); i++) {
            AutoRefreshTaskEntry entry = entries.get(i);
            long delay = executionDelay(definition, i, entries.size());
            if (scheduleEntry(generation, definition, entry, delay) == null) {
                return;
            }
        }
    }

    long executionDelay(AutoRefreshTaskDefinition definition, int index, int total) {
        if (definition.isSpread() && total > 1) {
            return Math.max(0L, definition.getIntervalMillis() * index / total);
        }
        long randomDelayMillis = definition.getRandomDelayMillis();
        if (randomDelayMillis > 0) {
            long maxDelayMillis = Math.min(randomDelayMillis, definition.getIntervalMillis());
            return ThreadLocalRandom.current().nextLong(maxDelayMillis + 1);
        }
        return 0L;
    }

    void refreshOne(AutoRefreshTaskDefinition definition, AutoRefreshTaskEntry entry) {
        if (!enabled.get()) {
            return;
        }
        RunningKey runningKey = new RunningKey(definition.getTaskId(), entry.getCacheKey());
        if (!runningKeys.add(runningKey)) {
            logger.debug("cached auto refresh skip running key, taskId={}, cacheKey={}",
                    definition.getTaskId(), entry.getCacheKey());
            return;
        }
        try {
            removeAndInvoke(definition, entry);
        } finally {
            runningKeys.remove(runningKey);
        }
    }

    private void removeAndInvoke(AutoRefreshTaskDefinition definition, AutoRefreshTaskEntry entry) {
        preAutoRefreshCache.refresh(definition, entry);
    }

    private synchronized void electLeaderSafely() {
        try {
            electLeader();
        } catch (Exception e) {
            logger.warn("cached auto refresh leader election failed", e);
            loseLeader();
        }
    }

    private void electLeader() {
        if (!enabled.get() || taskSource == null) {
            loseLeader();
            return;
        }
        AutoRefreshLeadership lock = leaderLock();
        if (leader.get()) {
            if (!lock.renew()) {
                logger.warn("cached auto refresh leader renew failed, ownerToken={}", ownerToken);
                loseLeader();
            }
            return;
        }
        if (lock.acquireOrRenew()) {
            heldLease = lock;
            // Resolving args can invoke business code. Do it only after acquisition and
            // check that we still own the lease before publishing the resulting tasks.
            List<AutoRefreshTaskDefinition> scanned = taskSource.get();
            if (heldLease != lock) {
                return; // A reentrant scan changed the registration.
            }
            if (!enabled.get() || scanned.isEmpty() || !lock.renew()) {
                // An empty scan can be transient. Yield to other nodes and retry at
                // the next election instead of renewing an empty schedule forever.
                loseLeader();
                return;
            }
            definitions = Collections.unmodifiableList(new ArrayList<>(scanned));
            leader.set(true);
            logger.info("cached auto refresh leader acquired, ownerToken={}, definitions={}",
                    ownerToken, definitions.size());
            scheduleRefreshTasks(true);
        }
    }

    private boolean ensureLeader() {
        if (leader.get()) {
            return true;
        }
        electLeaderSafely();
        return leader.get();
    }

    private synchronized boolean confirmLeader(long generation) {
        if (generation != scheduleGeneration || !enabled.get() || !leader.get()) {
            return false;
        }
        try {
            if (leaderLock().renew()) {
                return true;
            }
            logger.warn("cached auto refresh leader check failed, ownerToken={}", ownerToken);
        } catch (Exception e) {
            logger.warn("cached auto refresh leader check failed, ownerToken={}", ownerToken, e);
        }
        loseLeader();
        return false;
    }

    private AutoRefreshLeadership leaderLock() {
        AutoRefreshLeadership current = leaderLock;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (leaderLock == null) {
                leaderLock = newLeaderLock(properties.getLeaderKey(), ownerToken,
                        positive(properties.getLeaderTtlInMillis(), 120_000L));
            }
            return leaderLock;
        }
    }

    AutoRefreshLeadership newLeaderLock(String lockKey, String ownerToken, long ttlMillis) {
        return new AutoRefreshLeaderLock(leaseService, lockKey, ownerToken, ttlMillis);
    }

    private void scheduleRefreshTasks(boolean useInitialDelay) {
        cancelRefreshTasks();
        long generation = scheduleGeneration;
        for (AutoRefreshTaskDefinition definition : definitions) {
            ScheduledFuture<?> future = executor.scheduleWithFixedDelay(
                    () -> scheduleRound(definition, generation),
                    useInitialDelay ? definition.getInitialDelayMillis() : definition.getIntervalMillis(),
                    definition.getIntervalMillis(),
                    TimeUnit.MILLISECONDS);
            refreshFutures.add(future);
        }
    }

    private synchronized ScheduledFuture<?> scheduleEntry(long generation, AutoRefreshTaskDefinition definition,
                                                         AutoRefreshTaskEntry entry, long delayMillis) {
        if (generation != scheduleGeneration || !enabled.get() || !leader.get()) {
            return null;
        }
        AtomicReference<ScheduledFuture<?>> holder = new AtomicReference<>();
        Runnable wrapped = () -> {
            refreshThread.set(true);
            try {
                if (confirmLeader(generation)) {
                    refreshOne(definition, entry);
                }
            } finally {
                refreshThread.remove();
                refreshFutures.remove(holder.get());
            }
        };
        // Even zero-delay workers must enter confirmLeader on this monitor before
        // reaching the cleanup above, so tracking is complete when they start.
        ScheduledFuture<?> future = executor.schedule(wrapped, delayMillis, TimeUnit.MILLISECONDS);
        holder.set(future);
        refreshFutures.add(future);
        return future;
    }

    private void loseLeader() {
        if (leader.compareAndSet(true, false)) {
            logger.warn("cached auto refresh leader lost, ownerToken={}", ownerToken);
        }
        cancelRefreshTasks();
        definitions = Collections.emptyList();
        releaseHeldLease();
    }

    private void stopLeadership() {
        ScheduledFuture<?> future = leadershipFuture;
        if (future != null) {
            future.cancel(false);
            leadershipFuture = null;
        }
        leader.set(false);
        cancelRefreshTasks();
        definitions = Collections.emptyList();
        releaseHeldLease();
        leaderLock = null;
    }

    private void releaseHeldLease() {
        if (heldLease != null) {
            try {
                // Redis compares the owner token, so a successor's lease is safe
                // even if this process's lease expired while scanning.
                heldLease.release();
                heldLease = null;
            } catch (Exception e) {
                // Keep the reference for a later shutdown attempt. TTL is the fallback.
                logger.warn("cached auto refresh leader release failed, ownerToken={}", ownerToken, e);
            }
        }
    }

    private void cancelRefreshTasks() {
        scheduleGeneration++;
        synchronized (refreshFutures) {
            for (ScheduledFuture<?> future : refreshFutures) {
                future.cancel(false);
            }
            refreshFutures.clear();
        }
    }

    private long randomJitter() {
        long jitter = Math.max(0L, properties.getLeaderAcquireJitterInMillis());
        if (jitter == 0L) {
            return 0L;
        }
        return ThreadLocalRandom.current().nextLong(jitter + 1);
    }

    private static long positive(long value, long defaultValue) {
        return value > 0 ? value : defaultValue;
    }

    @Override
    public synchronized void destroy() {
        enabled.set(false);
        taskSource = null;
        stopLeadership();
        executor.shutdownNow();
        leadershipExecutor.shutdownNow();
    }

    // With no key expression, JetCache uses Object[] arguments as the key.
    private static final class RunningKey {
        private final Object[] parts;
        private final int hash;

        RunningKey(String taskId, Object key) {
            this.parts = new Object[]{taskId, key};
            this.hash = Arrays.deepHashCode(parts);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof RunningKey && Arrays.deepEquals(parts, ((RunningKey) other).parts);
        }
    }

    private static class AutoRefreshThreadFactory implements ThreadFactory {
        private final AtomicInteger count = new AtomicInteger();
        private final String prefix;

        private AutoRefreshThreadFactory() {
            this("jetcache-auto-refresh-");
        }

        private AutoRefreshThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread thread = new Thread(r, prefix + count.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }
}
