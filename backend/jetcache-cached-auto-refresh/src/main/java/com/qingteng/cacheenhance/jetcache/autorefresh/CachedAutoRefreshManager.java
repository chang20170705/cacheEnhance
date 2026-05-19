package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.alicp.jetcache.Cache;
import com.qingteng.cacheenhance.jetcache.redis.RedisLeaseService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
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
import java.util.UUID;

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
    private final Set<String> runningKeys = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<Boolean> refreshThread = ThreadLocal.withInitial(() -> false);
    private volatile List<AutoRefreshTaskDefinition> definitions = Collections.emptyList();
    private volatile ScheduledFuture<?> leadershipFuture;
    private volatile AutoRefreshLeadership leaderLock;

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

    public void setEnabled(boolean enabled) {
        boolean old = this.enabled.getAndSet(enabled);
        if (old && !enabled) {
            stopLeadership();
        }
    }

    public void registerTasks(List<AutoRefreshTaskDefinition> definitions) {
        stopLeadership();
        this.definitions = Collections.unmodifiableList(new ArrayList<>(definitions));
        if (!enabled.get()) {
            logger.info("cached auto refresh disabled, skip register tasks, count={}", definitions.size());
            return;
        }
        if (definitions.isEmpty()) {
            return;
        }
        electLeader();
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
        if (!enabled.get() || !ensureLeader() || !confirmLeader()) {
            return;
        }
        cancelRefreshTasks();
        if (Boolean.TRUE.equals(refreshThread.get())) {
            runImmediateRefreshTasksInline();
            if (enabled.get() && leader.get() && confirmLeader()) {
                scheduleRefreshTasks(false);
            }
            return;
        }
        List<ScheduledFuture<?>> immediateFutures = scheduleImmediateRefreshTasks();
        waitImmediateRefreshTasks(immediateFutures);
        if (enabled.get() && leader.get() && confirmLeader()) {
            scheduleRefreshTasks(false);
        }
    }

    private void runImmediateRefreshTasksInline() {
        for (AutoRefreshTaskDefinition definition : definitions) {
            for (AutoRefreshTaskEntry entry : definition.getEntries()) {
                if (enabled.get() && confirmLeader()) {
                    refreshOne(definition, entry);
                }
            }
        }
    }

    private List<ScheduledFuture<?>> scheduleImmediateRefreshTasks() {
        List<ScheduledFuture<?>> immediateFutures = new ArrayList<>();
        for (AutoRefreshTaskDefinition definition : definitions) {
            for (AutoRefreshTaskEntry entry : definition.getEntries()) {
                ScheduledFuture<?> future = scheduleTracked(() -> {
                    if (enabled.get() && confirmLeader()) {
                        refreshOne(definition, entry);
                    }
                }, 0L, true);
                immediateFutures.add(future);
            }
        }
        return immediateFutures;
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
        if (!enabled.get() || !confirmLeader()) {
            return;
        }
        List<AutoRefreshTaskEntry> entries = definition.getEntries();
        for (int i = 0; i < entries.size(); i++) {
            AutoRefreshTaskEntry entry = entries.get(i);
            long delay = executionDelay(definition, i, entries.size());
            scheduleTracked(() -> {
                if (enabled.get() && confirmLeader()) {
                    refreshOne(definition, entry);
                }
            }, delay, true);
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
        String runningKey = definition.getTaskId() + ':' + String.valueOf(entry.getCacheKey());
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

    private void electLeaderSafely() {
        try {
            electLeader();
        } catch (Exception e) {
            logger.warn("cached auto refresh leader election failed", e);
            loseLeader();
        }
    }

    private void electLeader() {
        if (!enabled.get() || definitions.isEmpty()) {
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
            if (leader.compareAndSet(false, true)) {
                logger.info("cached auto refresh leader acquired, ownerToken={}, definitions={}",
                        ownerToken, definitions.size());
                scheduleRefreshTasks(true);
            }
        }
    }

    private boolean ensureLeader() {
        if (leader.get()) {
            return true;
        }
        electLeaderSafely();
        return leader.get();
    }

    private boolean confirmLeader() {
        if (!leader.get()) {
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
        for (AutoRefreshTaskDefinition definition : definitions) {
            ScheduledFuture<?> future = executor.scheduleWithFixedDelay(
                    () -> scheduleRound(definition),
                    useInitialDelay ? definition.getInitialDelayMillis() : definition.getIntervalMillis(),
                    definition.getIntervalMillis(),
                    TimeUnit.MILLISECONDS);
            trackRefreshFuture(future);
        }
    }

    private ScheduledFuture<?> scheduleTracked(Runnable task, long delayMillis, boolean removeWhenDone) {
        AtomicReference<ScheduledFuture<?>> holder = new AtomicReference<>();
        Runnable wrapped = () -> {
            refreshThread.set(true);
            try {
                task.run();
            } finally {
                try {
                    ScheduledFuture<?> future = holder.get();
                    if (removeWhenDone && future != null) {
                        refreshFutures.remove(future);
                    }
                } finally {
                    refreshThread.remove();
                }
            }
        };
        ScheduledFuture<?> future = executor.schedule(wrapped, delayMillis, TimeUnit.MILLISECONDS);
        holder.set(future);
        trackRefreshFuture(future);
        return future;
    }

    private void trackRefreshFuture(ScheduledFuture<?> future) {
        refreshFutures.add(future);
    }

    private void loseLeader() {
        if (leader.compareAndSet(true, false)) {
            logger.warn("cached auto refresh leader lost, ownerToken={}", ownerToken);
        }
        cancelRefreshTasks();
    }

    private void stopLeadership() {
        ScheduledFuture<?> future = leadershipFuture;
        if (future != null) {
            future.cancel(false);
            leadershipFuture = null;
        }
        boolean wasLeader = leader.getAndSet(false);
        cancelRefreshTasks();
        if (wasLeader && leaderLock != null) {
            try {
                leaderLock.release();
            } catch (Exception e) {
                logger.warn("cached auto refresh leader release failed, ownerToken={}", ownerToken, e);
            }
        }
        leaderLock = null;
    }

    private void cancelRefreshTasks() {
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
    public void destroy() {
        stopLeadership();
        executor.shutdownNow();
        leadershipExecutor.shutdownNow();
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
