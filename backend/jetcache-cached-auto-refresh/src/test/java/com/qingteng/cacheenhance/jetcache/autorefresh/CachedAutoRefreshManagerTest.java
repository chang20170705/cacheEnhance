// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.alicp.jetcache.AbstractCache;
import com.alicp.jetcache.CacheConfig;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.MultiGetResult;
import com.qingteng.cacheenhance.jetcache.redis.RedisLeaseService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CachedAutoRefreshManagerTest {

    @Test
    @DisplayName("场景：REMOVE 失败；方式：使用失败 cache 执行单 key 刷新，校验不会调用 @Cached 代理方法")
    void removeFailureSkipsInvoke() throws Exception {
        CachedAutoRefreshManager manager = manager();
        Target target = new Target();
        FailingRemoveCache cache = new FailingRemoveCache();
        AutoRefreshTaskDefinition definition = definition(cache, target);

        manager.refreshOne(definition, definition.getEntries().get(0));

        assertEquals(0, target.calls.get());
        manager.destroy();
    }

    @Test
    void missingKeyStillLoadsOnNativeRedis() throws Exception {
        CachedAutoRefreshManager manager = manager();
        try {
            Target target = new Target();
            SuccessfulRemoveCache cache = new SuccessfulRemoveCache() {
                @Override protected CacheResult do_REMOVE(Object key) {
                    return new CacheResult(CacheResultCode.NOT_EXISTS, null);
                }
            };
            AutoRefreshTaskDefinition task = definition(cache, target);
            manager.refreshOne(task, task.getEntries().get(0));
            assertEquals(1, target.calls.get());
        } finally {
            manager.destroy();
        }
    }

    @Test
    void equivalentArgumentArraysShareAnInFlightKey() throws Exception {
        CachedAutoRefreshManager manager = manager();
        try {
            Target target = new Target();
            AutoRefreshTaskDefinition task = definition(new SuccessfulRemoveCache(), target);
            AutoRefreshTaskEntry first = new AutoRefreshTaskEntry(new Object[]{"u1"}, new Object[]{"u1"});
            AutoRefreshTaskEntry second = new AutoRefreshTaskEntry(new Object[]{"u1"}, new Object[]{"u1"});
            target.onLoad = () -> {
                target.onLoad = null;
                manager.refreshOne(task, second);
            };
            manager.refreshOne(task, first);
            assertEquals(1, target.calls.get());
            manager.refreshOne(task, second);
            assertEquals(2, target.calls.get());
        } finally {
            manager.destroy();
        }
    }

    @Test
    @DisplayName("场景：REMOVE 成功；方式：使用成功 cache 执行单 key 刷新，校验会调用代理方法一次")
    void removeSuccessInvokesMethod() throws Exception {
        CachedAutoRefreshManager manager = manager();
        Target target = new Target();
        SuccessfulRemoveCache cache = new SuccessfulRemoveCache();
        AutoRefreshTaskDefinition definition = definition(cache, target);

        manager.refreshOne(definition, definition.getEntries().get(0));

        assertEquals(1, target.calls.get());
        manager.destroy();
    }

    @Test
    @DisplayName("场景：当前实例未获得自动刷新 leader；方式：注册任务后手动 refreshNow，校验不会执行 remove 和代理方法")
    void refreshNowSkipsWhenLeaderNotAcquired() throws Exception {
        FakeLeadership leadership = new FakeLeadership(false);
        CachedAutoRefreshManager manager = manager(leadership);
        Target target = new Target();
        SuccessfulRemoveCache cache = new SuccessfulRemoveCache();

        manager.registerTasks(Collections.singletonList(definition(cache, target, 3_600_000)));
        manager.refreshNow();

        assertEquals(0, cache.removes.get());
        assertEquals(0, target.calls.get());
        manager.destroy();
    }

    @Test
    @DisplayName("场景：当前实例获得自动刷新 leader；方式：注册任务后手动 refreshNow，校验会执行 remove 并调用代理方法")
    void refreshNowRunsWhenLeaderAcquired() throws Exception {
        FakeLeadership leadership = new FakeLeadership(true);
        CachedAutoRefreshManager manager = manager(leadership);
        Target target = new Target();
        SuccessfulRemoveCache cache = new SuccessfulRemoveCache();

        manager.registerTasks(Collections.singletonList(definition(cache, target, 3_600_000)));
        manager.refreshNow();

        assertEquals(1, cache.removes.get());
        assertEquals(1, target.calls.get());
        manager.destroy();
    }

    @Test
    void concurrentRefreshNowMustWaitForTheBlockedLoad() throws Exception {
        CachedAutoRefreshProperties properties = new CachedAutoRefreshProperties();
        properties.setPoolSize(2);
        CachedAutoRefreshManager manager = new CachedAutoRefreshManager(properties, new FakeRedisLeaseService(true));
        ExecutorService callers = Executors.newFixedThreadPool(2);
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(2);
        AtomicInteger completed = new AtomicInteger();
        Target target = new Target();
        target.onLoad = () -> {
            loading.countDown();
            try {
                if (release.await(10, TimeUnit.SECONDS)) {
                    completed.incrementAndGet();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        try {
            SuccessfulRemoveCache cache = new SuccessfulRemoveCache();
            manager.registerTasks(Collections.singletonList(definition(cache, target, 3_600_000)));
            Runnable refresh = () -> {
                manager.refreshNow();
                returned.countDown();
            };
            Future<?> first = callers.submit(refresh);
            assertTrue(loading.await(3, TimeUnit.SECONDS), "first call must reach the target");
            Future<?> second = callers.submit(() -> {
                secondStarted.countDown();
                refresh.run();
            });
            assertTrue(secondStarted.await(3, TimeUnit.SECONDS));
            returned.await(500, TimeUnit.MILLISECONDS);
            assertEquals(1, cache.removes.get());
            assertEquals(1, target.calls.get());
            assertEquals(0, completed.get());
            assertEquals(2L, returned.getCount(), "neither refreshNow may return while the first load is blocked");
            release.countDown();
            first.get(3, TimeUnit.SECONDS);
            second.get(3, TimeUnit.SECONDS);
            assertEquals(2, target.calls.get(), "both calls must run a refresh");
            assertEquals(2, completed.get(), "all invoked loads must finish before return");
        } finally {
            release.countDown();
            callers.shutdownNow();
            manager.destroy();
        }
    }

    @Test
    void manualRefreshCallbackMustNotCancelOrWaitForItsOwnCaller() throws Exception {
        CachedAutoRefreshManager manager = manager();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch reentered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        Target target = new Target();
        target.onLoad = () -> {
            manager.refreshNow();
            reentered.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        try {
            manager.registerTasks(Collections.singletonList(definition(new SuccessfulRemoveCache(), target, 3_600_000)));
            Future<?> outer = caller.submit(() -> {
                manager.refreshNow();
                returned.countDown();
            });
            assertTrue(reentered.await(3, TimeUnit.SECONDS), "a callback must not wait for its own worker");
            assertFalse(returned.await(250, TimeUnit.MILLISECONDS), "the caller still has a running load");
            release.countDown();
            outer.get(3, TimeUnit.SECONDS);
            assertEquals(1, target.calls.get());
        } finally {
            release.countDown();
            caller.shutdownNow();
            manager.destroy();
        }
    }

    @Test
    @DisplayName("场景：手动 refreshNow 前存在已排队的延迟刷新；方式：先排队延迟任务再 refreshNow，校验旧延迟任务被取消且只执行即时刷新")
    void refreshNowCancelsQueuedDelayedRefreshTasksBeforeRunning() throws Exception {
        FakeLeadership leadership = new FakeLeadership(true);
        CachedAutoRefreshManager manager = manager(leadership, 50L);
        Target target = new Target();
        SuccessfulRemoveCache cache = new SuccessfulRemoveCache();
        AutoRefreshTaskDefinition definition = definition(cache, target, 3_600_000);

        manager.registerTasks(Collections.singletonList(definition));
        manager.scheduleRound(definition);
        manager.refreshNow();
        Thread.sleep(120L);

        assertEquals(1, cache.removes.get());
        assertEquals(1, target.calls.get());
        manager.destroy();
    }

    @Test
    @DisplayName("场景：刷新线程内触发 refreshNow；方式：代理方法回调 refreshNow，校验走内联刷新保护且不会等待自身线程池死锁")
    void refreshNowInsideRefreshThreadRunsInlineAndDoesNotDeadlock() throws Exception {
        FakeLeadership leadership = new FakeLeadership(true);
        CachedAutoRefreshManager manager = manager(leadership, 0L);
        CountDownLatch loaded = new CountDownLatch(1);
        Target target = new Target();
        SuccessfulRemoveCache cache = new SuccessfulRemoveCache();
        AutoRefreshTaskDefinition definition = definition(cache, target, 3_600_000);
        AtomicBoolean once = new AtomicBoolean(true);
        target.onLoad = () -> {
            if (once.getAndSet(false)) {
                manager.refreshNow();
            }
            loaded.countDown();
        };

        manager.registerTasks(Collections.singletonList(definition));
        manager.scheduleRound(definition);

        assertTrue(loaded.await(1, TimeUnit.SECONDS));
        assertEquals(1, target.calls.get());
        manager.destroy();
    }


    @Test
    @DisplayName("场景：实例曾获得 leader 但执行前续租失败；方式：注册后令 fake leader 失效，校验 refreshNow 不执行刷新")
    void refreshNowSkipsWhenLeaderRenewFails() throws Exception {
        FakeLeadership leadership = new FakeLeadership(true);
        CachedAutoRefreshManager manager = manager(leadership);
        Target target = new Target();
        SuccessfulRemoveCache cache = new SuccessfulRemoveCache();

        manager.registerTasks(Collections.singletonList(definition(cache, target, 3_600_000)));
        leadership.acquired.set(false);
        manager.refreshNow();

        assertEquals(0, cache.removes.get());
        assertEquals(0, target.calls.get());
        manager.destroy();
    }

    @Test
    @DisplayName("场景：randomDelay 大于 interval；方式：构造随机延迟任务并多次计算执行延迟，校验最大随机延迟被截断到 interval")
    void randomDelayIsCappedByInterval() throws Exception {
        CachedAutoRefreshManager manager = manager();
        Target target = new Target();
        SuccessfulRemoveCache cache = new SuccessfulRemoveCache();
        AutoRefreshTaskDefinition definition = definition(cache, target, 0, 1_000, 5_000, false);

        for (int i = 0; i < 100; i++) {
            long delay = manager.executionDelay(definition, 0, 1);
            assertTrue(delay >= 0 && delay <= 1_000);
        }
        manager.destroy();
    }

    @Test
    @DisplayName("场景：spread 模式；方式：构造 4 个 key 的周期任务，校验每个 key 被均匀分散到 interval 内")
    void spreadDistributesEntriesAcrossInterval() throws Exception {
        CachedAutoRefreshManager manager = manager();
        Target target = new Target();
        SuccessfulRemoveCache cache = new SuccessfulRemoveCache();
        AutoRefreshTaskDefinition definition = definition(cache, target, 0, 1_000, 0, true);

        assertEquals(0, manager.executionDelay(definition, 0, 4));
        assertEquals(250, manager.executionDelay(definition, 1, 4));
        assertEquals(500, manager.executionDelay(definition, 2, 4));
        assertEquals(750, manager.executionDelay(definition, 3, 4));
        manager.destroy();
    }


    private CachedAutoRefreshManager manager() {
        CachedAutoRefreshProperties properties = new CachedAutoRefreshProperties();
        properties.setPoolSize(1);
        return new CachedAutoRefreshManager(properties, new FakeRedisLeaseService(true));
    }

    private CachedAutoRefreshManager manager(AutoRefreshLeadership leadership) {
        return manager(leadership, null);
    }

    private CachedAutoRefreshManager manager(AutoRefreshLeadership leadership, Long fixedExecutionDelayMillis) {
        CachedAutoRefreshProperties properties = new CachedAutoRefreshProperties();
        properties.setPoolSize(1);
        return new CachedAutoRefreshManager(properties, new FakeRedisLeaseService(true)) {
            @Override
            AutoRefreshLeadership newLeaderLock(String lockKey,
                                                String ownerToken,
                                                long ttlMillis) {
                return leadership;
            }

            @Override
            long executionDelay(AutoRefreshTaskDefinition definition, int index, int total) {
                return fixedExecutionDelayMillis == null
                        ? super.executionDelay(definition, index, total)
                        : fixedExecutionDelayMillis;
            }
        };
    }

    private AutoRefreshTaskDefinition definition(AbstractCache<Object, Object> cache, Target target) throws Exception {
        return definition(cache, target, 0);
    }

    private AutoRefreshTaskDefinition definition(AbstractCache<Object, Object> cache,
                                                 Target target,
                                                 long initialDelayMillis) throws Exception {
        return definition(cache, target, initialDelayMillis, 60_000, 0, false);
    }

    private AutoRefreshTaskDefinition definition(AbstractCache<Object, Object> cache,
                                                 Target target,
                                                 long initialDelayMillis,
                                                 long intervalMillis,
                                                 long randomDelayMillis,
                                                 boolean spread) throws Exception {
        Method method = Target.class.getDeclaredMethod("load", String.class);
        return new AutoRefreshTaskDefinition(
                "task",
                "target",
                target,
                method,
                cache,
                Collections.singletonList(new AutoRefreshTaskEntry(new Object[]{"u1"}, "u1")),
                initialDelayMillis,
                intervalMillis,
                randomDelayMillis,
                spread);
    }

    static class Target {
        private final AtomicInteger calls = new AtomicInteger();
        private Runnable onLoad;

        public String load(String id) {
            calls.incrementAndGet();
            if (onLoad != null) {
                onLoad.run();
            }
            return id;
        }
    }

    static class SuccessfulRemoveCache extends AbstractCache<Object, Object> {
        private final CacheConfig<Object, Object> config = new CacheConfig<>();
        protected final AtomicInteger removes = new AtomicInteger();

        @Override
        public <T> T unwrap(Class<T> clazz) {
            throw new IllegalArgumentException(clazz.getName());
        }

        @Override
        public CacheConfig<Object, Object> config() {
            return config;
        }

        @Override
        protected CacheGetResult<Object> do_GET(Object key) {
            return CacheGetResult.NOT_EXISTS_WITHOUT_MSG;
        }

        @Override
        protected MultiGetResult<Object, Object> do_GET_ALL(Set<?> keys) {
            return new MultiGetResult<>(CacheResultCode.SUCCESS, null, Collections.emptyMap());
        }

        @Override
        protected CacheResult do_PUT(Object key, Object value, long expireAfterWrite, TimeUnit timeUnit) {
            return CacheResult.SUCCESS_WITHOUT_MSG;
        }

        @Override
        protected CacheResult do_PUT_ALL(java.util.Map<?, ?> map, long expireAfterWrite, TimeUnit timeUnit) {
            return CacheResult.SUCCESS_WITHOUT_MSG;
        }

        @Override
        protected CacheResult do_REMOVE(Object key) {
            removes.incrementAndGet();
            return CacheResult.SUCCESS_WITHOUT_MSG;
        }

        @Override
        protected CacheResult do_REMOVE_ALL(Set<?> keys) {
            return CacheResult.SUCCESS_WITHOUT_MSG;
        }

        @Override
        protected CacheResult do_PUT_IF_ABSENT(Object key, Object value, long expireAfterWrite, TimeUnit timeUnit) {
            return CacheResult.SUCCESS_WITHOUT_MSG;
        }
    }

    static class FailingRemoveCache extends SuccessfulRemoveCache {
        @Override
        protected CacheResult do_REMOVE(Object key) {
            removes.incrementAndGet();
            return CacheResult.FAIL_WITHOUT_MSG;
        }
    }

    static class FakeLeadership implements AutoRefreshLeadership {
        private final AtomicBoolean acquired;

        FakeLeadership(boolean acquired) {
            this.acquired = new AtomicBoolean(acquired);
        }

        @Override
        public boolean acquireOrRenew() {
            return acquired.get();
        }

        @Override
        public boolean renew() {
            return acquired.get();
        }

        @Override
        public boolean release() {
            acquired.set(false);
            return true;
        }
    }

    static class FakeRedisLeaseService implements RedisLeaseService {
        private final boolean result;

        FakeRedisLeaseService(boolean result) {
            this.result = result;
        }

        @Override
        public boolean acquireOrRenew(byte[] key, byte[] token, long ttlMillis) {
            return result;
        }

        @Override
        public boolean renew(byte[] key, byte[] token, long ttlMillis) {
            return result;
        }

        @Override
        public boolean release(byte[] key, byte[] token) {
            return result;
        }
    }
}
