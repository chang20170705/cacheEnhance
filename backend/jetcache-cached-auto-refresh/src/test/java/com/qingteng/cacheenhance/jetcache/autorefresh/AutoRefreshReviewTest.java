package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.SimpleCacheManager;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.support.GlobalCacheConfig;
import com.alicp.jetcache.anno.support.SpringConfigProvider;
import com.alicp.jetcache.embedded.LinkedHashMapCacheBuilder;
import com.alicp.jetcache.template.QuickConfig;
import com.qingteng.cacheenhance.jetcache.redis.RedisLeaseService;
import org.junit.jupiter.api.Test;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.redis.RedisConnectionFailureException;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

public class AutoRefreshReviewTest {
    public static class SecondsExample {
        @Cached(name = "user:", expire = 300, timeUnit = TimeUnit.SECONDS)
        @CachedAutoRefresh(args = "@argSource.values()", intervalRatio = .8, randomDelay = 30, timeUnit = TimeUnit.SECONDS)
        public String user(Long id) { return id.toString(); }
    }
    public static class RatioExample {
        @Cached(name = "ratio:", expire = 300, timeUnit = TimeUnit.SECONDS)
        @CachedAutoRefresh(args = "@argSource.values()")
        public String user(Long id) { return id.toString(); }
    }
    public static class ExplicitMinimum {
        @Cached(name = "min:", expire = 300, timeUnit = TimeUnit.SECONDS)
        @CachedAutoRefresh(args = "@argSource.values()", minInterval = 241, timeUnit = TimeUnit.SECONDS)
        public String user(Long id) { return id.toString(); }
    }
    public static class ArgSource {
        final AtomicInteger calls = new AtomicInteger();
        public List<List<Long>> values() {
            calls.incrementAndGet();
            return Collections.singletonList(Collections.singletonList(42L));
        }
    }

    // Use the real scanner, real Spring expression parser, and a local cache.
    // An online lease is granted, but the refresh handler is a no-op.
    private static class Fixture implements AutoCloseable {
        final GenericApplicationContext app = new GenericApplicationContext();
        final CachedAutoRefreshProperties props = new CachedAutoRefreshProperties();
        final CachedAutoRefreshManager manager;
        final CachedAutoRefreshScanner scanner;
        final ArgSource args = new ArgSource();
        final AtomicInteger attempts = new AtomicInteger();
        volatile boolean offline;
        volatile boolean follower;
        final CountDownLatch acquiredAfterFailure = new CountDownLatch(1);

        Fixture(Class<?> example, boolean enabled) {
            props.setEnabled(enabled);
            app.registerBean("argSource", ArgSource.class, () -> args);
            app.registerBean("service", example);
            app.refresh();
            SpringConfigProvider provider = new SpringConfigProvider();
            provider.setApplicationContext(app);
            provider.setGlobalCacheConfig(new GlobalCacheConfig());
            SimpleCacheManager cm = new SimpleCacheManager() {
                @Override public <K,V> Cache<K,V> getOrCreateCache(QuickConfig c) {
                    return LinkedHashMapCacheBuilder.createLinkedHashMapCacheBuilder().buildCache();
                }
            };
            manager = new CachedAutoRefreshManager(props, new RedisLeaseService() {
                public boolean acquireOrRenew(byte[] key, byte[] token, long ttl) {
                    attempts.incrementAndGet();
                    if (offline) throw new RedisConnectionFailureException("simulated outage");
                    if (follower) return false;
                    if (attempts.get() > 1) acquiredAfterFailure.countDown();
                    return true;
                }
                public boolean renew(byte[] key, byte[] token, long ttl) { return true; }
                public boolean release(byte[] key, byte[] token) { return true; }
            }, new PreAutoRefreshCache() {
                @Override public void refresh(AutoRefreshTaskDefinition d, AutoRefreshTaskEntry e) {}
            });
            scanner = new CachedAutoRefreshScanner(manager, props, provider, cm);
            scanner.setApplicationContext(app);
        }
        public void close() { manager.destroy(); app.close(); }
    }

    @Test void control_defaultMillisecondsRegisters() {
        try (Fixture f = new Fixture(RatioExample.class, true)) {
            f.scanner.afterSingletonsInstantiated();
            assertEquals(1, f.manager.getDefinitions().size());
            assertEquals(240000L, f.manager.getDefinitions().get(0).getIntervalMillis());
        }
    }
    @Test void readmeSecondsExampleShouldRegister() {
        try (Fixture f = new Fixture(SecondsExample.class, true)) {
            f.props.setDefaultIntervalRatio(.5);
            f.scanner.afterSingletonsInstantiated();
            assertEquals(1, f.manager.getDefinitions().size(), "300s * 0.8 exceeds the 30s global minimum");
            assertEquals(240000L, f.manager.getDefinitions().get(0).getIntervalMillis());
            assertEquals(30000L, f.manager.getDefinitions().get(0).getRandomDelayMillis());
        }
    }
    @Test void explicitMinimumUsesAnnotationUnits() {
        try (Fixture f = new Fixture(ExplicitMinimum.class, true)) {
            f.scanner.afterSingletonsInstantiated();
            assertTrue(f.manager.getDefinitions().isEmpty());
            assertEquals(0, f.args.calls.get());
        }
    }
    @Test void globalRatioShouldApplyWhenAnnotationOmitsRatio() {
        try (Fixture f = new Fixture(RatioExample.class, true)) {
            f.props.setDefaultIntervalRatio(.5);
            f.scanner.afterSingletonsInstantiated();
            assertEquals(1, f.manager.getDefinitions().size());
            assertEquals(150000L, f.manager.getDefinitions().get(0).getIntervalMillis());
        }
    }
    @Test void firstLeaseOutageShouldNotAbortStartup() throws Exception {
        try (Fixture f = new Fixture(RatioExample.class, true)) {
            f.props.setLeaderAcquireIntervalInMillis(1000L);
            f.props.setLeaderAcquireJitterInMillis(0L);
            f.offline = true;
            assertDoesNotThrow(() -> f.scanner.afterSingletonsInstantiated());
            assertEquals(0, f.args.calls.get());
            f.offline = false;
            assertTrue(f.acquiredAfterFailure.await(4, TimeUnit.SECONDS), "background retry should acquire the lease");
            // Wait for the retry to finish publishing tasks under the manager's monitor.
            synchronized (f.manager) {
                assertEquals(1, f.manager.getDefinitions().size());
                assertEquals(1, f.args.calls.get());
            }
        }
    }
    @Test void disabledScannerShouldNotRunArgumentSupplier() {
        try (Fixture f = new Fixture(RatioExample.class, false)) {
            f.scanner.afterSingletonsInstantiated();
            assertEquals(0, f.args.calls.get());
            assertEquals(0, f.attempts.get());
            f.scanner.setEnabled(true);
            assertEquals(1, f.args.calls.get());
            assertEquals(1, f.manager.getDefinitions().size());
            f.scanner.setEnabled(false);
            assertTrue(f.manager.getDefinitions().isEmpty());
            f.manager.setEnabled(true);
            assertEquals(2, f.args.calls.get());
            assertEquals(1, f.manager.getDefinitions().size());
        }
    }
    @Test void followerDefersArgumentEvaluationUntilAcquisition() {
        try (Fixture f = new Fixture(RatioExample.class, true)) {
            f.follower = true;
            f.scanner.afterSingletonsInstantiated();
            assertEquals(0, f.args.calls.get());
            assertTrue(f.manager.getDefinitions().isEmpty());
            f.follower = false;
            f.manager.refreshNow();
            assertEquals(1, f.args.calls.get());
            assertEquals(1, f.manager.getDefinitions().size());
        }
    }
}
