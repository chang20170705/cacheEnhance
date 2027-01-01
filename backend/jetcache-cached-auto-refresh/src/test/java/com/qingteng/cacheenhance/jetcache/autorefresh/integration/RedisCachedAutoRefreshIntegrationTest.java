package com.qingteng.cacheenhance.jetcache.autorefresh.integration;

import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.config.EnableMethodCache;
import com.qingteng.cacheenhance.jetcache.autorefresh.CachedAutoRefresh;
import com.qingteng.cacheenhance.jetcache.autorefresh.CachedAutoRefreshManager;
import com.qingteng.cacheenhance.jetcache.autorefresh.AutoRefreshTaskDefinition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Lazy;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

@SpringBootTest(
        classes = RedisCachedAutoRefreshIntegrationTest.TestApplication.class,
        properties = {
                "jetcache.remote.default.type=redis.consistency",
                "jetcache.remote.default.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
                "spring.redis.url=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
                "spring.data.redis.url=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
                "jetcache.remote.default.keyPrefix=${JETCACHE_REDIS_KEY_PREFIX:it:consistency:20260509:}",
                "jetcache.remote.default.expireAfterWriteInMillis=60000",
                "jetcache.remote.default.valueEncoder=JAVA",
                "jetcache.remote.default.valueDecoder=JAVA",
                "jetcache.remote.default.keyConvertor=FASTJSON2",
                "jetcache.remote.default.versionTtlExtraInMillis=30000",
                "jetcache.remote.default.poolConfig.maxTotal=4",
                "jetcache.auto-refresh.pool-size=1",
                "jetcache.auto-refresh.leader-key=${JETCACHE_REDIS_KEY_PREFIX:it:consistency:20260509:}auto-refresh:leader:${random.uuid}",
                "jetcache.auto-refresh.leader-acquire-jitter-in-millis=0"
        }
)
class RedisCachedAutoRefreshIntegrationTest {

    private static final String RUN_ID = UUID.randomUUID().toString();
    private static final String VALID_ID = "auto-valid-" + RUN_ID;
    private static final String FILTERED_ID = "skip";
    private static final AtomicInteger LAZY_UNRELATED_CREATED = new AtomicInteger();

    @Autowired
    private CachedAutoRefreshManager autoRefreshManager;

    @Autowired
    private AutoRefreshUserService userService;

    @Test
    @DisplayName("场景：自动刷新创建时剔除 condition=false 入参；方式：启动真实 Spring/JetCache 上下文，校验任务只保留有效入参")
    void conditionFalseArgsAreRejectedWhenTaskCreated() {
        List<AutoRefreshTaskDefinition> definitions = autoRefreshManager.getDefinitions();

        assertFalse(definitions.isEmpty());
        assertEquals(1, definitions.get(0).getEntries().size());
        assertEquals(VALID_ID, definitions.get(0).getEntries().get(0).getCacheKey());
    }

    @Test
    @DisplayName("场景：自动刷新扫描器遇到无注解 lazy bean；方式：启动上下文后校验扫描过程不会提前实例化无关 lazy bean")
    void scannerDoesNotInstantiateUnannotatedLazyBeans() {
        assertEquals(0, LAZY_UNRELATED_CREATED.get());
    }

    @Test
    @DisplayName("场景：自动刷新执行 remove 后调用 @Cached 代理方法；方式：先缓存旧值再改 DB，手动触发 refreshNow 后校验缓存变为新值且回源次数增加一次")
    void refreshNowRemovesAndInvokesCachedProxyMethod() {
        userService.reset(VALID_ID, "old");
        assertEquals("old", userService.getUser(VALID_ID));
        assertEquals(1, userService.loadCount(VALID_ID));

        assertStored("old");
        userService.reset(VALID_ID, "new");
        autoRefreshManager.refreshNow();

        // A call to getUser here could silently repair a REMOVE-only refresh.
        assertEquals(2, userService.loadCount(VALID_ID), "refreshNow must invoke the loader");
        assertStored("new");
        assertEquals(0, userService.loadCount(FILTERED_ID));
        assertEquals("new", userService.getUser(VALID_ID));
        assertEquals(2, userService.loadCount(VALID_ID));
    }

    private void assertStored(String expected) {
        CacheGetResult<?> result = autoRefreshManager.getDefinitions().get(0).getCache().GET(VALID_ID);
        assertEquals(CacheResultCode.SUCCESS, result.getResultCode());
        assertEquals(expected, result.getValue());
    }

    @SpringBootApplication
    @EnableMethodCache(basePackages = "com.qingteng.cacheenhance.jetcache.autorefresh.integration", order = 0)
    static class TestApplication {

        @Bean
        AutoRefreshUserService autoRefreshUserService() {
            return new AutoRefreshUserService();
        }

        @Bean
        AutoRefreshArgs autoRefreshArgs() {
            return new AutoRefreshArgs();
        }

        @Bean
        @Lazy
        LazyUnrelatedBean lazyUnrelatedBean() {
            LAZY_UNRELATED_CREATED.incrementAndGet();
            return new LazyUnrelatedBean();
        }
    }

    static class LazyUnrelatedBean {
    }

    static class AutoRefreshArgs {
        public List<List<Object>> userArgs() {
            return Arrays.asList(
                    Collections.singletonList(VALID_ID),
                    Collections.singletonList(FILTERED_ID)
            );
        }
    }

    static class AutoRefreshUserService {
        private final Map<String, String> db = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> loads = new ConcurrentHashMap<>();

        @Cached(name = "auto-user:", key = "#id", condition = "#id != 'skip'", expire = 300, timeUnit = TimeUnit.SECONDS)
        @CachedAutoRefresh(args = "@autoRefreshArgs.userArgs()", initialDelay = 3_600, interval = 3_600, minInterval = 1, timeUnit = TimeUnit.SECONDS)
        public String getUser(String id) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            return db.get(id);
        }

        void reset(String id, String value) {
            db.put(id, value);
        }

        int loadCount(String id) {
            AtomicInteger count = loads.get(id);
            return count == null ? 0 : count.get();
        }
    }
}
