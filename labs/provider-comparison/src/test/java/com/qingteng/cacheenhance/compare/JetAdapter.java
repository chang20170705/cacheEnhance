package com.qingteng.cacheenhance.compare;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CachePenetrationProtect;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.config.EnableMethodCache;
import com.alicp.jetcache.autoconfigure.JetCacheAutoConfiguration;
import com.qingteng.cacheenhance.jetcache.consistency.autoconfigure.ConsistencyRedisAutoConfiguration;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyCacheManager;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Each context has just one JetCache area. The two native variants never install the enhanced manager. */
final class JetAdapter implements Adapter {
    private static final String NAME = "compare-items:";
    private final ConfigurableApplicationContext context;
    private final Items service;
    private final CacheManager manager;
    private final boolean protect;

    static Adapter open(String provider, DataSource ds) {
        boolean enhanced = "cacheenhance".equals(provider);
        boolean protect = enhanced || "jetcache-protected".equals(provider);
        if (!protect && !"jetcache".equals(provider)) throw new IllegalArgumentException(provider);
        ConfigurableApplicationContext app = new SpringApplicationBuilder(Config.class)
                .web(WebApplicationType.NONE)
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("dataSource", ds))
                .properties("spring.main.banner-mode=off", "logging.level.root=WARN",
                        "compare.protect=" + protect,
                        "jetcache.remote.default.type=" + (enhanced ? "redis.consistency" : "redis.lettuce"),
                        "jetcache.remote.default.uri=" + System.getenv("JETCACHE_REDIS_URI"),
                        "jetcache.remote.default.keyPrefix=compare:" + provider + ":",
                        "jetcache.remote.default.valueEncoder=JAVA",
                        "jetcache.remote.default.valueDecoder=JAVA",
                        "jetcache.remote.default.keyConvertor=FASTJSON2",
                        "jetcache.remote.default.expireAfterWriteInMillis=180000")
                .run();
        try {
            JetAdapter adapter = new JetAdapter(app, protect);
            assertEquals(enhanced, adapter.manager instanceof ConsistencyCacheManager, "unexpected JetCache manager");
            return adapter;
        } catch (RuntimeException | Error e) {
            app.close();
            throw e;
        }
    }

    private JetAdapter(ConfigurableApplicationContext context, boolean protect) {
        this.context = context;
        this.service = context.getBean(Items.class);
        this.manager = context.getBean(CacheManager.class);
        this.protect = protect;
    }

    public String read(String id, Runnable afterSelect) {
        return service.read(id, afterSelect);
    }

    public String update(String id, String value, boolean rollback, Runnable afterCommit) {
        return service.update(id, value, rollback, afterCommit);
    }

    public void invalidate(String id, String value, Runnable afterCommit) {
        service.invalidate(id, value, afterCommit);
    }

    public String peek(String id) {
        Cache<String, String> cache = manager.getCache(NAME);
        assertNotNull(cache, "JetCache area has not been initialized");
        assertEquals(protect, cache.config().isCachePenetrationProtect(), "unexpected protection mode");
        CacheGetResult<String> result = cache.GET(id);
        if (result.getResultCode() == CacheResultCode.NOT_EXISTS) return null;
        assertEquals(CacheResultCode.SUCCESS, result.getResultCode(), "cache observation failed");
        return result.getValue();
    }

    public int loads() { return service.loads(); }
    public void close() { context.close(); }

    @Configuration(proxyBeanMethods = false)
    @ImportAutoConfiguration({ConsistencyRedisAutoConfiguration.class, JetCacheAutoConfiguration.class})
    @EnableMethodCache(basePackages = "com.qingteng.cacheenhance.compare", order = 0)
    @EnableTransactionManagement(order = 100)
    public static class Config {
        @Bean
        DataSourceTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        Items items(DataSource ds, @Value("${compare.protect}") boolean protect) {
            return protect ? new ProtectedItems(ds) : new PlainItems(ds);
        }
    }

    public abstract static class Items {
        private final AtomicInteger loads = new AtomicInteger();
        private final JdbcTemplate db;

        Items(DataSource ds) { db = new JdbcTemplate(ds); }

        public int loads() { return loads.get(); }
        public abstract String read(String id, Runnable afterSelect);

        String select(String id, Runnable afterSelect) {
            assertTrue(TransactionSynchronizationManager.isActualTransactionActive());
            loads.incrementAndGet();
            String old = db.queryForObject("SELECT label FROM cache_compare WHERE id=?", String.class, id);
            if (afterSelect != null) afterSelect.run();
            return old;
        }

        @Transactional
        @CacheUpdate(name = NAME, key = "#id", value = "#result")
        public String update(String id, String value, boolean rollback, Runnable afterCommit) {
            change(id, value, afterCommit);
            if (rollback) TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
            return value;
        }

        @Transactional
        @CacheInvalidate(name = NAME, key = "#id")
        public void invalidate(String id, String value, Runnable afterCommit) {
            change(id, value, afterCommit);
        }

        private void change(String id, String value, Runnable afterCommit) {
            assertTrue(TransactionSynchronizationManager.isActualTransactionActive());
            assertEquals(1, db.update("UPDATE cache_compare SET label=? WHERE id=?", value, id));
            if (afterCommit != null) {
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() { afterCommit.run(); }
                });
            }
        }
    }

    public static class PlainItems extends Items {
        PlainItems(DataSource ds) { super(ds); }

        @Override
        @Cached(name = NAME, key = "#id", expire = 180)
        @Transactional(readOnly = true)
        public String read(String id, Runnable afterSelect) { return select(id, afterSelect); }
    }

    public static class ProtectedItems extends Items {
        ProtectedItems(DataSource ds) { super(ds); }

        @Override
        @Cached(name = NAME, key = "#id", expire = 180)
        @CachePenetrationProtect
        @Transactional(readOnly = true)
        public String read(String id, Runnable afterSelect) { return select(id, afterSelect); }
    }
}
