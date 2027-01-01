package com.qingteng.cacheenhance.compare;

import com.github.benmanes.caffeine.cache.Caffeine;
import org.ehcache.jsr107.EhcacheCachingProvider;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.redisson.spring.cache.CacheConfig;
import org.redisson.spring.cache.RedissonSpringCacheManager;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.cache.caffeine.CaffeineCacheManager;
import org.springframework.cache.jcache.JCacheCacheManager;
import org.springframework.cache.transaction.TransactionAwareCacheDecorator;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.cache.RedisCacheWriter;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.Assert;

import javax.cache.configuration.MutableConfiguration;
import javax.cache.expiry.ModifiedExpiryPolicy;
import javax.sql.DataSource;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Same Spring business methods for every Spring Cache backend. The caller owns the data source. */
final class SpringAdapter implements Adapter {
    private static final String CACHE = "compare-items";
    private static final String KEY = "#root.target.cacheKey(#p0)";
    private static final long TTL = 180;
    private final AnnotationConfigApplicationContext context;
    private final Operations service;
    private final Cache cache;
    private final boolean sync;

    @Configuration(proxyBeanMethods = false)
    @EnableCaching(proxyTargetClass = true, order = 0)
    @EnableTransactionManagement(order = 100)
    static class CacheOutside {}

    @Configuration(proxyBeanMethods = false)
    @EnableCaching(proxyTargetClass = true, order = 0)
    @EnableTransactionManagement(order = -100)
    static class CacheInside {}

    static Adapter open(String provider, DataSource ds) {
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        try {
            boolean inside = provider.startsWith("spring-redis-tx-inner");
            ctx.register(inside ? CacheInside.class : CacheOutside.class);
            ctx.registerBean(DataSourceTransactionManager.class, () -> new DataSourceTransactionManager(ds));
            ctx.registerBean(Operations.class, () -> new Operations(ds, provider, inside));
            registerCache(ctx, provider);
            ctx.refresh();
            return new SpringAdapter(ctx, provider);
        } catch (RuntimeException | Error ex) {
            ctx.close();
            throw ex;
        }
    }

    private SpringAdapter(AnnotationConfigApplicationContext ctx, String provider) {
        context = ctx;
        service = ctx.getBean(Operations.class);
        cache = Objects.requireNonNull(ctx.getBean(CacheManager.class).getCache(CACHE));
        sync = provider.endsWith("-sync");
        Assert.state((cache instanceof TransactionAwareCacheDecorator) == provider.startsWith("spring-redis-tx"),
                "Unexpected transaction-aware cache configuration");
    }

    private static void registerCache(AnnotationConfigApplicationContext ctx, String provider) {
        switch (provider) {
            case "spring-redis":
            case "spring-redis-sync":
            case "spring-redis-locking-sync":
            case "spring-redis-tx-inner-locking-sync":
            case "spring-redis-tx":
            case "spring-redis-tx-inner":
                ctx.registerBean(LettuceConnectionFactory.class, () -> {
                    URI uri = redis();
                    return new LettuceConnectionFactory(uri.getHost(), uri.getPort());
                });
                ctx.registerBean(RedisCacheManager.class, () -> {
                    LettuceConnectionFactory factory = ctx.getBean(LettuceConnectionFactory.class);
                    RedisCacheManager.RedisCacheManagerBuilder builder = provider.contains("-locking-")
                            ? RedisCacheManager.builder(RedisCacheWriter.lockingRedisCacheWriter(factory))
                            : RedisCacheManager.builder(factory);
                    builder.cacheDefaults(RedisCacheConfiguration.defaultCacheConfig().entryTtl(Duration.ofSeconds(TTL)));
                    if (provider.startsWith("spring-redis-tx")) builder.transactionAware();
                    return builder.build();
                });
                break;
            case "redisson":
            case "redisson-sync":
                ctx.registerBean(RedissonClient.class, () -> {
                    Config cfg = new Config().setCodec(StringCodec.INSTANCE);
                    URI uri = redis();
                    cfg.useSingleServer().setAddress("redis://" + uri.getHost() + ":" + uri.getPort());
                    return Redisson.create(cfg);
                }, bean -> bean.setDestroyMethodName("shutdown"));
                ctx.registerBean(RedissonSpringCacheManager.class, () -> new RedissonSpringCacheManager(
                        ctx.getBean(RedissonClient.class),
                        Collections.singletonMap(CACHE, new CacheConfig(TimeUnit.SECONDS.toMillis(TTL), 0))));
                break;
            case "caffeine":
            case "caffeine-sync":
                ctx.registerBean(CaffeineCacheManager.class, () -> {
                    CaffeineCacheManager manager = new CaffeineCacheManager();
                    manager.setCaffeine(Caffeine.newBuilder().expireAfterWrite(TTL, TimeUnit.SECONDS));
                    return manager;
                });
                break;
            case "ehcache":
            case "ehcache-sync":
                ctx.registerBean(javax.cache.CacheManager.class, () -> new EhcacheCachingProvider().getCacheManager(),
                        bean -> bean.setDestroyMethodName("close"));
                ctx.registerBean(JCacheCacheManager.class, () -> {
                    javax.cache.CacheManager manager = ctx.getBean(javax.cache.CacheManager.class);
                    manager.createCache(CACHE, new MutableConfiguration<String, String>()
                            .setTypes(String.class, String.class)
                            .setExpiryPolicyFactory(ModifiedExpiryPolicy.factoryOf(
                                    new javax.cache.expiry.Duration(TimeUnit.SECONDS, TTL))));
                    return new JCacheCacheManager(manager);
                });
                break;
            default:
                throw new IllegalArgumentException("Unknown Spring Cache provider " + provider);
        }
    }

    private static URI redis() {
        URI uri = URI.create(System.getenv("JETCACHE_REDIS_URI"));
        Assert.state("redis".equals(uri.getScheme()) && "127.0.0.1".equals(uri.getHost())
                && uri.getPort() > 0 && "/0".equals(uri.getPath()), "Expected disposable loopback Redis database 0");
        return uri;
    }

    @Override public String read(String id, Runnable afterSelect) {
        return sync ? service.syncRead(id, afterSelect) : service.read(id, afterSelect);
    }

    @Override public String update(String id, String value, boolean rollback, Runnable afterCommit) {
        return service.update(id, value, rollback, afterCommit);
    }

    @Override public void invalidate(String id, String value, Runnable afterCommit) {
        service.invalidate(id, value, afterCommit);
    }

    // Probe only. A normal cache get here could itself wait for the current Redis load lock.
    boolean hasRedisLoadLock() {
        try (RedisConnection connection = context.getBean(LettuceConnectionFactory.class).getConnection()) {
            return Boolean.TRUE.equals(connection.keyCommands().exists((CACHE + "~lock").getBytes(StandardCharsets.UTF_8)));
        }
    }

    @Override public String peek(String id) { return cache.get(service.key(id), String.class); }
    @Override public int loads() { return service.loads(); }
    @Override public void close() { context.close(); }

    public static class Operations {
        private final JdbcTemplate db;
        private final String provider;
        private final boolean inside;
        private final AtomicInteger loads = new AtomicInteger();

        Operations(DataSource ds, String provider, boolean inside) {
            this.db = new JdbcTemplate(ds);
            this.provider = provider;
            this.inside = inside;
        }

        public int loads() { return loads.get(); }
        public String key(String id) { return provider + ":" + id; }

        // Check the actual advice order where Spring computes the cache key.
        public String cacheKey(String id) {
            Assert.state(TransactionSynchronizationManager.isSynchronizationActive() == inside
                    && TransactionSynchronizationManager.isActualTransactionActive() == inside,
                    "Unexpected transaction state in cache advice");
            return key(id);
        }

        @Transactional(readOnly = true)
        @Cacheable(cacheNames = CACHE, key = KEY)
        public String read(String id, Runnable afterSelect) {
            return select(id, afterSelect);
        }

        @Transactional(readOnly = true)
        @Cacheable(cacheNames = CACHE, key = KEY, sync = true)
        public String syncRead(String id, Runnable afterSelect) {
            return select(id, afterSelect);
        }

        private String select(String id, Runnable afterSelect) {
            checkTransaction();
            loads.incrementAndGet();
            String captured = db.queryForObject("SELECT label FROM cache_compare WHERE id=?", String.class, id);
            if (afterSelect != null) afterSelect.run();
            return captured;
        }

        @Transactional
        @CachePut(cacheNames = CACHE, key = KEY)
        public String update(String id, String value, boolean rollback, Runnable afterCommit) {
            write(id, value, afterCommit);
            if (rollback) TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
            return value;
        }

        @Transactional
        @CacheEvict(cacheNames = CACHE, key = KEY)
        public void invalidate(String id, String value, Runnable afterCommit) {
            write(id, value, afterCommit);
        }

        private void write(String id, String value, Runnable callback) {
            checkTransaction();
            Assert.state(db.update("UPDATE cache_compare SET label=? WHERE id=?", value, id) == 1, "Row missing");
            if (callback == null && !inside) return;
            int registered = TransactionSynchronizationManager.getSynchronizations().size();
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() {
                    // The inner transaction-aware cache should have registered another synchronization.
                    if (inside) Assert.state(TransactionSynchronizationManager.getSynchronizations().size() > registered + 1,
                            "Missing deferred Spring Cache operation");
                    if (callback != null) callback.run();
                }
            });
        }

        private static void checkTransaction() {
            Assert.state(TransactionSynchronizationManager.isActualTransactionActive()
                    && TransactionSynchronizationManager.isSynchronizationActive(), "No synchronized transaction");
        }
    }
}
