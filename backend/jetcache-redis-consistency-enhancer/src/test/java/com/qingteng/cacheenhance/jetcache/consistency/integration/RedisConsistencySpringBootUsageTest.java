package com.qingteng.cacheenhance.jetcache.consistency.integration;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheConfigException;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheBuilder;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CacheRefresh;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.config.EnableMethodCache;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyJetCacheRegistrar;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheBuilder;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(
        classes = RedisConsistencySpringBootUsageTest.TestApplication.class,
        properties = {
                "jetcache.remote.default.type=redis.consistency",
                "jetcache.remote.default.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
                "jetcache.remote.default.keyPrefix=${JETCACHE_REDIS_KEY_PREFIX:it:consistency:20260509:}",
                "jetcache.remote.default.expireAfterWriteInMillis=60000",
                "jetcache.remote.default.valueEncoder=JAVA",
                "jetcache.remote.default.valueDecoder=JAVA",
                "jetcache.remote.default.keyConvertor=FASTJSON2",
                "jetcache.remote.default.versionTtlExtraInMillis=30000",
                "jetcache.remote.default.poolConfig.maxTotal=4"
        }
)
class RedisConsistencySpringBootUsageTest {

    private static final String RUN_ID = UUID.randomUUID().toString();

    @Autowired
    private AutoConfigureBeans autoConfigureBeans;

    @Autowired
    private CacheManager cacheManager;

    @Autowired
    private UserService userService;

    @Test
    @DisplayName("场景：Spring Boot 自动配置注册 redis.consistency；方式：启动真实 JetCache 上下文，校验 remote.default builder 类型")
    void springBootRegistersRedisConsistencyRemoteType() {
        CacheBuilder builder = autoConfigureBeans.getRemoteCacheBuilders().get("default");

        assertTrue(builder instanceof ConsistencyRedisCacheBuilder);
    }

    @Test
    @DisplayName("场景：真实 service 使用 @Cached/@CacheUpdate；方式：通过 Spring AOP 调用 service，校验 update 后 cached 读取新值")
    void serviceCachedAndCacheUpdateUseConsistencyCache() {
        String id = key("1");
        userService.reset(id, "v1");

        assertEquals("v1", userService.getUser(id));
        assertEquals("v1", userService.getUser(id));
        assertEquals(1, userService.loadCount(id));

        assertEquals("v2", userService.updateUser(id, "v2"));
        assertEquals("v2", userService.getUser(id));
    }

    @Test
    @DisplayName("场景：真实 service 使用 @CacheInvalidate；方式：先缓存旧值再删除并重置 DB，校验 invalidate 后重新回源")
    void serviceCacheInvalidateRemovesCachedValue() {
        String id = key("2");
        userService.reset(id, "v1");

        assertEquals("v1", userService.getUser(id));
        userService.invalidateUser(id, "v2");

        assertEquals("v2", userService.getUser(id));
        assertEquals(2, userService.loadCount(id));
    }

    @Test
    @DisplayName("场景：注解 condition=false 边界；方式：调用 skip key，校验 @Cached 不读写缓存且每次都回源")
    void conditionFalseDoesNotUseCache() {
        userService.reset("skip", "v1");

        assertEquals("v1", userService.getUserWithCondition("skip"));
        assertEquals("v1", userService.getUserWithCondition("skip"));

        assertEquals(2, userService.loadCount("skip"));
    }

    @Test
    @DisplayName("场景：真实注解 multi @CacheUpdate 触发 putAll；方式：批量更新两个 key 后逐个 @Cached 读取，校验两个 value 都来自缓存且互不串 version")
    void multiCacheUpdateUsesPutAllForMultipleKeys() {
        String m1 = key("m1");
        String m2 = key("m2");
        userService.reset(m1, "old-1");
        userService.reset(m2, "old-2");

        userService.updateUsers(Arrays.asList(m1, m2), Arrays.asList("new-1", "new-2"));

        assertEquals("new-1", userService.getMultiUser(m1));
        assertEquals("new-2", userService.getMultiUser(m2));
        assertEquals(0, userService.loadCount(m1));
        assertEquals(0, userService.loadCount(m2));
    }

    @Test
    @DisplayName("场景：真实注解 multi @CacheUpdate 的 key 不是 Iterable/数组；方式：调用后读取 versionKey，校验与 JetCache 官方路径一致不提前推进 version")
    void multiCacheUpdateWithScalarKeyDoesNotBeginWrite() {
        String id = key("multi-scalar");
        userService.reset(id, "old");
        ConsistentRedisCache<String, String> cache = multiUserCache();

        userService.updateUsersWithScalarKey(id, Arrays.asList("new"));

        assertNull(redisGet(cache.versionKey(id)));
    }

    @Test
    @DisplayName("场景：真实注解 multi @CacheInvalidate 触发 removeAll；方式：先缓存两个 key，再批量删除并更新 DB，校验两个 key 都重新回源")
    void multiCacheInvalidateUsesRemoveAllForMultipleKeys() {
        String rm1 = key("rm1");
        String rm2 = key("rm2");
        userService.reset(rm1, "v1");
        userService.reset(rm2, "v2");
        assertEquals("v1", userService.getMultiUser(rm1));
        assertEquals("v2", userService.getMultiUser(rm2));

        userService.invalidateUsers(Arrays.asList(rm1, rm2), Arrays.asList("nv1", "nv2"));

        assertEquals("nv1", userService.getMultiUser(rm1));
        assertEquals("nv2", userService.getMultiUser(rm2));
        assertEquals(2, userService.loadCount(rm1));
        assertEquals(2, userService.loadCount(rm2));
    }

    @Test
    @DisplayName("Spring 事务回调与内存业务数据配合真实 Redis，验证写标记、版本推进和旧读回填保护")
    void transactionalCacheUpdateMarksWriteBeforeBusinessMethodAndAfterCommitUpdatesCache() throws Exception {
        String id = key("tx-marker");
        userService.reset(id, "old");
        assertEquals("old", userService.getTxUser(id));
        ConsistentRedisCache<String, String> cache = txUserCache();
        cache.remove(id);
        long initialVersion = Long.parseLong(new String(redisGet(cache.versionKey(id)), StandardCharsets.US_ASCII));
        userService.prepareBlockedTxUpdate();

        AtomicReference<String> updateResult = new AtomicReference<>();
        Thread updateThread = new Thread(() -> updateResult.set(userService.updateTxUserBlocking(id, "new")));
        updateThread.start();
        assertTrue(userService.awaitTxUpdateEntered());

        assertRedisZcardAtLeast(cache.writeMarkerKey(id), 1L);
        assertEquals(initialVersion + 1,
                Long.parseLong(new String(redisGet(cache.versionKey(id)), StandardCharsets.US_ASCII)));

        userService.prepareBlockedCachedRead();
        AtomicReference<String> cachedRead = new AtomicReference<>();
        Thread cachedThread = new Thread(() -> cachedRead.set(userService.getTxUserBlocking(id)));
        cachedThread.start();
        assertTrue(userService.awaitCachedReadCaptured());

        userService.releaseTxUpdate();
        updateThread.join(3_000);
        assertEquals("new", updateResult.get());
        assertTrue(userService.wasTxActiveInUpdateMethod());
        assertRedisZcardEquals(cache.writeMarkerKey(id), 0L);
        assertEquals("new", cache.GET(id).getValue(), "The update must publish without a loader");

        userService.releaseCachedRead();
        cachedThread.join(3_000);

        assertEquals("old", cachedRead.get());
        assertEquals("new", cache.GET(id).getValue(), "The old read must not overwrite the update");
        assertEquals("new", userService.getTxUser(id));
    }

    @Test
    @DisplayName("场景：@CacheUpdate key 依赖 #result 配置错误；方式：启动独立 Spring 上下文触发注解扫描，校验容器初始化阶段失败")
    void cacheUpdateKeyMustNotReferenceResult() {
        Exception exception = assertThrows(Exception.class, () -> {
            ConfigurableApplicationContext context = new SpringApplicationBuilder(InvalidResultKeyApplication.class)
                    .properties(integrationProperties())
                    .run();
            context.close();
        });
        assertTrue(hasCause(exception, CacheConfigException.class), exception.toString());
    }

    @Test
    @DisplayName("场景：保留 JetCache 原生 @CacheRefresh 行为；方式：先 @Cached 加载旧值，再修改 DB 并轮询等待原生 refresh 后缓存值变新")
    void nativeCacheRefreshReloadsValue() throws Exception {
        String id = key("rf1");
        userService.reset(id, "rv1");
        assertEquals("rv1", userService.getRefreshUser(id));

        userService.resetOnlyDb(id, "rv2");

        assertEventuallyEquals("rv2", () -> userService.getRefreshUser(id));
        assertTrue(userService.loadCount(id) >= 2);
    }

    @Test
    @DisplayName("场景：JDK proxy + 接口方法声明 @CacheUpdate；方式：阻塞业务方法并读取真实 Redis，校验进入 origin 前已登记 version/writeMarker")
    void jdkProxyInterfaceCacheUpdateMarksWriteBeforeBusinessMethod() throws Exception {
        String[] properties = Arrays.copyOf(integrationProperties(), integrationProperties().length + 1);
        properties[properties.length - 1] = "spring.aop.proxy-target-class=false";
        ConfigurableApplicationContext context = new SpringApplicationBuilder(JdkProxyApplication.class)
                .properties(properties)
                .run();
        try {
            JdkProxyUserApi api = context.getBean(JdkProxyUserApi.class);
            CacheManager localCacheManager = context.getBean(CacheManager.class);
            String id = key("jdk-proxy");
            api.reset(id, "old");
            assertEquals("old", api.getUser(id));
            ConsistentRedisCache<String, String> cache = unwrapConsistentCache(
                    localCacheManager.getCache("default", "jdk-user:"));

            api.prepareBlockedUpdate();
            AtomicReference<String> updateResult = new AtomicReference<>();
            Thread updateThread = new Thread(() -> updateResult.set(api.updateBlocking(id, "new")));
            updateThread.start();

            assertTrue(api.awaitUpdateEntered());
            assertRedisZcardAtLeast(cache.writeMarkerKey(id), 1L);
            assertNotNull(redisGet(cache.versionKey(id)));

            api.releaseUpdate();
            updateThread.join(3_000);

            assertEquals("new", updateResult.get());
            assertRedisZcardEquals(cache.writeMarkerKey(id), 0L);
        } finally {
            context.close();
        }
    }

    @SpringBootApplication
    @EnableMethodCache(basePackages = "com.qingteng.cacheenhance.jetcache.consistency.integration", order = 0)
    @EnableTransactionManagement(order = 100)
    static class TestApplication {

        @Bean
        UserService userService() {
            return new UserService();
        }

        @Bean
        PlatformTransactionManager transactionManager() {
            return new RecordingTransactionManager();
        }
    }

    @SpringBootApplication
    @EnableMethodCache(basePackages = "com.qingteng.cacheenhance.jetcache.consistency.integration", order = 0)
    static class InvalidResultKeyApplication {

        @Bean
        InvalidResultKeyService invalidResultKeyService() {
            return new InvalidResultKeyService();
        }
    }

    static class UserService {

        private final Map<String, String> db = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> loads = new ConcurrentHashMap<>();
        private volatile CountDownLatch txUpdateEntered;
        private volatile CountDownLatch txUpdateMayContinue;
        private volatile CountDownLatch cachedReadCaptured;
        private volatile CountDownLatch cachedReadMayReturn;
        private volatile boolean txActiveInUpdateMethod;

        void reset(String id, String value) {
            db.put(id, value);
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).set(0);
        }

        int loadCount(String id) {
            AtomicInteger count = loads.get(id);
            return count == null ? 0 : count.get();
        }

        void resetOnlyDb(String id, String value) {
            db.put(id, value);
        }

        @Cached(name = "user:", key = "#id", expire = 60)
        public String getUser(String id) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            return db.get(id);
        }

        @Cached(name = "tx-user:", key = "#id", expire = 60)
        public String getTxUser(String id) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            return db.get(id);
        }

        @Cached(name = "tx-user:", key = "#id", expire = 60)
        public String getTxUserBlocking(String id) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            String value = db.get(id);
            CountDownLatch captured = cachedReadCaptured;
            CountDownLatch mayReturn = cachedReadMayReturn;
            if (captured != null && mayReturn != null) {
                captured.countDown();
                await(mayReturn);
            }
            return value;
        }

        @Cached(name = "user-condition:", key = "#id", condition = "#id != 'skip'", expire = 60)
        public String getUserWithCondition(String id) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            return db.get(id);
        }

        @Cached(name = "multi-user:", key = "#id", expire = 60)
        public String getMultiUser(String id) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            return db.get(id);
        }

        @Cached(name = "refresh-user:", key = "#id", expire = 60)
        @CacheRefresh(refresh = 1)
        public String getRefreshUser(String id) {
            loads.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet();
            return db.get(id);
        }

        @CacheUpdate(name = "user:", key = "#id", value = "#result")
        public String updateUser(String id, String value) {
            db.put(id, value);
            return value;
        }

        @Transactional
        @CacheUpdate(name = "tx-user:", key = "#id", value = "#result")
        public String updateTxUserBlocking(String id, String value) {
            txActiveInUpdateMethod = TransactionSynchronizationManager.isActualTransactionActive();
            CountDownLatch entered = txUpdateEntered;
            CountDownLatch mayContinue = txUpdateMayContinue;
            if (entered != null && mayContinue != null) {
                entered.countDown();
                await(mayContinue);
            }
            db.put(id, value);
            return value;
        }

        @CacheInvalidate(name = "user:", key = "#id")
        public void invalidateUser(String id, String newValue) {
            db.put(id, newValue);
        }

        @CacheUpdate(name = "multi-user:", key = "#ids", value = "#values", multi = true)
        public List<String> updateUsers(List<String> ids, List<String> values) {
            for (int i = 0; i < ids.size(); i++) {
                db.put(ids.get(i), values.get(i));
            }
            return values;
        }

        @CacheUpdate(name = "multi-user:", key = "#id", value = "#values", multi = true)
        public List<String> updateUsersWithScalarKey(String id, List<String> values) {
            db.put(id, values.get(0));
            return values;
        }

        @CacheInvalidate(name = "multi-user:", key = "#ids", multi = true)
        public void invalidateUsers(List<String> ids, List<String> values) {
            for (int i = 0; i < ids.size(); i++) {
                db.put(ids.get(i), values.get(i));
            }
        }

        void prepareBlockedTxUpdate() {
            txActiveInUpdateMethod = false;
            txUpdateEntered = new CountDownLatch(1);
            txUpdateMayContinue = new CountDownLatch(1);
        }

        boolean awaitTxUpdateEntered() throws InterruptedException {
            return txUpdateEntered.await(3, TimeUnit.SECONDS);
        }

        void releaseTxUpdate() {
            txUpdateMayContinue.countDown();
        }

        boolean wasTxActiveInUpdateMethod() {
            return txActiveInUpdateMethod;
        }

        void prepareBlockedCachedRead() {
            cachedReadCaptured = new CountDownLatch(1);
            cachedReadMayReturn = new CountDownLatch(1);
        }

        boolean awaitCachedReadCaptured() throws InterruptedException {
            return cachedReadCaptured.await(3, TimeUnit.SECONDS);
        }

        void releaseCachedRead() {
            cachedReadMayReturn.countDown();
        }

        private void await(CountDownLatch latch) {
            try {
                if (!latch.await(3, TimeUnit.SECONDS)) {
                    throw new AssertionError("timeout waiting for latch");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    static class InvalidResultKeyService {

        @CacheUpdate(name = "result-key:", key = "#result", value = "#result")
        public String updateResultKey(String value) {
            return value;
        }
    }

    @Configuration
    @EnableAutoConfiguration
    @EnableMethodCache(basePackages = "com.qingteng.cacheenhance.jetcache.consistency.integration", order = 0)
    static class JdkProxyApplication {

        @Bean
        JdkProxyUserApi jdkProxyUserApi() {
            return new JdkProxyUserService();
        }
    }

    interface JdkProxyUserApi {

        void reset(String id, String value);

        void prepareBlockedUpdate();

        boolean awaitUpdateEntered() throws InterruptedException;

        void releaseUpdate();

        String getUser(String id);

        String updateBlocking(String id, String value);
    }

    static class JdkProxyUserService implements JdkProxyUserApi {

        private final Map<String, String> db = new ConcurrentHashMap<>();
        private volatile CountDownLatch updateEntered;
        private volatile CountDownLatch updateMayContinue;

        @Override
        public void reset(String id, String value) {
            db.put(id, value);
        }

        @Override
        public void prepareBlockedUpdate() {
            updateEntered = new CountDownLatch(1);
            updateMayContinue = new CountDownLatch(1);
        }

        @Override
        public boolean awaitUpdateEntered() throws InterruptedException {
            return updateEntered.await(3, TimeUnit.SECONDS);
        }

        @Override
        public void releaseUpdate() {
            updateMayContinue.countDown();
        }

        @Override
        @Cached(name = "jdk-user:", key = "#id", expire = 60)
        public String getUser(String id) {
            return db.get(id);
        }

        @Override
        @CacheUpdate(name = "jdk-user:", key = "#id", value = "#result")
        public String updateBlocking(String id, String value) {
            CountDownLatch entered = updateEntered;
            CountDownLatch mayContinue = updateMayContinue;
            if (entered != null && mayContinue != null) {
                entered.countDown();
                await(mayContinue);
            }
            db.put(id, value);
            return value;
        }

        private void await(CountDownLatch latch) {
            try {
                if (!latch.await(3, TimeUnit.SECONDS)) {
                    throw new AssertionError("timeout waiting for latch");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    // Exercises Spring synchronization callbacks only. TransactionReviewTest verifies real JDBC commits.
    static class RecordingTransactionManager extends AbstractPlatformTransactionManager {

        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
        }
    }

    private interface ThrowingSupplier<T> {
        T get() throws Exception;
    }

    private static void assertEventuallyEquals(String expected, ThrowingSupplier<String> supplier) throws Exception {
        AssertionError last = null;
        long deadline = System.currentTimeMillis() + 5_000;
        while (System.currentTimeMillis() < deadline) {
            try {
                assertEquals(expected, supplier.get());
                return;
            } catch (AssertionError e) {
                last = e;
                Thread.sleep(200);
            }
        }
        if (last != null) {
            throw last;
        }
        assertEquals(expected, supplier.get());
    }

    private static String key(String suffix) {
        return RUN_ID + ":" + suffix;
    }

    private static String[] integrationProperties() {
        return new String[]{
                "jetcache.remote.default.type=redis.consistency",
                "jetcache.remote.default.uri=" + System.getenv().getOrDefault("JETCACHE_REDIS_URI", "redis://127.0.0.1:6379/0"),
                "jetcache.remote.default.keyPrefix=" + System.getenv().getOrDefault("JETCACHE_REDIS_KEY_PREFIX", "it:consistency:20260509:"),
                "jetcache.remote.default.expireAfterWriteInMillis=60000",
                "jetcache.remote.default.valueEncoder=JAVA",
                "jetcache.remote.default.valueDecoder=JAVA",
                "jetcache.remote.default.keyConvertor=FASTJSON2",
                "jetcache.remote.default.versionTtlExtraInMillis=30000",
                "jetcache.remote.default.poolConfig.maxTotal=4"
        };
    }

    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> causeType) {
        Throwable current = throwable;
        while (current != null) {
            if (causeType.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private ConsistentRedisCache<String, String> txUserCache() {
        Cache<String, String> cache = cacheManager.getCache("default", "tx-user:");
        return unwrapConsistentCache(cache);
    }

    private ConsistentRedisCache<String, String> multiUserCache() {
        Cache<String, String> cache = cacheManager.getCache("default", "multi-user:");
        return unwrapConsistentCache(cache);
    }

    @SuppressWarnings("unchecked")
    private static ConsistentRedisCache<String, String> unwrapConsistentCache(Cache<String, String> cache) {
        while (cache instanceof ProxyCache) {
            cache = ((ProxyCache<String, String>) cache).getTargetCache();
        }
        assertNotNull(cache);
        assertTrue(cache instanceof ConsistentRedisCache);
        return (ConsistentRedisCache<String, String>) cache;
    }

    private static void assertRedisZcardAtLeast(byte[] key, long min) {
        long zcard = redisZcard(key);
        assertTrue(zcard >= min, "expected Redis marker zcard >= " + min + ", actual=" + zcard);
    }

    private static void assertRedisZcardEquals(byte[] key, long expected) {
        assertEquals(expected, redisZcard(key));
    }

    private static long redisZcard(byte[] key) {
        RedisClient client = RedisClient.create(RedisURI.create(System.getenv().getOrDefault("JETCACHE_REDIS_URI",
                "redis://127.0.0.1:6379/0")));
        try (StatefulRedisConnection<byte[], byte[]> connection = client.connect(ByteArrayCodec.INSTANCE)) {
            RedisCommands<byte[], byte[]> commands = connection.sync();
            return commands.zcard(key);
        } finally {
            client.shutdown();
        }
    }

    private static byte[] redisGet(byte[] key) {
        RedisClient client = RedisClient.create(RedisURI.create(System.getenv().getOrDefault("JETCACHE_REDIS_URI",
                "redis://127.0.0.1:6379/0")));
        try (StatefulRedisConnection<byte[], byte[]> connection = client.connect(ByteArrayCodec.INSTANCE)) {
            RedisCommands<byte[], byte[]> commands = connection.sync();
            return commands.get(key);
        } finally {
            client.shutdown();
        }
    }
}
