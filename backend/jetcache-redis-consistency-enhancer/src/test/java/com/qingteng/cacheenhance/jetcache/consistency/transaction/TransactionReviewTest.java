package com.qingteng.cacheenhance.jetcache.consistency.transaction;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.config.EnableMethodCache;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import io.lettuce.core.api.sync.RedisCommands;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = TransactionReviewTest.Config.class, properties = {
        "jetcache.remote.default.type=redis.consistency",
        "jetcache.remote.default.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
        "jetcache.remote.default.keyPrefix=review:",
        "jetcache.remote.default.expireAfterWriteInMillis=60000",
        "jetcache.remote.default.valueEncoder=JAVA",
        "jetcache.remote.default.valueDecoder=JAVA",
        "jetcache.remote.default.keyConvertor=FASTJSON2",
        "jetcache.remote.default.poolConfig.maxTotal=4",
        "jetcache.remote.plain.type=redis.lettuce",
        "jetcache.remote.plain.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
        "jetcache.remote.plain.keyPrefix=control:",
        "jetcache.remote.plain.expireAfterWriteInMillis=60000",
        "jetcache.remote.plain.valueEncoder=JAVA",
        "jetcache.remote.plain.valueDecoder=JAVA",
        "jetcache.remote.plain.keyConvertor=FASTJSON2",
        "jetcache.remote.plain.poolConfig.maxTotal=4"
})
class TransactionReviewTest {
    private static final String USER_CACHE = "review-user:";

    @Configuration
    @EnableAutoConfiguration
    @EnableMethodCache(basePackages = "com.qingteng.cacheenhance.jetcache.consistency.transaction", order = 0)
    @EnableTransactionManagement(order = 100)
    static class Config {
        @Bean
        JdbcDataSource ds() {
            JdbcDataSource ds = new JdbcDataSource();
            ds.setURL("jdbc:h2:mem:review;DB_CLOSE_DELAY=-1");
            return ds;
        }

        @Bean
        JdbcTemplate db(JdbcDataSource ds) {
            return new JdbcTemplate(ds);
        }

        @Bean
        DataSourceTransactionManager transactionManager(JdbcDataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        Query query() {
            return new Query();
        }

        @Bean
        Writer writer() {
            return new Writer();
        }
    }

    @Autowired
    private JdbcTemplate db;
    @Autowired
    private Query query;
    @Autowired
    private Writer writer;
    @Autowired
    private CacheManager cacheManager;
    @Autowired
    private AutoConfigureBeans jetCache;
    @Autowired
    private DataSourceTransactionManager tx;
    @Autowired
    private ApplicationEventPublisher events;

    public static class UserKey {
        public String id;

        UserKey(String id) {
            this.id = id;
        }
    }

    static class EvictUser {
        final String id;
        CacheResultCode outcome;
        CacheResultCode rollbackOutcome;

        EvictUser(String id) {
            this.id = id;
        }
    }

    public static class Query {
        @Autowired
        private JdbcTemplate db;

        @Cached(name = USER_CACHE, key = "#id", expire = 60)
        public String read(String id) {
            return select(db, id);
        }

        @Cached(name = "review-dto:", key = "#id", expire = 60)
        public Object readDto(String id) {
            return select(db, id);
        }

        @Cached(area = "plain", name = "review-nested:", key = "#id", expire = 60)
        public String readPlain(String id, Runnable afterSelect) {
            return readWithHook(id, afterSelect);
        }

        @Cached(name = "review-nested:", key = "#id", expire = 60)
        public String readWithHook(String id, Runnable afterSelect) {
            String snapshot = select(db, id);
            afterSelect.run();
            return snapshot;
        }
    }

    // Deliberately not Serializable, so the JAVA encoder fails after the database commits.
    public static class PlainDto {
        public final String text;

        PlainDto(String text) {
            this.text = text;
        }
    }

    public static class Writer {
        @Autowired
        private JdbcTemplate db;
        @Autowired
        private Query query;
        @Autowired
        private CacheManager cacheManager;

        @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
        public void evictCommittedUser(EvictUser request) {
            request.outcome = cacheManager.getCache(USER_CACHE).REMOVE(request.id).getResultCode();
        }

        @TransactionalEventListener(phase = TransactionPhase.AFTER_ROLLBACK)
        public void tryEvictRolledBackUser(EvictUser request) {
            request.rollbackOutcome = cacheManager.getCache(USER_CACHE).REMOVE(request.id).getResultCode();
        }

        private void change(String id) {
            assertTrue(TransactionSynchronizationManager.isActualTransactionActive());
            assertEquals(1, db.update("update items set label='B' where id=?", id));
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional
        public String nestedThenRollback(String id) {
            change(id);
            assertEquals("B", query.read(id));
            throw new IllegalStateException("force rollback");
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional
        public String changeAndReturn(String id) {
            change(id);
            return select(db, id);
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional
        public String changeWithCommitHook(String id, Runnable hook) {
            change(id);
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void beforeCommit(boolean readOnly) {
                    hook.run();
                }
            });
            return select(db, id);
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional
        public String returnAfterRollbackOnly(String id) {
            assertEquals(1, db.update("update items set label='B' where id=?", id));
            TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
            return select(db, id);
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional(propagation = Propagation.REQUIRES_NEW)
        public String rollbackIndependentUpdate(String id) {
            return returnAfterRollbackOnly(id);
        }

        @CacheInvalidate(name = USER_CACHE, key = "#id")
        @Transactional
        public void invalidateAndReturnAfterRollbackOnly(String id) {
            change(id);
            TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional
        public String checkedUpdateFailure(String id, IOException failure) throws IOException {
            change(id);
            throw failure;
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional(rollbackFor = IOException.class)
        public String checkedUpdateRollback(String id, IOException failure) throws IOException {
            return checkedUpdateFailure(id, failure);
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional
        public String updateWithFailingCallback(String id, RuntimeException failure) {
            failAfterCommit(id, failure);
            return select(db, id);
        }

        @CacheUpdate(name = USER_CACHE, key = "#key.id", value = "#result")
        @Transactional
        public String updateMutable(UserKey key, String newId) {
            String original = key.id;
            change(original);
            key.id = newId;
            return select(db, original);
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result.missing")
        @Transactional
        public String updateWithInvalidValueExpression(String id) {
            change(id);
            return select(db, id);
        }

        @CacheUpdate(name = USER_CACHE, key = "#ids", value = "#result", multi = true)
        @Transactional
        public String[] updateWithIncompleteResult(String[] ids) {
            for (String id : ids) {
                change(id);
            }
            return new String[]{"B"};
        }

        @CacheUpdate(name = USER_CACHE, key = "#ids", value = "#result", multi = true)
        @Transactional
        public String[] updatePair(String[] ids, boolean reorder) {
            change(ids[0]);
            assertEquals(1, db.update("update items set label='C' where id=?", ids[1]));
            if (reorder) {
                String first = ids[0];
                ids[0] = ids[1];
                ids[1] = first;
            }
            return new String[]{"B", "C"};
        }

        @CacheInvalidate(name = USER_CACHE, key = "#id")
        @Transactional
        public void changeAndInvalidate(String id) {
            change(id);
        }

        @CacheInvalidate(name = USER_CACHE, key = "#id")
        @Transactional
        public void invalidateThenThrow(String id, IOException failure) throws IOException {
            change(id);
            throw failure;
        }

        @CacheInvalidate(name = USER_CACHE, key = "#id")
        @Transactional(rollbackFor = IOException.class)
        public void invalidateWithCheckedRollback(String id, IOException failure) throws IOException {
            change(id);
            throw failure;
        }

        @CacheInvalidate(name = USER_CACHE, key = "#id")
        @Transactional
        public void invalidateAndRollback(String id) {
            change(id);
            throw new IllegalStateException("rollback");
        }

        @CacheInvalidate(name = USER_CACHE, key = "#id")
        @Transactional
        public void failAfterCommit(String id, RuntimeException failure) {
            change(id);
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    throw failure;
                }
            });
        }

        @CacheInvalidate(name = "review-nested:", key = "#id")
        @Transactional(propagation = Propagation.REQUIRES_NEW)
        public void independentCommitThenThrow(String id) throws IOException {
            change(id);
            throw new IOException("committed");
        }

        @CacheUpdate(name = USER_CACHE, key = "#id", value = "#result")
        @Transactional(propagation = Propagation.REQUIRES_NEW)
        public String updateInNewTransaction(String id) {
            change(id);
            return select(db, id);
        }

        @CacheInvalidate(name = USER_CACHE, key = "#id")
        @Transactional(propagation = Propagation.REQUIRES_NEW)
        public void invalidateInNewTransaction(String id) {
            change(id);
        }

        @CacheUpdate(area = "plain", name = "review-nested:", key = "#id", value = "#result")
        @Transactional
        public String updatePlain(String id) {
            return updateNested(id);
        }

        @CacheUpdate(name = "review-nested:", key = "#id", value = "#result")
        @Transactional
        public String updateNested(String id) {
            change(id);
            return select(db, id);
        }

        @CacheUpdate(name = "review-dto:", key = "#id", value = "#result")
        @Transactional
        public Object changeAndEncode(String id) {
            change(id);
            return new PlainDto(select(db, id));
        }
    }

    private static String select(JdbcTemplate db, String id) {
        return db.queryForObject("select label from items where id=?", String.class, id);
    }

    private String seed() {
        String id = UUID.randomUUID().toString();
        db.execute("create table if not exists items(id varchar(64) primary key,label varchar(32))");
        assertEquals(1, db.update("insert into items values(?, 'A')", id));
        return id;
    }

    private String primeUser() {
        String id = seed();
        assertEquals("A", query.read(id));
        assertEquals("A", sharedUser(id));
        return id;
    }

    private static <T> T outsideTransaction(Supplier<T> read) {
        try {
            return CompletableFuture.supplyAsync(read).get(10, TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new AssertionError("Could not inspect state outside the transaction", ex);
        }
    }

    // Observe the shared cache from outside the transaction, without invoking a loader.
    private String sharedUser(String id) {
        CacheGetResult<?> result = outsideTransaction(() -> cacheManager.getCache(USER_CACHE).GET(id));
        if (result.getResultCode() == CacheResultCode.NOT_EXISTS) {
            return null;
        }
        assertEquals(CacheResultCode.SUCCESS, result.getResultCode(), "Redis GET failed");
        return (String) result.getValue();
    }

    @SuppressWarnings("unchecked")
    private ConsistentRedisCache<String, String> userCache() {
        Cache<?, ?> cache = cacheManager.getCache(USER_CACHE);
        while (cache instanceof ProxyCache) {
            cache = ((ProxyCache<?, ?>) cache).getTargetCache();
        }
        return (ConsistentRedisCache<String, String>) cache;
    }

    @SuppressWarnings("unchecked")
    private RedisCommands<byte[], byte[]> redis() {
        return (RedisCommands<byte[], byte[]>) jetCache.getCustomContainer().get("remote.default.commands");
    }

    private long owners(String id) {
        return redis().zcard(userCache().writeMarkerKey(id));
    }

    private long version(String id) {
        return Long.parseLong(new String(redis().get(userCache().versionKey(id)), StandardCharsets.US_ASCII));
    }

    private void assertCommittedAndReloadable(String id) {
        assertEquals("B", select(db, id));
        assertNull(sharedUser(id), "Outer commit must invalidate before the next read");
        assertEquals("B", query.read(id));
        assertEquals("B", sharedUser(id), "A fresh read must repopulate the cache");
    }

    @Test
    void committedUpdateIsVisible() {
        String id = seed();
        assertEquals("A", query.read(id));
        assertEquals("B", writer.changeAndReturn(id));
        assertEquals("B", select(db, id));
        assertEquals("B", sharedUser(id), "A clean commit should publish its value");
        assertEquals("B", query.read(id));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void publicationWaitsForPhysicalCommit(boolean failBeforeCommit) {
        String id = primeUser();
        long initialVersion = version(id);
        AtomicBoolean observed = new AtomicBoolean();
        RuntimeException failure = new IllegalStateException("beforeCommit failed");
        Runnable check = () -> {
            assertTrue(observed.compareAndSet(false, true));
            assertEquals("B", select(db, id));
            assertEquals("A", outsideTransaction(() -> select(db, id)), "A second H2 connection saw a dirty row");
            assertEquals("A", sharedUser(id), "Cache changed before commit");
            assertEquals(initialVersion + 1, version(id));
            assertEquals(1L, owners(id));
            if (failBeforeCommit) {
                throw failure;
            }
        };
        if (failBeforeCommit) {
            assertSame(failure, assertThrows(IllegalStateException.class, () -> writer.changeWithCommitHook(id, check)));
        } else {
            assertEquals("B", writer.changeWithCommitHook(id, check));
        }
        assertTrue(observed.get(), "Spring never called beforeCommit");
        assertEquals(failBeforeCommit ? "A" : "B", select(db, id));
        assertEquals(failBeforeCommit ? "A" : "B", sharedUser(id));
        assertEquals(0L, owners(id));
    }

    @Test
    void normalReturnAfterRollbackOnlyDoesNotPublish() {
        String id = primeUser();
        assertEquals("B", writer.returnAfterRollbackOnly(id));
        assertEquals("A", select(db, id));
        assertEquals("A", sharedUser(id));
        assertEquals("B", writer.changeAndReturn(id));
        assertEquals("B", sharedUser(id), "Rollback leaked an owner or transaction state");
    }

    @Test
    void independentRollbackDoesNotInvalidateBeforeOrAfterOuterCommit() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertEquals("B", writer.rollbackIndependentUpdate(id));
            assertEquals("A", sharedUser(id));
        });
        assertEquals("A", select(db, id));
        assertEquals("A", sharedUser(id));
    }

    @Test
    void transactionWithoutSynchronizationCannotProveCommit() {
        String id = primeUser();
        int previous = tx.getTransactionSynchronization();
        try {
            tx.setTransactionSynchronization(AbstractPlatformTransactionManager.SYNCHRONIZATION_NEVER);
            assertEquals("B", writer.returnAfterRollbackOnly(id));
        } finally {
            tx.setTransactionSynchronization(previous);
        }
        assertEquals("A", select(db, id));
        String cached = sharedUser(id);
        assertTrue(cached == null || "A".equals(cached), "Unknown outcome published a rolled-back value");
    }

    @Test
    void normalInvalidationAfterRollbackOnlyIsDiscarded() {
        String id = primeUser();
        writer.invalidateAndReturnAfterRollbackOnly(id);
        assertEquals("A", select(db, id));
        assertEquals("A", sharedUser(id));
    }

    @Test
    void checkedUpdateFailureInvalidatesCommittedValue() {
        String id = primeUser();
        IOException failure = new IOException("checked failure");
        assertSame(failure, assertThrows(IOException.class, () -> writer.checkedUpdateFailure(id, failure)));
        assertCommittedAndReloadable(id);
    }

    @Test
    void checkedUpdateFailureWithRollbackForPreservesOriginal() {
        String id = primeUser();
        IOException failure = new IOException("checked failure");
        assertSame(failure, assertThrows(IOException.class, () -> writer.checkedUpdateRollback(id, failure)));
        assertEquals("A", select(db, id));
        assertEquals("A", sharedUser(id));
    }

    @Test
    void checkedUpdateFailureWaitsForActualOuterCommit() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertThrows(IOException.class, () -> writer.checkedUpdateFailure(id, new IOException()));
            assertEquals("A", sharedUser(id));
        });
        assertCommittedAndReloadable(id);
    }

    @Test
    void failedAfterCommitCallbackInvalidatesOriginalUpdateKey() {
        String id = primeUser();
        IllegalStateException failure = new IllegalStateException("afterCommit failed");
        assertSame(failure, assertThrows(IllegalStateException.class, () -> writer.updateWithFailingCallback(id, failure)));
        assertCommittedAndReloadable(id);
    }

    @Test
    void mutableKeyInvalidatesOnlyTheOriginalPhysicalKey() {
        String id = primeUser();
        String other = primeUser();
        assertEquals("B", writer.updateMutable(new UserKey(id), other));
        assertEquals("A", sharedUser(other), "Final key points to an unrelated row");
        assertCommittedAndReloadable(id);
    }

    @Test
    void failedValueExpressionInvalidatesOriginalKey() {
        String id = primeUser();
        assertEquals("B", writer.updateWithInvalidValueExpression(id));
        assertCommittedAndReloadable(id);
    }

    @Test
    void incompleteBatchInvalidatesEveryOriginalKey() {
        String first = primeUser();
        String second = primeUser();
        assertEquals(1, writer.updateWithIncompleteResult(new String[]{first, second}).length);
        assertCommittedAndReloadable(first);
        assertCommittedAndReloadable(second);
    }

    @Test
    void reorderedBatchMustNotSwapValuesBetweenRows() {
        String first = primeUser();
        String second = primeUser();
        writer.updatePair(new String[]{first, second}, true);
        assertEquals("B", select(db, first));
        assertEquals("C", select(db, second));
        assertNull(sharedUser(first));
        assertNull(sharedUser(second));
        assertEquals("B", query.read(first));
        assertEquals("C", query.read(second));
    }

    @Test
    void stableBatchStillPublishesBothValues() {
        String first = primeUser();
        String second = primeUser();
        writer.updatePair(new String[]{first, second}, false);
        assertEquals("B", sharedUser(first));
        assertEquals("C", sharedUser(second));
    }

    @Test
    void afterCommitListenerCanEvictWithoutActiveSynchronization() {
        String id = primeUser();
        EvictUser request = new EvictUser(id);
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertEquals(1, db.update("update items set label='B' where id=?", id));
            events.publishEvent(request);
            assertNull(request.outcome);
            assertEquals("A", sharedUser(id));
        });
        assertEquals(CacheResultCode.SUCCESS, request.outcome);
        assertCommittedAndReloadable(id);
    }

    @Test
    void afterRollbackListenerCannotEvictAsIfCommitted() {
        String id = primeUser();
        EvictUser request = new EvictUser(id);
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertEquals(1, db.update("update items set label='B' where id=?", id));
            events.publishEvent(request);
            status.setRollbackOnly();
        });
        assertNull(request.outcome);
        assertEquals(CacheResultCode.FAIL, request.rollbackOutcome, "Only a confirmed commit permits eviction");
        assertEquals("A", select(db, id));
        assertEquals("A", sharedUser(id));
    }

    @Test
    void inactiveSynchronizationAloneIsNotEvidenceOfCommit() {
        String id = primeUser();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertEquals(CacheResultCode.FAIL, cacheManager.getCache(USER_CACHE).REMOVE(id).getResultCode());
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
        assertEquals("A", sharedUser(id));
    }

    @Test
    void concurrentLoadWithoutNestedHitIsSafe() {
        slowReader(false, false);
    }

    @Test
    void concurrentLoadWithNestedHitMustBeSafe() {
        slowReader(true, false);
    }

    @Test
    void concurrentLoadWithSameCacheGetMustBeSafe() {
        slowReader(false, true);
    }

    @Test
    void compareStaleFill() {
        // Same DB, Redis, annotations and interleaving. Only the cache area changes.
        assertEquals("A", replaySlowReader(true, false, false));
        assertEquals("B", replaySlowReader(false, false, false));
    }

    private void slowReader(boolean nested, boolean recheck) {
        assertEquals("B", replaySlowReader(false, nested, recheck));
    }

    private String replaySlowReader(boolean plain, boolean nested, boolean recheck) {
        String area = plain ? "plain" : "default";
        String id = seed();
        if (nested) {
            assertEquals("A", query.read(id)); // Prime a different cache with the same logical id.
        }
        Runnable commitWhileReaderIsPaused = () -> {
            if (nested) {
                assertEquals("A", query.read(id));
            }
            try {
                String newValue = CompletableFuture.supplyAsync(() -> {
                    String stored = plain ? writer.updatePlain(id) : writer.updateNested(id);
                    // Keep verification on the writer thread, away from the reader's ThreadLocal.
                    assertEquals("B", cacheManager.getCache(area, "review-nested:").get(id));
                    return stored;
                }).get(10, TimeUnit.SECONDS);
                assertEquals("B", newValue);
                assertEquals("B", select(db, id));
                if (recheck) {
                    assertEquals("B", cacheManager.getCache(area, "review-nested:").get(id));
                }
            } catch (Exception ex) {
                throw new AssertionError(ex);
            }
        };
        String first = plain ? query.readPlain(id, commitWhileReaderIsPaused)
                : query.readWithHook(id, commitWhileReaderIsPaused);
        assertEquals("A", first);
        assertEquals("B", select(db, id));
        Object redis = cacheManager.getCache(area, "review-nested:").get(id);
        String next = plain ? query.readPlain(id, () -> {}) : query.readWithHook(id, () -> {});
        assertEquals(redis, next);
        System.out.printf("%s | slow read=%s | DB=B | Redis=%s | next read=%s%n",
                plain ? "redis.lettuce" : "redis.consistency", first, redis, next);
        return next;
    }

    @Test
    void nestedReadMustNotPublishRollback() {
        String id = seed();
        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> writer.nestedThenRollback(id));
        assertEquals("force rollback", ex.getMessage());
        assertEquals("A", select(db, id));
        assertEquals("A", query.read(id), "After inner read and rollback, H2=A but next cached call differs");
    }

    @Test
    void requiredJoiningOuterTxMustNotPublishRollback() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertEquals("B", writer.changeAndReturn(id));
            assertEquals("A", sharedUser(id), "Changed the cache before outer rollback");
            assertEquals(1L, owners(id));
            status.setRollbackOnly();
        });
        assertEquals("A", select(db, id));
        assertEquals("A", sharedUser(id), "Ordinary rollback must preserve the original cache entry");
        assertEquals(0L, owners(id), "Rolled-back owner is still active");
    }

    @Test
    void requiredJoiningOuterTxInvalidatesOnlyOnCommit() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertEquals("B", writer.changeAndReturn(id));
            assertEquals("A", sharedUser(id), "Changed the cache before outer commit");
            assertEquals(1L, owners(id));
        });
        assertEquals(0L, owners(id));
        assertCommittedAndReloadable(id);
    }

    @Test
    void checkedExceptionAfterSuccessfulWriteEvictsAndPropagates() {
        String id = primeUser();
        IOException failure = new IOException("business failure");
        assertSame(failure, assertThrows(IOException.class, () -> writer.invalidateThenThrow(id, failure)));
        assertCommittedAndReloadable(id);
    }

    @Test
    void afterCommitFailureEvictsAndPropagates() {
        String id = primeUser();
        IllegalStateException failure = new IllegalStateException("after commit");
        assertSame(failure, assertThrows(IllegalStateException.class, () -> writer.failAfterCommit(id, failure)));
        assertCommittedAndReloadable(id);
    }

    @Test
    void checkedFailureWithRollbackForEvictsAndReloadsOriginalValue() {
        String id = primeUser();
        IOException failure = new IOException("checked rollback");
        assertSame(failure, assertThrows(IOException.class, () -> writer.invalidateWithCheckedRollback(id, failure)));
        assertEquals("A", select(db, id));
        assertNull(sharedUser(id));
        assertEquals("A", query.read(id));
        assertEquals("A", sharedUser(id));
    }

    @Test
    void failedWriteEvictsEvenWhenItsLocalTransactionRollsBack() {
        String id = primeUser();
        assertThrows(IllegalStateException.class, () -> writer.invalidateAndRollback(id));
        assertEquals("A", select(db, id));
        assertNull(sharedUser(id));
        assertEquals("A", query.read(id));
    }

    @Test
    void failedWriteWaitsForOuterCommitBeforeEviction() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            IOException failure = new IOException("caught by caller");
            assertSame(failure, assertThrows(IOException.class, () -> writer.invalidateThenThrow(id, failure)));
            assertEquals("A", sharedUser(id));
        });
        assertCommittedAndReloadable(id);
    }

    @Test
    void exceptionalInvalidationStillRunsAfterOuterRollback() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertThrows(IOException.class, () -> writer.invalidateThenThrow(id, new IOException()));
            assertEquals("A", sharedUser(id));
            status.setRollbackOnly();
        });
        assertEquals("A", select(db, id));
        assertNull(sharedUser(id));
        assertEquals("A", query.read(id));
    }

    @Test
    void exceptionalInvalidationFencesAnAlreadyRunningLoaderEvenOnAnEmptyKey() {
        String id = seed();
        assertEquals("A", query.readWithHook(id, () ->
                CompletableFuture.runAsync(() -> assertThrows(IOException.class,
                        () -> writer.independentCommitThenThrow(id))).join()));
        assertEquals("B", select(db, id));
        assertNull(cacheManager.getCache("review-nested:").get(id), "Stale load repopulated Redis");
        assertEquals("B", query.readWithHook(id, () -> {}));
    }

    @Test
    void independentCommitWithExceptionEvictsBeforeOuterRollback() {
        String id = seed();
        assertEquals("A", query.readWithHook(id, () -> {}));
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertThrows(IOException.class, () -> writer.independentCommitThenThrow(id));
            assertNull(cacheManager.getCache("review-nested:").get(id));
            status.setRollbackOnly();
        });
        assertEquals("B", select(db, id));
        assertEquals("B", query.readWithHook(id, () -> {}));
    }

    @Test
    void invalidateJoiningOuterTxWaitsForCommit() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            writer.changeAndInvalidate(id);
            assertEquals("B", select(db, id));
            assertEquals("A", sharedUser(id), "Invalidated before the outer transaction committed");
        });
        assertCommittedAndReloadable(id);
    }

    @Test
    void invalidateJoiningOuterTxPreservesCacheOnRollback() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            writer.changeAndInvalidate(id);
            assertEquals("B", select(db, id));
            assertEquals("A", sharedUser(id), "Invalidated before the outer transaction completed");
            status.setRollbackOnly();
        });
        assertEquals("A", select(db, id));
        assertEquals("A", sharedUser(id), "Rollback must discard the pending invalidation");
    }

    @Test
    void requiresNewUpdateIsVisibleBeforeOuterRollbackAndSurvivesIt() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertEquals("B", writer.updateInNewTransaction(id));
            String cached = sharedUser(id);
            assertTrue(cached == null || "B".equals(cached),
                    "Independent commit left the old value visible to other readers");
            status.setRollbackOnly();
        });
        assertEquals("B", select(db, id));
        String cached = sharedUser(id);
        assertTrue(cached == null || "B".equals(cached), "Outer rollback restored stale data");
        assertEquals(0L, owners(id));
        assertEquals("B", query.read(id));
        assertEquals("B", sharedUser(id), "An independent commit must remain cacheable after outer rollback");
    }

    @Test
    void requiresNewInvalidationIsVisibleBeforeOuterRollbackAndSurvivesIt() {
        String id = primeUser();
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            writer.invalidateInNewTransaction(id);
            assertNull(sharedUser(id), "Independent commit must invalidate immediately");
            status.setRollbackOnly();
        });
        assertEquals("B", select(db, id));
        assertNull(sharedUser(id), "Outer rollback must not undo the independent invalidation");
        assertEquals("B", query.read(id));
    }

    @Test
    void bareTransactionReadMustNotPublishUncommittedValue() {
        String id = primeUser();
        assertTrue(cacheManager.getCache(USER_CACHE).REMOVE(id).isSuccess());
        assertNull(sharedUser(id));
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            // No @CacheUpdate marker exists to suppress this load.
            assertEquals(1, db.update("update items set label='B' where id=?", id));
            assertEquals("B", query.read(id));
            assertNull(sharedUser(id), "An uncommitted loader result escaped to Redis");
            status.setRollbackOnly();
        });
        assertEquals("A", select(db, id));
        assertNull(sharedUser(id));
        assertEquals("A", query.read(id));
        assertEquals("A", sharedUser(id));
    }

    @Test
    void failedEncodingMustNotLeaveStaleValue() {
        String id = seed();
        assertEquals("A", query.readDto(id));
        assertEquals("B", ((PlainDto) writer.changeAndEncode(id)).text);
        assertEquals("B", select(db, id));
        assertEquals("B", query.readDto(id), "Write returned successfully and H2=B but next cached call differs");
    }
}
