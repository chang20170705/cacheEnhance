package com.qingteng.cacheenhance.jetcache.consistency.transaction;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;
import com.qingteng.cacheenhance.jetcache.redis.RedisScriptOutput;
import com.qingteng.cacheenhance.jetcache.redis.lettuce.LettuceJetCacheEnhancerRedisService;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Only the transport failure is simulated. All delivered scripts run on Redis. */
@Execution(ExecutionMode.SAME_THREAD)
@SpringBootTest(classes = TransactionReviewTest.Config.class, properties = {
        "jetcache.remote.default.type=redis.consistency",
        "jetcache.remote.default.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
        "jetcache.remote.default.keyPrefix=script-failure:",
        "jetcache.remote.default.expireAfterWriteInMillis=60000",
        "jetcache.remote.default.valueEncoder=JAVA",
        "jetcache.remote.default.valueDecoder=JAVA",
        "jetcache.remote.default.keyConvertor=FASTJSON2"
})
class RedisScriptFailureTransactionTest {
    @Autowired private TransactionReviewTest.Query query;
    @Autowired private TransactionReviewTest.Writer writer;
    @Autowired private JdbcTemplate db;
    @Autowired private DataSourceTransactionManager tx;
    @Autowired private CacheManager manager;
    @Autowired private AutoConfigureBeans beans;

    private final String id = UUID.randomUUID().toString();
    private ConsistentRedisCache<String, String> cache;
    private ConsistencyRedisExecutor original;
    private RedisCommands<byte[], byte[]> redis;
    private long initialVersion;

    enum Failure { BEFORE_SEND, LOST_REPLY }

    // Distinguish the operations on the tested paths by their EVAL wire signatures.
    enum Script {
        SNAPSHOT(RedisScriptOutput.MULTI, 2, 4), BEGIN(RedisScriptOutput.MULTI, 2, 5),
        FILL(RedisScriptOutput.INTEGER, 2, 4), UPDATE(RedisScriptOutput.INTEGER, 3, 8),
        INVALIDATE(RedisScriptOutput.INTEGER, 3, 4), INVALIDATE_OWNER(RedisScriptOutput.INTEGER, 3, 5),
        END(RedisScriptOutput.INTEGER, 1, 4);

        final RedisScriptOutput output;
        final int keys;
        final int args;

        Script(RedisScriptOutput output, int keys, int args) {
            this.output = output;
            this.keys = keys;
            this.args = args;
        }
    }

    private static final class Fault extends LettuceJetCacheEnhancerRedisService {
        final Script target;
        final Failure failure;
        final RedisCommandTimeoutException timeout = new RedisCommandTimeoutException("injected EVAL timeout");
        boolean persistent;
        boolean offline;
        int attempts;

        Fault(Object commands, Script target, Failure failure) {
            super(commands);
            this.target = target;
            this.failure = failure;
        }

        @Override
        public byte[] get(byte[] key) {
            if (offline) {
                throw timeout;
            }
            return super.get(key);
        }

        @Override
        public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
            if (output == target.output && keys.length == target.keys && args.length == target.args) {
                attempts++;
                if (persistent || offline || attempts == 1) {
                    if (failure == Failure.LOST_REPLY) {
                        super.eval(script, output, keys, args);
                    }
                    throw timeout;
                }
            }
            if (offline) {
                throw timeout;
            }
            return super.eval(script, output, keys, args);
        }
    }

    @BeforeEach
    @SuppressWarnings("unchecked")
    void seed() {
        db.execute("create table if not exists items(id varchar(64) primary key,label varchar(32))");
        db.update("insert into items values(?, 'A')", id);
        assertEquals("A", query.read(id));
        Cache<?, ?> current = manager.getCache("review-user:");
        while (current instanceof ProxyCache) {
            current = ((ProxyCache<?, ?>) current).getTargetCache();
        }
        cache = (ConsistentRedisCache<String, String>) current;
        original = cache.unwrap(ConsistencyRedisExecutor.class);
        redis = (RedisCommands<byte[], byte[]>) beans.getCustomContainer().get("remote.default.commands");
        initialVersion = version();
        assertEquals("A", cache.GET(id).getValue());
        assertEquals(0L, owners());
    }

    @AfterEach
    void restore() {
        if (original != null) {
            cache.replaceRedisExecutor(original);
        }
        assertTrue(ConsistencyCacheContext.isEmpty());
        assertFalse(ReadLoadContext.isActive());
    }

    private Fault inject(Script target, Failure failure) {
        Fault fault = new Fault(redis, target, failure);
        cache.replaceRedisExecutor(new LettuceConsistencyRedisExecutor(fault));
        return fault;
    }

    private long version() {
        return Long.parseLong(new String(redis.get(cache.versionKey(id)), StandardCharsets.US_ASCII));
    }

    private long owners() {
        return redis.zcard(cache.writeMarkerKey(id));
    }

    private void assertState(String database, String cached, long increments) {
        assertEquals(database, db.queryForObject("select label from items where id=?", String.class, id));
        if (cached == null) {
            assertEquals(CacheResultCode.NOT_EXISTS, cache.GET(id).getResultCode());
        } else {
            assertEquals(cached, cache.GET(id).getValue());
        }
        assertEquals(initialVersion + increments, version());
        assertEquals(0L, owners(), "Leaked a Redis owner");
    }

    private void assertRecoveredInvalidation(Fault fault, String database, int priorWrites) {
        // A successful invalidation whose reply was lost already advanced the version.
        assertState(database, null, priorWrites + (fault.failure == Failure.LOST_REPLY ? 2 : 1));
        assertEquals(2, fault.attempts, "Retry the invalidation once");
        assertEquals(database, query.read(id));
        assertEquals(database, cache.GET(id).getValue());
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void failedBeginStopsBusinessAndReleasesOnlyItsOwner(Failure failure) {
        byte[] marker = cache.writeMarkerKey(id);
        original.beginWrite(cache.versionKey(id), marker, "peer", System.currentTimeMillis(), 60000, 90000, 120000);
        Fault fault = inject(Script.BEGIN, failure);
        try {
            assertSame(fault.timeout, assertThrows(RedisCommandTimeoutException.class, () -> writer.changeAndReturn(id)));
            assertEquals(1, fault.attempts);
            assertNotNull(redis.zscore(marker, "peer".getBytes(StandardCharsets.US_ASCII)));
            assertEquals(1L, owners(), "Failed beginWrite left its own owner behind");
        } finally {
            original.endWrite(marker, "peer", System.currentTimeMillis(), 60000, 90000);
        }
        assertState("A", "A", failure == Failure.LOST_REPLY ? 2 : 1);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void failedSnapshotReturnsDatabaseValueWithoutAnUnprotectedPut(Failure failure) {
        redis.del(cache.cacheKey(id));
        Fault fault = inject(Script.SNAPSHOT, failure);
        assertEquals("A", query.read(id));
        assertEquals(1, fault.attempts);
        assertState("A", null, 0);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void readFillIsNeverReplayedAfterTimeout(Failure failure) {
        redis.del(cache.cacheKey(id));
        Fault fault = inject(Script.FILL, failure);
        assertEquals("A", query.read(id));
        assertEquals(1, fault.attempts);
        assertState("A", failure == Failure.LOST_REPLY ? "A" : null, 0);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void committedUpdateFencesAnUncertainCasWithoutReplayingIt(Failure failure) {
        Fault fault = inject(Script.UPDATE, failure);
        assertEquals("B", writer.changeAndReturn(id));
        assertEquals(1, fault.attempts);
        assertState("B", null, 2);
        assertEquals("B", query.read(id));
        assertEquals("B", cache.GET(id).getValue());
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void ordinaryInvalidationRecoversAfterCommit(Failure failure) {
        Fault fault = inject(Script.INVALIDATE, failure);
        writer.changeAndInvalidate(id);
        assertRecoveredInvalidation(fault, "B", 0);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void exceptionalInvalidationPreservesTheCommittedBusinessException(Failure failure) {
        Fault fault = inject(Script.INVALIDATE, failure);
        IOException error = new IOException("checked failure");
        assertSame(error, assertThrows(IOException.class, () -> writer.invalidateThenThrow(id, error)));
        assertRecoveredInvalidation(fault, "B", 0);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void afterCommitFailureFencesTheUnfinishedUpdateAndPreservesItsCause(Failure failure) {
        Fault fault = inject(Script.INVALIDATE_OWNER, failure);
        IllegalStateException error = new IllegalStateException("afterCommit");
        assertSame(error, assertThrows(IllegalStateException.class, () -> writer.updateWithFailingCallback(id, error)));
        assertRecoveredInvalidation(fault, "B", 1);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void rollbackCleanupPreservesTheOriginalExceptionAndValue(Failure failure) {
        Fault fault = inject(Script.END, failure);
        IOException error = new IOException("rollback");
        assertSame(error, assertThrows(IOException.class, () -> writer.checkedUpdateRollback(id, error)));
        assertState("A", "A", 1);
        assertEquals(2, fault.attempts);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void outerCommitRetriesInvalidationWithOwnerOnlyAtCompletion(Failure failure) {
        Fault fault = inject(Script.INVALIDATE_OWNER, failure);
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertEquals("B", writer.changeAndReturn(id));
            assertEquals(0, fault.attempts);
            assertEquals("A", cache.GET(id).getValue());
            assertEquals(1L, owners());
        });
        assertRecoveredInvalidation(fault, "B", 1);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void outerRollbackRetriesOwnerCleanupWithoutEvicting(Failure failure) {
        Fault fault = inject(Script.END, failure);
        new TransactionTemplate(tx).executeWithoutResult(status -> {
            assertEquals("B", writer.changeAndReturn(id));
            assertEquals(0, fault.attempts);
            status.setRollbackOnly();
        });
        assertState("A", "A", 1);
        assertEquals(2, fault.attempts);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void repeatedTimeoutsReportFailureEvenIfRedisExecutedTheScript(Failure failure) {
        Fault fault = inject(Script.INVALIDATE, failure);
        fault.persistent = true;
        assertEquals(CacheResultCode.FAIL, cache.REMOVE(id).getResultCode());
        assertEquals(2, fault.attempts, "Persistent faults must not cause unbounded retries");
        assertState("A", failure == Failure.LOST_REPLY ? null : "A", failure == Failure.LOST_REPLY ? 2 : 0);
    }

    @Test
    void directPutReportsTheOriginalFailureWhenBothCleanupAttemptsFail() {
        IllegalStateException write = new IllegalStateException("original CAS failure");
        RedisCommandTimeoutException first = new RedisCommandTimeoutException("first cleanup timeout");
        RedisCommandTimeoutException second = new RedisCommandTimeoutException("second cleanup timeout");
        AtomicInteger attempts = new AtomicInteger();
        cache.replaceRedisExecutor(new LettuceConsistencyRedisExecutor(new LettuceJetCacheEnhancerRedisService(redis) {
            @Override
            public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
                if (output == RedisScriptOutput.INTEGER && keys.length == 3 && args.length == 8) {
                    throw write;
                }
                if (output == RedisScriptOutput.INTEGER && keys.length == 1 && args.length == 4) {
                    throw attempts.incrementAndGet() == 1 ? first : second;
                }
                return super.eval(script, output, keys, args);
            }
        }));
        try {
            CacheResult result = cache.PUT(id, "unpublished");
            assertEquals(CacheResultCode.FAIL, result.getResultCode());
            assertTrue(result.getMessage().contains(write.getMessage()), "Cleanup masked the direct PUT failure");
            assertArrayEquals(new Throwable[]{first}, write.getSuppressed());
            assertArrayEquals(new Throwable[]{second}, first.getSuppressed());
            assertEquals(2, attempts.get());
            assertEquals("A", cache.GET(id).getValue());
            assertEquals(1L, owners(), "A persistent outage can leave an owner until timeout");
        } finally {
            redis.del(cache.writeMarkerKey(id));
        }
    }

    @Test
    void unavailableRedisDoesNotHideBusinessFailureOrClaimSuccessfulEviction() {
        Fault fault = inject(Script.INVALIDATE, Failure.BEFORE_SEND);
        fault.offline = true;
        IOException error = new IOException("committed while Redis was unavailable");
        assertSame(error, assertThrows(IOException.class, () -> writer.invalidateThenThrow(id, error)));
        assertEquals("B", db.queryForObject("select label from items where id=?", String.class, id));
        assertEquals(CacheResultCode.FAIL, cache.GET(id).getResultCode());
        assertEquals(CacheResultCode.FAIL, cache.REMOVE(id).getResultCode());
        assertEquals(4, fault.attempts, "Two bounded attempts for each failed eviction");

        // Recovery needs an explicit compensation. A transport failure cannot certify cache state.
        cache.replaceRedisExecutor(original);
        assertTrue(cache.REMOVE(id).isSuccess());
        assertState("B", null, 1);
        assertEquals("B", query.read(id));
        assertEquals("B", cache.GET(id).getValue());
    }
}
