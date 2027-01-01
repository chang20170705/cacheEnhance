// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics;
import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics.Event;
import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.CacheValueHolder;
import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheConfigException;
import com.alicp.jetcache.anno.CacheConsts;
import com.alicp.jetcache.anno.method.CacheInvokeContext;
import com.alicp.jetcache.anno.method.ExpressionEvaluator;
import com.alicp.jetcache.anno.support.CacheAnnoConfig;
import com.alicp.jetcache.anno.support.CacheInvalidateAnnoConfig;
import com.alicp.jetcache.anno.support.CacheUpdateAnnoConfig;
import com.qingteng.cacheenhance.jetcache.consistency.context.CacheWriteTransaction;
import com.qingteng.cacheenhance.jetcache.consistency.context.CommittedEventScope;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyOperationType;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ReadSnapshot;
import com.qingteng.cacheenhance.jetcache.consistency.redis.WriteSnapshot;
import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Coordinates the redis.consistency protocol for one {@link ConsistentRedisCache}.
 *
 * <p>This class owns the write/read-load state transitions: read snapshot, begin write,
 * CAS put, invalidate, owner cleanup and ThreadLocal context cleanup. The cache class
 * should stay as a JetCache SPI adapter, while the Lua executor only executes scripts.</p>
 */
public class ConsistencyCacheOperationService<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(ConsistencyCacheOperationService.class);
    private static final String READ_DURING_WRITE_OWNER = "READ_DURING_WRITE";
    private static final String NULL_KEY = "_$JETCACHE_NULL_KEY$_";

    /**
     * Annotation-level write pre-processing for {@code @CacheUpdate}.
     *
     * <p>This method runs before the business method. It evaluates condition/key expressions,
     * resolves the target consistency cache, and opens one write scope per affected key. The
     * returned invocation must be ended by {@link #endCacheUpdate(UpdateInvocation)}.</p>
     */
    public static UpdateInvocation beginCacheUpdate(CacheInvokeContext context) {
        CacheUpdateAnnoConfig update = context.getCacheInvokeConfig().getUpdateAnnoConfig();
        if (update == null) {
            return UpdateInvocation.empty();
        }
        Cache<?, ?> cache = context.getCacheFunction().apply(context, update);
        ConsistentRedisCache<Object, Object> consistentCache = ConsistencyCacheUtils.unwrapConsistentRedisCache(cache);
        if (consistentCache == null) {
            return UpdateInvocation.empty();
        }
        validatePreMethodExpressions(update);
        List<UpdateScope> contexts = new ArrayList<>();
        List<ConsistencyCacheContext.ExpectedUpdate> expectedUpdates = new ArrayList<>();
        try {
            for (Object key : matchingKeys(context, update, update.isMulti())) {
                contexts.add(new UpdateScope(consistentCache, consistentCache.beginWriteUpdate(key, 0, null)));
                expectedUpdates.add(ConsistencyCacheContext.expectedUpdate(consistentCache, key));
            }
        } catch (RuntimeException | Error e) {
            endCacheUpdate(new UpdateInvocation(contexts, null));
            throw e;
        }
        // Guard even an empty key set. A mutable argument may evaluate differently after the call.
        ConsistencyCacheContext.CacheUpdateInvocation invocation =
                ConsistencyCacheContext.pushCacheUpdateInvocation(consistentCache, expectedUpdates);
        if (update.isMulti()) {
            invocation.setBatchKeyCheck(keys -> checkBatchKeys(consistentCache, contexts, keys));
        }
        return new UpdateInvocation(contexts, invocation);
    }

    // JetCache zips the second key evaluation with the result by position, then
    // converts the pairs to a HashMap. At PUT_ALL the original order is gone.
    private static Object checkBatchKeys(ConsistentRedisCache<Object, Object> cache,
                                         List<UpdateScope> scopes, Object keys) {
        Iterable<?> sequence = toIterable(keys);
        if (sequence == null) {
            return null;
        }
        List<Object> checked = new ArrayList<>(scopes.size());
        for (Object key : sequence) {
            int index = checked.size();
            if (key == null || index >= scopes.size()
                    || !scopes.get(index).context.matchesPhysicalKey(cache.cacheKey(key))) {
                logger.warn("@CacheUpdate batch keys changed. Refusing the entire batch");
                return null;
            }
            checked.add(key);
        }
        // Supply the same sequence we checked, even for a one-shot Iterable.
        return checked.size() == scopes.size() ? checked : null;
    }

    /**
     * Defensive cleanup for annotation-level write scopes.
     *
     * <p>Normal JetCache final PUT consumes the write scope and clears the Redis owner. This method
     * still runs after the delegate invocation to clean scopes that did not reach PUT because of
     * method exceptions, veto/condition branches, or unexpected framework exits.</p>
     */
    public static void endCacheUpdate(UpdateInvocation invocation) {
        endCacheUpdate(invocation, false);
    }

    public static void endCacheUpdate(UpdateInvocation invocation, boolean invalidateUnfinished) {
        if (invocation == null) {
            return;
        }
        try {
            List<UpdateScope> contexts = invocation.scopes;
            for (int i = contexts.size() - 1; i >= 0; i--) {
                UpdateScope scope = contexts.get(i);
                if (invalidateUnfinished && !scope.context.isDeferred() && !scope.context.isWriteMarkerCleared()) {
                    // JetCache may skip PUT entirely, e.g. on an invalid value expression.
                    // The arguments can already refer to a different row at this point.
                    try {
                        scope.cache.unwrap(ConsistencyCacheOperationService.class).invalidateUnfinished(scope.context);
                    } catch (RuntimeException e) {
                        logger.error("Failed to invalidate unfinished @CacheUpdate", e);
                    }
                }
                try {
                    scope.cache.endWriteUpdate(scope.context);
                } catch (RuntimeException e) {
                    logger.error("Failed to release Redis write marker. Continuing cleanup of remaining keys", e);
                } finally {
                    ConsistencyCacheContext.pop(scope.context);
                }
            }
        } finally {
            if (invocation.cacheUpdateInvocation != null) {
                ConsistencyCacheContext.popCacheUpdateInvocation(invocation.cacheUpdateInvocation);
            }
        }
    }

    /**
     * An exceptional return has no trustworthy result. Evict only keys identifiable
     * from the arguments of an eligible @CacheInvalidate on a consistency cache.
     * Never let a broken expression or Redis failure replace the original exception.
     */
    public static void invalidateOnFailure(CacheInvokeContext context) {
        List<CacheInvalidateAnnoConfig> invalidations = context.getCacheInvokeConfig().getInvalidateAnnoConfigs();
        if (invalidations == null) {
            return;
        }
        for (CacheInvalidateAnnoConfig annotation : invalidations) {
            try {
                if (containsResultReference(annotation.getKey()) || containsResultReference(annotation.getCondition())) {
                    continue;
                }
                Cache<?, ?> target = context.getCacheFunction().apply(context, annotation);
                ConsistentRedisCache<Object, Object> cache = ConsistencyCacheUtils.unwrapConsistentRedisCache(target);
                if (cache == null) {
                    continue;
                }
                Iterable<?> keys = matchingKeys(context, annotation, annotation.isMulti());
                if (annotation.isMulti()) {
                    LinkedHashSet<Object> distinct = new LinkedHashSet<>();
                    keys.forEach(distinct::add);
                    keys = distinct;
                }
                for (Object key : keys) {
                    if (key == null) {
                        continue;
                    }
                    CacheResult result = cache.invalidateOnFailure(key);
                    if (!result.isSuccess()) {
                        logger.error("Failed to invalidate cache {} after failure of {}. Redis result {}",
                                annotation.getName(), context.getMethod(), result.getMessage());
                    }
                }
            } catch (Throwable cleanupFailure) {
                logger.error("Failed to apply @CacheInvalidate after failure of {}", context.getMethod(), cleanupFailure);
            }
        }
    }

    public static final class UpdateInvocation {
        private static final UpdateInvocation EMPTY = new UpdateInvocation(Collections.emptyList(), null);

        private final List<UpdateScope> scopes;
        private final ConsistencyCacheContext.CacheUpdateInvocation cacheUpdateInvocation;

        private UpdateInvocation(List<UpdateScope> scopes,
                                 ConsistencyCacheContext.CacheUpdateInvocation cacheUpdateInvocation) {
            this.scopes = scopes;
            this.cacheUpdateInvocation = cacheUpdateInvocation;
        }

        private static UpdateInvocation empty() {
            return EMPTY;
        }
    }

    private static final class UpdateScope {
        private final ConsistentRedisCache<Object, Object> cache;
        private final VersionContext context;

        private UpdateScope(ConsistentRedisCache<Object, Object> cache, VersionContext context) {
            this.cache = cache;
            this.context = context;
        }
    }

    private final ConsistentRedisCache<K, V> cache;
    private final ConsistencyRedisCacheConfig<K, V> config;
    private ConsistencyRedisExecutor redisExecutor;

    public ConsistencyCacheOperationService(ConsistentRedisCache<K, V> cache,
                                            ConsistencyRedisCacheConfig<K, V> config,
                                            ConsistencyRedisExecutor redisExecutor) {
        this.cache = cache;
        this.config = config;
        this.redisExecutor = redisExecutor;
    }

    /**
     * Reads the raw Redis value. Miss/expired handling is deliberately left to the cache adapter.
     */
    public byte[] getRaw(K key) {
        return redisExecutor.get(cache.cacheKey(key));
    }

    public ConsistencyRedisExecutor getRedisExecutor() {
        return redisExecutor;
    }

    /**
     * Replaces the script executor used by this cache operation service.
     *
     * <p>This is intentionally explicit so deterministic timing tests can wrap the executor without
     * reflecting into private fields. Production auto-configuration still creates the initial
     * executor from JetCache area configuration.</p>
     */
    public void replaceRedisExecutor(ConsistencyRedisExecutor redisExecutor) {
        this.redisExecutor = redisExecutor;
    }

    /**
     * Handles all JetCache PUT sources:
     * READ_LOAD uses the read snapshot version, WRITE_UPDATE consumes the pre-method write scope,
     * and direct put creates and finishes its own write scope.
     */
    public CacheResult put(K key, V value, long expireAfterWrite, TimeUnit timeUnit) {
        try {
            long ttl = versionTtlMillis(expireAfterWrite, timeUnit);
            byte[] physicalKey = cache.cacheKey(key);
            VersionContext context = ConsistencyCacheContext.peek(cache, key);
            boolean nestedWrite = context != null && context.getOperationType() == ConsistencyOperationType.WRITE_UPDATE
                    && context.belongsToCurrentFrame();
            if (ReadLoadContext.isInvokingLoader() && context != null && !nestedWrite) {
                return new CacheResult(CacheResultCode.FAIL, "explicit PUT cannot consume an enclosing write");
            }
            if (ReadLoadContext.isActive(cache, key) && !ReadLoadContext.isInvokingLoader() && !nestedWrite) {
                // Only the framework's fill may consume the pinned snapshot.
                context = (VersionContext) ReadLoadContext.get(cache, key);
                if (context == null || !context.matchesPhysicalKey(physicalKey)) {
                    return new CacheResult(CacheResultCode.FAIL, "missing or changed read snapshot");
                }
            } else {
                ConsistencyCacheContext.CacheUpdateInvocation invocation =
                        ConsistencyCacheContext.currentCacheUpdateInvocation(cache);
                if (invocation != null && CacheWriteTransaction.rolledBack()) {
                    return new CacheResult(CacheResultCode.FAIL, "@CacheUpdate transaction rolled back");
                }
                if ((invocation != null && (!nestedWrite || !invocation.contains(cache, key)))
                        || (context != null && !context.matchesPhysicalKey(physicalKey))) {
                    logger.error("@CacheUpdate lost its write context or changed key. Refusing final PUT");
                    // Annotation cleanup holds the original physical keys. A manual
                    // invocation has no such callback, so invalidate its original keys here.
                    if (invocation != null) {
                        for (Object original : invocation.unmanagedKeys(cache)) {
                            @SuppressWarnings("unchecked")
                            K originalKey = (K) original;
                            invalidateOrDefer(cache.cacheKey(originalKey), ttl, null, false);
                        }
                    } else if (nestedWrite) {
                        invalidateOrDefer(context.getPhysicalKey(), ttl, context, false);
                    }
                    return new CacheResult(CacheResultCode.FAIL, "@CacheUpdate final PUT lost WRITE_UPDATE context");
                }
            }
            if (TransactionSynchronizationManager.isActualTransactionActive()
                    || (nestedWrite && CacheWriteTransaction.outcomeUnknown())) {
                if (context != null && context.getOperationType() == ConsistencyOperationType.READ_LOAD) {
                    return new CacheResult(CacheResultCode.FAIL, "transactional load is private");
                }
                return invalidateOrDefer(physicalKey, ttl, context, false);
            }
            return putWithCurrentContext(physicalKey, context, value, cacheTtlMillis(expireAfterWrite, timeUnit), ttl);
        } catch (Exception e) {
            return new CacheResult(e);
        }
    }

    public CacheResult remove(K key) {
        return remove(key, false);
    }

    CacheResult remove(K key, boolean invalidateOnRollback) {
        try {
            if (!invalidateOnRollback && CacheWriteTransaction.rolledBack()) {
                return CacheResult.SUCCESS_WITHOUT_MSG;
            }
            return invalidateOrDefer(cache.cacheKey(key), defaultVersionTtlMillis(), null, invalidateOnRollback);
        } catch (Exception e) {
            return new CacheResult(e);
        }
    }

    private void invalidateUnfinished(VersionContext context) {
        logger.warn("@CacheUpdate did not complete a PUT. Invalidating the original cache key");
        invalidateOrDefer(context.getPhysicalKey(), defaultVersionTtlMillis(), context, false);
    }

    /**
     * An update can join an outer transaction. Its method return does not imply commit.
     * Capture physical keys now, as arguments and thread-local scopes may be gone at completion.
     * Never replay a saved value after commit, as a later writer may already have committed.
     */
    private CacheResult invalidateOrDefer(byte[] key, long ttl, VersionContext context, boolean invalidateOnRollback) {
        byte[] cacheKey = key.clone();
        byte[] versionKey = VersionKeyGenerator.versionKey(cacheKey, config.getVersionKeyPrefix());
        byte[] markerKey = VersionKeyGenerator.markerKey(cacheKey, config.getWriteMarkerKeyPrefix());
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            return invalidate(cacheKey, versionKey, markerKey, ttl, context)
                    ? CacheResult.SUCCESS_WITHOUT_MSG : CacheResult.FAIL_WITHOUT_MSG;
        }
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            if (context == null && CommittedEventScope.isActive()) {
                return invalidate(cacheKey, versionKey, markerKey, ttl, null)
                        ? CacheResult.SUCCESS_WITHOUT_MSG : CacheResult.FAIL_WITHOUT_MSG;
            }
            logger.error("Cannot schedule Redis invalidation. Spring transaction synchronization is disabled");
            return CacheResult.FAIL_WITHOUT_MSG;
        }
        boolean resumed = CacheWriteTransaction.resumedWithinCall();
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                try {
                    // Exceptional @CacheInvalidate requests eviction for every outcome.
                    // Evicting only before commit would let a reader refill the old value.
                    if (invalidateOnRollback || status != STATUS_ROLLED_BACK) {
                        // On an unknown outcome, drop the cached value rather than trusting it.
                        invalidate(cacheKey, versionKey, markerKey, ttl, context);
                    }
                } catch (RuntimeException e) {
                    logger.error("Redis invalidation after transaction completion failed", e);
                } finally {
                    if (context != null && !context.isWriteMarkerCleared()) {
                        try {
                            releaseMarker(markerKey, context);
                        } catch (RuntimeException e) {
                            logger.error("Redis write marker cleanup after transaction completion failed", e);
                        }
                    }
                }
            }
        });
        if (context != null) {
            context.markDeferred();
        }
        // A nested transaction may already have committed, even if this transaction later
        // rolls back. Invalidate now as well. Keep the outer completion guard because the
        // method may have performed additional writes after resuming its caller.
        if (resumed && !invalidate(cacheKey, versionKey, markerKey, ttl, null)) {
            return CacheResult.FAIL_WITHOUT_MSG;
        }
        return CacheResult.SUCCESS_WITHOUT_MSG;
    }

    private boolean invalidate(byte[] key, byte[] version, byte[] marker, long ttl, VersionContext context) {
        boolean success;
        try {
            success = context == null
                    ? redisExecutor.invalidate(key, version, marker, ttl, nowMillis(), writeMarkerTimeoutMillis(),
                            writeMarkerKeyTtlMillis())
                    : redisExecutor.invalidateAndEndWrite(key, version, marker, context.getOwnerId(), ttl, nowMillis(),
                            writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis());
        } catch (RuntimeException failure) {
            ConsistencyMetrics.record(config.getMetrics(), Event.INVALIDATE_FAILURE, 1);
            throw failure;
        }
        if (!success) {
            ConsistencyMetrics.record(config.getMetrics(), Event.INVALIDATE_FAILURE, 1);
            logger.error("Redis cache invalidation failed");
        } else if (context != null) {
            context.markWriteMarkerCleared();
        }
        return success;
    }

    /** JetCache putIfAbsent is intentionally outside the version/writeMarker protocol. */
    public CacheResult putIfAbsent(K key, V value, long expireAfterWrite, TimeUnit timeUnit) {
        if (!(key instanceof String) || !((String) key).startsWith("autoRefresh:")) {
            logger.warn("putIfAbsent is not protected by redis.consistency version/writeMarker protocol; caller must ensure value correctness, key={}", key);
        }
        try {
            long cacheTtlMillis = cacheTtlMillis(expireAfterWrite, timeUnit);
            byte[] encoded = config.getValueEncoder().apply(holder(value, cacheTtlMillis));
            boolean success = redisExecutor.putIfAbsent(cache.cacheKey(key), encoded, cacheTtlMillis);
            return success ? CacheResult.SUCCESS_WITHOUT_MSG : CacheResult.EXISTS_WITHOUT_MSG;
        } catch (Exception e) {
            return new CacheResult(e);
        }
    }

    /**
     * Begins a write-side scope before the business method runs. The returned context must be
     * finished by explicit PUT/REMOVE, and still gets a defensive cleanup by endWriteUpdate.
     */
    public VersionContext beginWriteUpdate(K key, long expireAfterWrite, TimeUnit timeUnit) {
        byte[] physicalKey = cache.cacheKey(key);
        String ownerId = newOwnerId();
        WriteSnapshot snapshot = redisExecutor.beginWrite(
                VersionKeyGenerator.versionKey(physicalKey, config.getVersionKeyPrefix()),
                VersionKeyGenerator.markerKey(physicalKey, config.getWriteMarkerKeyPrefix()), ownerId,
                nowMillis(), writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis(),
                versionTtlMillis(expireAfterWrite, timeUnit));
        if (snapshot.isHadActiveWrite()) {
            ConsistencyMetrics.record(config.getMetrics(), Event.WRITE_OVERLAP, 1);
        }
        return ConsistencyCacheContext.push(new VersionContext(cache, key, physicalKey, snapshot.getVersion(),
                ConsistencyOperationType.WRITE_UPDATE, ownerId, snapshot.isHadActiveWrite()));
    }

    public void endWriteUpdate(VersionContext context) {
        if (context.getOwnerId() == null || context.isWriteMarkerCleared() || context.isDeferred()) {
            return;
        }
        byte[] physicalKey = context.getPhysicalKey();
        @SuppressWarnings("unchecked")
        K key = (K) context.getKey();
        releaseMarker(physicalKey == null ? cache.writeMarkerKey(key)
                : VersionKeyGenerator.markerKey(physicalKey, config.getWriteMarkerKeyPrefix()), context);
    }

    private void releaseMarker(byte[] markerKey, VersionContext context) {
        if (redisExecutor.endWrite(markerKey, context.getOwnerId(), nowMillis(), writeMarkerTimeoutMillis(),
                writeMarkerKeyTtlMillis())) {
            context.markWriteMarkerCleared();
        } else {
            logger.warn("Failed to release Redis write marker");
        }
    }

    public void prepareReadLoadIfNeeded(K key) {
        if (!ReadLoadContext.isActive(cache, key)) {
            return;
        }
        byte[] physicalKey = cache.cacheKey(key);
        ReadSnapshot snapshot = redisExecutor.readSnapshot(
                VersionKeyGenerator.versionKey(physicalKey, config.getVersionKeyPrefix()),
                VersionKeyGenerator.markerKey(physicalKey, config.getWriteMarkerKeyPrefix()),
                defaultVersionTtlMillis(), nowMillis(), writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis());
        VersionContext context = new VersionContext(cache, key, physicalKey, snapshot.getVersion(),
                ConsistencyOperationType.READ_LOAD, snapshot.isReadDuringWrite() ? READ_DURING_WRITE_OWNER : null, false);
        ReadLoadContext.putIfAbsent(cache, key, context);
    }

    /** @deprecated Read snapshots are scoped to the loader and are released automatically. */
    @Deprecated
    public void clearPendingReadLoad(K key) {
        ReadLoadContext.discard(cache, key);
    }

    /** @deprecated Prefer automatic cleanup on loader exit. */
    @Deprecated
    public static void clearPendingReadLoadForKey(Object key) {
        ReadLoadContext.discard(null, key);
    }

    private CacheResult putWithCurrentContext(byte[] cacheKey, VersionContext context, V value,
                                              long cacheTtlMillis, long versionTtlMillis) {
        byte[] versionKey = VersionKeyGenerator.versionKey(cacheKey, config.getVersionKeyPrefix());
        byte[] writeMarkerKey = VersionKeyGenerator.markerKey(cacheKey, config.getWriteMarkerKeyPrefix());
        PutPlan plan = resolvePutPlan(context, versionTtlMillis, cacheKey, versionKey, writeMarkerKey);
        if (plan.result != null) {
            return plan.result;
        }

        CasPutOutcome outcome;
        try {
            byte[] encoded = config.getValueEncoder().apply(holder(value, cacheTtlMillis));
            outcome = redisExecutor.casPut(cacheKey, versionKey, writeMarkerKey, plan.expectedVersion,
                    plan.ownerId, encoded, cacheTtlMillis, versionTtlMillis, nowMillis(),
                    writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis(), plan.mode);
        } catch (Exception e) {
            if (plan.mode == CasPutMode.WRITE_UPDATE) {
                logger.error("Redis update failed. Invalidating the previous value", e);
                try {
                    invalidate(cacheKey, versionKey, writeMarkerKey, versionTtlMillis, context);
                } catch (RuntimeException cleanupFailure) {
                    logger.error("Could not invalidate after Redis update failure", cleanupFailure);
                }
            } else if (plan.directWrite) {
                try {
                    redisExecutor.endWrite(writeMarkerKey, plan.ownerId, nowMillis(), writeMarkerTimeoutMillis(),
                            writeMarkerKeyTtlMillis());
                } catch (RuntimeException cleanupFailure) {
                    if (cleanupFailure != e) {
                        e.addSuppressed(cleanupFailure);
                    }
                    logger.error("Could not release the owner after a failed direct PUT", cleanupFailure);
                }
            }
            return new CacheResult(e);
        }
        if (plan.mode == CasPutMode.WRITE_UPDATE) {
            if (outcome == CasPutOutcome.SUCCESS || outcome == CasPutOutcome.VERSION_CONFLICT) {
                context.markWriteMarkerCleared();
            } else {
                invalidate(cacheKey, versionKey, writeMarkerKey, versionTtlMillis, context);
            }
        }
        if (outcome == CasPutOutcome.SUCCESS) {
            return CacheResult.SUCCESS_WITHOUT_MSG;
        }
        if (outcome == CasPutOutcome.VERSION_CONFLICT) {
            ConsistencyMetrics.record(config.getMetrics(), Event.CAS_CONFLICT, 1);
            if (plan.mode == CasPutMode.READ_LOAD) {
                ConsistencyMetrics.record(config.getMetrics(), Event.FILL_REJECTED, 1);
            }
            return new CacheResult(CacheResultCode.FAIL, "version conflict");
        }
        return CacheResult.FAIL_WITHOUT_MSG;
    }

    private PutPlan resolvePutPlan(VersionContext context,
                                   long versionTtlMillis,
                                   byte[] cacheKey,
                                   byte[] versionKey,
                                   byte[] writeMarkerKey) {
        if (context == null) {
            String ownerId = newOwnerId();
            WriteSnapshot snapshot = redisExecutor.beginWrite(versionKey, writeMarkerKey, ownerId, nowMillis(),
                    writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis(), versionTtlMillis);
            return PutPlan.direct(snapshot.getVersion(), ownerId);
        }

        CasPutMode mode = context.getOperationType() == ConsistencyOperationType.READ_LOAD
                ? CasPutMode.READ_LOAD
                : CasPutMode.WRITE_UPDATE;
        if (mode == CasPutMode.READ_LOAD && READ_DURING_WRITE_OWNER.equals(context.getOwnerId())) {
            ConsistencyMetrics.record(config.getMetrics(), Event.FILL_REJECTED, 1);
            return PutPlan.finished(new CacheResult(CacheResultCode.FAIL, "write in progress"));
        }
        if (mode == CasPutMode.WRITE_UPDATE && context.isWriteStartedWithActiveMarker()) {
            boolean success = invalidate(cacheKey, versionKey, writeMarkerKey, versionTtlMillis, context);
            return PutPlan.finished(success ? new CacheResult(CacheResultCode.FAIL, "concurrent write in progress")
                    : CacheResult.FAIL_WITHOUT_MSG);
        }
        return PutPlan.context(context.getVersion(), context.getOwnerId(), mode);
    }

    private static boolean conditionMatches(CacheInvokeContext context, CacheAnnoConfig annotation) {
        String condition = annotation.getCondition();
        try {
            if (annotation.getConditionEvaluator() == null) {
                if (CacheConsts.isUndefined(condition)) {
                    annotation.setConditionEvaluator(ignored -> true);
                } else {
                    ExpressionEvaluator evaluator = new ExpressionEvaluator(condition, annotation.getDefineMethod());
                    annotation.setConditionEvaluator(o -> (Boolean) evaluator.apply(o));
                }
            }
            return Boolean.TRUE.equals(annotation.getConditionEvaluator().apply(context));
        } catch (Exception e) {
            logger.error("error occurs when eval condition \"{}\" in {}:{}", condition, context.getMethod(),
                    e.getMessage(), e);
            return false;
        }
    }

    private static void validatePreMethodExpressions(CacheUpdateAnnoConfig update) {
        if (update == null) {
            return;
        }
        if (containsResultReference(update.getKey()) || containsResultReference(update.getCondition())) {
            throw new CacheConfigException("@CacheUpdate key/condition must not reference #result because redis.consistency needs to mark the write key before invoking method: "
                    + update.getDefineMethod());
        }
    }

    /** A parameter such as #resultId and a quoted literal such as '#result' are legal keys. */
    public static boolean containsResultReference(String expression) {
        if (expression == null) {
            return false;
        }
        char quote = 0;
        for (int i = 0; i < expression.length(); i++) {
            char ch = expression.charAt(i);
            if (quote != 0) {
                if (ch == quote) {
                    quote = 0;
                }
            } else if (ch == '\'' || ch == '"') {
                quote = ch;
            } else if (expression.startsWith("#result", i)) {
                int end = i + "#result".length();
                if (end == expression.length() || !Character.isJavaIdentifierPart(expression.charAt(end))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static Iterable<?> matchingKeys(CacheInvokeContext context, CacheAnnoConfig annotation, boolean multi) {
        if (!conditionMatches(context, annotation)) {
            return Collections.emptyList();
        }
        Object key = evalKey(context, annotation);
        if (key == null) {
            return Collections.emptyList();
        }
        if (!multi) {
            return Collections.singletonList(key);
        }
        Iterable<?> iterable = toIterable(key);
        if (iterable == null) {
            logger.error("JetCache multi key must be an Iterable or array: {}",
                    annotation.getDefineMethod());
            return Collections.emptyList();
        }
        return iterable;
    }

    private static Object evalKey(CacheInvokeContext context, CacheAnnoConfig annotation) {
        String key = annotation.getKey();
        try {
            if (annotation instanceof CacheUpdateAnnoConfig && ((CacheUpdateAnnoConfig) annotation).isMulti()) {
                // JetCache shares the evaluator across calls. Only install the decorator
                // once. The pre-call evaluation must not consume an outer batch's guard.
                Function<Object, Object> evaluator;
                synchronized (annotation) {
                    evaluator = annotation.getKeyEvaluator();
                    if (!(evaluator instanceof BatchKeyEvaluator)) {
                        evaluator = new BatchKeyEvaluator(annotation,
                                evaluator != null ? evaluator : keyEvaluator(annotation));
                        annotation.setKeyEvaluator(evaluator);
                    }
                }
                return ((BatchKeyEvaluator) evaluator).delegate.apply(context);
            }
            if (annotation.getKeyEvaluator() == null) {
                annotation.setKeyEvaluator(keyEvaluator(annotation));
            }
            return annotation.getKeyEvaluator().apply(context);
        } catch (Exception e) {
            logger.error("error occurs when eval key \"{}\" in {}:{}", key, context.getMethod(), e.getMessage(), e);
            return null;
        }
    }

    private static Function<Object, Object> keyEvaluator(CacheAnnoConfig annotation) {
        if (CacheConsts.isUndefined(annotation.getKey())) {
            return o -> {
                CacheInvokeContext c = (CacheInvokeContext) o;
                return c.getArgs() == null || c.getArgs().length == 0 ? NULL_KEY : c.getArgs();
            };
        }
        ExpressionEvaluator evaluator = new ExpressionEvaluator(annotation.getKey(), annotation.getDefineMethod());
        return evaluator::apply;
    }

    private static final class BatchKeyEvaluator implements Function<Object, Object> {
        private final CacheAnnoConfig annotation;
        private final Function<Object, Object> delegate;

        BatchKeyEvaluator(CacheAnnoConfig annotation, Function<Object, Object> delegate) {
            this.annotation = annotation;
            this.delegate = delegate;
        }

        @Override
        public Object apply(Object input) {
            Object keys = delegate.apply(input);
            ConsistentRedisCache<?, ?> target = ConsistencyCacheUtils.unwrapConsistentRedisCache(annotation.getCache());
            ConsistencyCacheContext.CacheUpdateInvocation invocation =
                    ConsistencyCacheContext.currentCacheUpdateInvocation(target);
            return invocation == null ? keys : invocation.checkBatchKeys(keys);
        }
    }

    private static Iterable<?> toIterable(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Iterable) {
            return (Iterable<?>) value;
        }
        Class<?> valueClass = value.getClass();
        if (!valueClass.isArray()) {
            return null;
        }
        if (value instanceof Object[]) {
            return Arrays.asList((Object[]) value);
        }
        List<Object> values = new ArrayList<>();
        int length = Array.getLength(value);
        for (int i = 0; i < length; i++) {
            values.add(Array.get(value, i));
        }
        return values;
    }

    private long cacheTtlMillis(long expireAfterWrite, TimeUnit timeUnit) {
        if (expireAfterWrite > 0) {
            return timeUnit.toMillis(expireAfterWrite);
        }
        long defaultTtl = config.getExpireAfterWriteInMillis();
        return defaultTtl > 0 ? defaultTtl : VersionTtlResolver.PERMANENT_TTL_MILLIS;
    }

    private long versionTtlMillis(long expireAfterWrite, TimeUnit timeUnit) {
        if (expireAfterWrite > 0) {
            return VersionTtlResolver.resolveVersionTtlMillis(expireAfterWrite, timeUnit,
                    config.getVersionTtlExtra(), config.isRejectPermanentCacheTtl());
        }
        return defaultVersionTtlMillis();
    }

    private long defaultVersionTtlMillis() {
        return VersionTtlResolver.resolveVersionTtlMillis(config.getExpireAfterWriteInMillis(), TimeUnit.MILLISECONDS,
                config.getVersionTtlExtra(), config.isRejectPermanentCacheTtl());
    }

    private long writeMarkerTimeoutMillis() {
        return config.getWriteMarkerTimeout().toMillis();
    }

    private long writeMarkerKeyTtlMillis() {
        return config.getWriteMarkerKeyTtl().toMillis();
    }

    private long nowMillis() {
        return System.currentTimeMillis();
    }

    private String newOwnerId() {
        return UUID.randomUUID().toString();
    }

    private CacheValueHolder<V> holder(V value, long cacheTtlMillis) {
        if (cacheTtlMillis > 0) {
            return new CacheValueHolder<>(value, cacheTtlMillis);
        }
        CacheValueHolder<V> holder = new CacheValueHolder<>();
        holder.setValue(value);
        holder.setAccessTime(System.currentTimeMillis());
        holder.setExpireTime(Long.MAX_VALUE);
        return holder;
    }

    private static final class PutPlan {
        private final CasPutMode mode;
        private final long expectedVersion;
        private final String ownerId;
        private final boolean directWrite;
        private final CacheResult result;

        private PutPlan(CasPutMode mode, long expectedVersion, String ownerId, boolean directWrite, CacheResult result) {
            this.mode = mode;
            this.expectedVersion = expectedVersion;
            this.ownerId = ownerId;
            this.directWrite = directWrite;
            this.result = result;
        }

        private static PutPlan direct(long expectedVersion, String ownerId) {
            return new PutPlan(CasPutMode.DIRECT_PUT, expectedVersion, ownerId, true, null);
        }

        private static PutPlan context(long expectedVersion, String ownerId, CasPutMode mode) {
            return new PutPlan(mode, expectedVersion, ownerId, false, null);
        }

        private static PutPlan finished(CacheResult result) {
            return new PutPlan(null, 0L, null, false, result);
        }
    }
}
