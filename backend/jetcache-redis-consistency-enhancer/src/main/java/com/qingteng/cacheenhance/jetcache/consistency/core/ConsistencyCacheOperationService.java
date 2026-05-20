package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.CacheValueHolder;
import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheConfigException;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.anno.CacheConsts;
import com.alicp.jetcache.anno.method.CacheInvokeContext;
import com.alicp.jetcache.anno.method.ExpressionEvaluator;
import com.alicp.jetcache.anno.support.CacheUpdateAnnoConfig;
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

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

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
    private static final ThreadLocal<Map<Object, VersionContext>> PENDING_READ_LOAD =
            ThreadLocal.withInitial(HashMap::new);

    /**
     * Annotation-level write pre-processing for {@code @CacheUpdate}.
     *
     * <p>This method runs before the business method. It evaluates condition/key expressions,
     * resolves the target consistency cache, and opens one write scope per affected key. The
     * returned invocation must be ended by {@link #endCacheUpdate(UpdateInvocation)}.</p>
     */
    public static UpdateInvocation beginCacheUpdate(CacheInvokeContext context) {
        CacheUpdateAnnoConfig update = context.getCacheInvokeConfig().getUpdateAnnoConfig();
        validatePreMethodExpressions(update);
        if (update == null || !conditionMatches(context, update)) {
            return UpdateInvocation.empty();
        }
        Cache<?, ?> cache = context.getCacheFunction().apply(context, update);
        ConsistentRedisCache<Object, Object> consistentCache = unwrapConsistentRedisCache(cache);
        if (consistentCache == null) {
            return UpdateInvocation.empty();
        }
        List<UpdateScope> contexts = new ArrayList<>();
        List<ConsistencyCacheContext.ExpectedUpdate> expectedUpdates = new ArrayList<>();
        try {
            for (Object key : keys(context, update)) {
                contexts.add(new UpdateScope(consistentCache, consistentCache.beginWriteUpdate(key, 0, null)));
                expectedUpdates.add(ConsistencyCacheContext.expectedUpdate(consistentCache, key));
            }
        } catch (RuntimeException | Error e) {
            endCacheUpdate(new UpdateInvocation(contexts, null));
            throw e;
        }
        ConsistencyCacheContext.CacheUpdateInvocation invocation = contexts.isEmpty()
                ? null
                : ConsistencyCacheContext.pushCacheUpdateInvocation(expectedUpdates);
        return new UpdateInvocation(contexts, invocation);
    }

    /**
     * Defensive cleanup for annotation-level write scopes.
     *
     * <p>Normal JetCache final PUT consumes the write scope and clears the Redis owner. This method
     * still runs after the delegate invocation to clean scopes that did not reach PUT because of
     * method exceptions, veto/condition branches, or unexpected framework exits.</p>
     */
    public static void endCacheUpdate(UpdateInvocation invocation) {
        if (invocation == null) {
            return;
        }
        try {
            List<UpdateScope> contexts = invocation.scopes;
            for (int i = contexts.size() - 1; i >= 0; i--) {
                UpdateScope scope = contexts.get(i);
                try {
                    scope.cache.endWriteUpdate(scope.context);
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
        VersionContext autoReadLoadContext = pushPendingReadLoadIfApplicable(key);
        try {
            return putWithCurrentContext(key, value, expireAfterWrite, timeUnit);
        } finally {
            if (autoReadLoadContext != null) {
                ConsistencyCacheContext.pop(autoReadLoadContext);
            }
        }
    }

    /**
     * Deletes cache value and advances version. This is used by @CacheInvalidate, direct remove,
     * removeAll and refresh-null cleanup.
     */
    public CacheResult remove(K key) {
        try {
            boolean success = redisExecutor.invalidate(cache.cacheKey(key), cache.versionKey(key), cache.writeMarkerKey(key),
                    defaultVersionTtlMillis(), nowMillis(), writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis());
            clearPendingReadLoad(key);
            return success ? CacheResult.SUCCESS_WITHOUT_MSG : CacheResult.FAIL_WITHOUT_MSG;
        } catch (Exception e) {
            return new CacheResult(e);
        }
    }

    /**
     * Keeps JetCache putIfAbsent semantics. It is intentionally outside the version/writeMarker
     * protocol and therefore only clears pending read-load state for this key.
     */
    public CacheResult putIfAbsent(K key, V value, long expireAfterWrite, TimeUnit timeUnit) {
        if (!(key instanceof String) || !((String) key).startsWith("autoRefresh:")) {
            logger.warn("putIfAbsent is not protected by redis.consistency version/writeMarker protocol; caller must ensure value correctness, key={}", key);
        }
        try {
            long cacheTtlMillis = cacheTtlMillis(expireAfterWrite, timeUnit);
            byte[] encoded = config.getValueEncoder().apply(holder(value, cacheTtlMillis));
            boolean success = redisExecutor.putIfAbsent(cache.cacheKey(key), encoded, cacheTtlMillis);
            clearPendingReadLoad(key);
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
        clearPendingReadLoad(key);
        String ownerId = newOwnerId();
        WriteSnapshot snapshot = redisExecutor.beginWrite(cache.versionKey(key), cache.writeMarkerKey(key), ownerId,
                nowMillis(), writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis(),
                versionTtlMillis(expireAfterWrite, timeUnit));
        return ConsistencyCacheContext.push(key, snapshot.getVersion(), ConsistencyOperationType.WRITE_UPDATE, ownerId,
                snapshot.isHadActiveWrite());
    }

    /**
     * Defensive write-marker cleanup. Normal PUT conflict/success paths mark the context finished;
     * this method only performs Redis cleanup when a started write scope did not reach such a path.
     */
    public void endWriteUpdate(VersionContext context) {
        @SuppressWarnings("unchecked")
        K key = (K) context.getKey();
        if (context.getOwnerId() != null && !context.isWriteMarkerCleared()) {
            boolean success = redisExecutor.endWrite(cache.writeMarkerKey(key), context.getOwnerId(), nowMillis(),
                    writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis());
            if (success) {
                context.markWriteMarkerCleared();
            }
        }
    }

    /**
     * Captures the read-load version snapshot after a cache miss. If a writer was already active,
     * this snapshot is marked so the later loader result can skip Redis PUT entirely.
     */
    public void prepareReadLoadIfNeeded(K key) {
        if (!ReadLoadContext.isActive()) {
            return;
        }
        ReadSnapshot snapshot = redisExecutor.readSnapshot(cache.versionKey(key), cache.writeMarkerKey(key),
                defaultVersionTtlMillis(), nowMillis(), writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis());
        VersionContext context = new VersionContext(key, snapshot.getVersion(), ConsistencyOperationType.READ_LOAD,
                snapshot.isReadDuringWrite() ? READ_DURING_WRITE_OWNER : null);
        PENDING_READ_LOAD.get().put(key, context);
    }

    public void clearPendingReadLoad(K key) {
        clearPendingReadLoadForKey(key);
    }

    public static void clearPendingReadLoadForKey(Object key) {
        Map<Object, VersionContext> byKey = PENDING_READ_LOAD.get();
        byKey.remove(key);
        cleanupPendingIfEmpty();
    }

    private CacheResult putWithCurrentContext(K key, V value, long expireAfterWrite, TimeUnit timeUnit) {
        try {
            long cacheTtlMillis = cacheTtlMillis(expireAfterWrite, timeUnit);
            long versionTtlMillis = versionTtlMillis(expireAfterWrite, timeUnit);
            byte[] cacheKey = cache.cacheKey(key);
            byte[] versionKey = cache.versionKey(key);
            byte[] writeMarkerKey = cache.writeMarkerKey(key);
            VersionContext context = ConsistencyCacheContext.peek(key);
            ConsistencyCacheContext.CacheUpdateInvocation updateInvocation =
                    ConsistencyCacheContext.currentCacheUpdateInvocation(cache);
            if (updateInvocation != null
                    && (context == null
                    || context.getOperationType() != ConsistencyOperationType.WRITE_UPDATE
                    || !updateInvocation.contains(cache, key))) {
                return failClosedCacheUpdatePut(key, versionTtlMillis);
            }

            PutPlan plan = resolvePutPlan(key, context, versionTtlMillis, cacheKey, versionKey, writeMarkerKey);
            if (plan.result != null) {
                return plan.result;
            }

            CasPutOutcome outcome;
            try {
                byte[] encoded = config.getValueEncoder().apply(holder(value, cacheTtlMillis));
                outcome = redisExecutor.casPut(cacheKey, versionKey, writeMarkerKey, plan.expectedVersion,
                        plan.ownerId, encoded, cacheTtlMillis, versionTtlMillis, nowMillis(),
                        writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis(), plan.mode);
                if (plan.mode == CasPutMode.WRITE_UPDATE) {
                    context.markWriteMarkerCleared();
                }
            } catch (Exception e) {
                if (plan.directWrite) {
                    redisExecutor.endWrite(writeMarkerKey, plan.ownerId, nowMillis(), writeMarkerTimeoutMillis(),
                            writeMarkerKeyTtlMillis());
                }
                throw e;
            }
            if (outcome == CasPutOutcome.SUCCESS) {
                return CacheResult.SUCCESS_WITHOUT_MSG;
            }
            if (outcome == CasPutOutcome.VERSION_CONFLICT) {
                return new CacheResult(CacheResultCode.FAIL, "version conflict");
            }
            return CacheResult.FAIL_WITHOUT_MSG;
        } catch (Exception e) {
            return new CacheResult(e);
        }
    }

    private PutPlan resolvePutPlan(K key,
                                   VersionContext context,
                                   long versionTtlMillis,
                                   byte[] cacheKey,
                                   byte[] versionKey,
                                   byte[] writeMarkerKey) {
        if (context == null) {
            clearPendingReadLoad(key);
            String ownerId = newOwnerId();
            WriteSnapshot snapshot = redisExecutor.beginWrite(versionKey, writeMarkerKey, ownerId, nowMillis(),
                    writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis(), versionTtlMillis);
            return PutPlan.direct(snapshot.getVersion(), ownerId);
        }

        CasPutMode mode = context.getOperationType() == ConsistencyOperationType.READ_LOAD
                ? CasPutMode.READ_LOAD
                : CasPutMode.WRITE_UPDATE;
        if (mode == CasPutMode.READ_LOAD && READ_DURING_WRITE_OWNER.equals(context.getOwnerId())) {
            return PutPlan.finished(new CacheResult(CacheResultCode.FAIL, "write in progress"));
        }
        if (mode == CasPutMode.WRITE_UPDATE && context.isWriteStartedWithActiveMarker()) {
            boolean success = redisExecutor.deleteAndEndWrite(cacheKey, writeMarkerKey, context.getOwnerId(),
                    nowMillis(), writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis());
            if (success) {
                context.markWriteMarkerCleared();
            }
            return PutPlan.finished(success ? new CacheResult(CacheResultCode.FAIL, "concurrent write in progress")
                    : CacheResult.FAIL_WITHOUT_MSG);
        }
        return PutPlan.context(context.getVersion(), context.getOwnerId(), mode);
    }

    private CacheResult failClosedCacheUpdatePut(K key, long versionTtlMillis) {
        logger.error("@CacheUpdate final PUT lost WRITE_UPDATE context or key mismatched; invalidate instead of direct put, key={}",
                key);
        try {
            redisExecutor.invalidate(cache.cacheKey(key), cache.versionKey(key), cache.writeMarkerKey(key),
                    versionTtlMillis, nowMillis(), writeMarkerTimeoutMillis(), writeMarkerKeyTtlMillis());
            clearPendingReadLoad(key);
            return new CacheResult(CacheResultCode.FAIL, "@CacheUpdate final PUT lost WRITE_UPDATE context");
        } catch (Exception e) {
            return new CacheResult(e);
        }
    }

    private VersionContext pushPendingReadLoadIfApplicable(K key) {
        if (!ReadLoadContext.isActive()) {
            clearPendingReadLoad(key);
            return null;
        }
        VersionContext pending = PENDING_READ_LOAD.get().remove(key);
        cleanupPendingIfEmpty();
        if (pending == null || ConsistencyCacheContext.peek(key) != null) {
            return null;
        }
        return ConsistencyCacheContext.push(key, pending.getVersion(), pending.getOperationType(), pending.getOwnerId());
    }

    private static void cleanupPendingIfEmpty() {
        if (PENDING_READ_LOAD.get().isEmpty()) {
            PENDING_READ_LOAD.remove();
        }
    }

    private static boolean conditionMatches(CacheInvokeContext context, CacheUpdateAnnoConfig update) {
        String condition = update.getCondition();
        try {
            if (update.getConditionEvaluator() == null) {
                if (CacheConsts.isUndefined(condition)) {
                    update.setConditionEvaluator(ignored -> true);
                } else {
                    ExpressionEvaluator evaluator = new ExpressionEvaluator(condition, update.getDefineMethod());
                    update.setConditionEvaluator(o -> (Boolean) evaluator.apply(o));
                }
            }
            return Boolean.TRUE.equals(update.getConditionEvaluator().apply(context));
        } catch (Exception e) {
            logger.error("error occurs when eval condition \"{}\" in {}:{}", condition, context.getMethod(),
                    e.getMessage(), e);
            return false;
        }
    }

    @SuppressWarnings("unchecked")
    private static ConsistentRedisCache<Object, Object> unwrapConsistentRedisCache(Cache<?, ?> cache) {
        Cache<?, ?> current = cache;
        while (current instanceof ProxyCache) {
            current = ((ProxyCache<?, ?>) current).getTargetCache();
        }
        if (current instanceof ConsistentRedisCache) {
            return (ConsistentRedisCache<Object, Object>) current;
        }
        return null;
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

    private static boolean containsResultReference(String expression) {
        return expression != null && expression.contains("#result");
    }

    private static Iterable<?> keys(CacheInvokeContext context, CacheUpdateAnnoConfig update) {
        Object key = evalKey(context, update);
        if (key == null) {
            return Collections.emptyList();
        }
        if (!update.isMulti()) {
            return Collections.singletonList(key);
        }
        Iterable<?> iterable = toIterable(key);
        if (iterable == null) {
            logger.error("jetcache @CacheUpdate key is not instance of Iterable or array: {}",
                    update.getDefineMethod());
            return Collections.emptyList();
        }
        return iterable;
    }

    private static Object evalKey(CacheInvokeContext context, CacheUpdateAnnoConfig update) {
        String key = update.getKey();
        try {
            if (update.getKeyEvaluator() == null) {
                if (CacheConsts.isUndefined(key)) {
                    update.setKeyEvaluator(o -> {
                        CacheInvokeContext c = (CacheInvokeContext) o;
                        return c.getArgs() == null || c.getArgs().length == 0 ? NULL_KEY : c.getArgs();
                    });
                } else {
                    ExpressionEvaluator evaluator = new ExpressionEvaluator(key, update.getDefineMethod());
                    update.setKeyEvaluator(evaluator::apply);
                }
            }
            return update.getKeyEvaluator().apply(context);
        } catch (Exception e) {
            logger.error("error occurs when eval key \"{}\" in {}:{}", key, context.getMethod(), e.getMessage(), e);
            return null;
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
