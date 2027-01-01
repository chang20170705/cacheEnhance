// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.CacheValueHolder;
import com.alicp.jetcache.MultiGetResult;
import com.alicp.jetcache.external.AbstractExternalCache;
import com.alicp.jetcache.redis.lettuce.LettuceConnectionManager;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;
import com.qingteng.cacheenhance.jetcache.redis.lettuce.LettuceJetCacheEnhancerRedisService;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * JetCache remote cache adapter for the redis.consistency type.
 *
 * <p>The class maps JetCache entry points to {@link ConsistencyCacheOperationService}. It is
 * intentionally thin: version/writeMarker protocol decisions live in the operation service and
 * Redis script execution lives in {@link ConsistencyRedisExecutor}.</p>
 */
public class ConsistentRedisCache<K, V> extends AbstractExternalCache<K, V> {

    // Multiple decorators of this cache must coordinate on the same local map.
    final LocalLoadCoordinator loads;
    private final ConsistencyRedisCacheConfig<K, V> config;
    private final ConsistencyCacheOperationService<K, V> operationService;

    public ConsistentRedisCache(ConsistencyRedisCacheConfig<K, V> config) {
        this(config, newDefaultExecutor(config));
    }

    public ConsistentRedisCache(ConsistencyRedisCacheConfig<K, V> config, ConsistencyRedisExecutor redisExecutor) {
        super(config);
        this.config = Objects.requireNonNull(config, "config");
        Objects.requireNonNull(redisExecutor, "redisExecutor");
        if (config.getValueEncoder() == null || config.getValueDecoder() == null) {
            throw new IllegalArgumentException("valueEncoder and valueDecoder are required");
        }
        config.validateConsistencyConfig();
        this.loads = new LocalLoadCoordinator(config.getMetrics());
        this.operationService = new ConsistencyCacheOperationService<>(this, config, redisExecutor);
    }

    @Override
    public <T> T unwrap(Class<T> clazz) {
        if (clazz.isInstance(operationService.getRedisExecutor())) {
            return clazz.cast(operationService.getRedisExecutor());
        }
        if (clazz.isInstance(operationService)) {
            return clazz.cast(operationService);
        }
        throw new IllegalArgumentException(clazz.getName());
    }

    /**
     * Explicit test hook for wrapping the Redis script executor in deterministic timing tests.
     */
    public void replaceRedisExecutor(ConsistencyRedisExecutor redisExecutor) {
        this.operationService.replaceRedisExecutor(Objects.requireNonNull(redisExecutor, "redisExecutor"));
    }

    @Override
    public ConsistencyRedisCacheConfig<K, V> config() {
        return config;
    }

    @Override
    protected CacheGetResult<V> do_GET(K key) {
        try {
            byte[] raw = operationService.getRaw(key);
            if (raw == null) {
                operationService.prepareReadLoadIfNeeded(key);
                return CacheGetResult.NOT_EXISTS_WITHOUT_MSG;
            }
            @SuppressWarnings("unchecked")
            CacheValueHolder<V> holder = (CacheValueHolder<V>) config.getValueDecoder().apply(raw);
            if (holder.getExpireTime() < System.currentTimeMillis()) {
                operationService.prepareReadLoadIfNeeded(key);
                return CacheGetResult.EXPIRED_WITHOUT_MSG;
            }
            return new CacheGetResult<>(CacheResultCode.SUCCESS, null, holder);
        } catch (Exception e) {
            ReadLoadContext.putIfAbsent(this, key, null);
            return new CacheGetResult<>(e);
        }
    }

    @Override
    protected MultiGetResult<K, V> do_GET_ALL(Set<? extends K> keys) {
        if (keys == null || keys.isEmpty()) {
            return new MultiGetResult<>(CacheResultCode.SUCCESS, null, Collections.emptyMap());
        }
        Map<K, CacheGetResult<V>> result = new HashMap<>();
        boolean allSuccess = true;
        for (K key : keys) {
            CacheGetResult<V> one = GET(key);
            result.put(key, one);
            if (!one.isSuccess() && one.getResultCode() != CacheResultCode.NOT_EXISTS) {
                allSuccess = false;
            }
        }
        return new MultiGetResult<>(allSuccess ? CacheResultCode.SUCCESS : CacheResultCode.PART_SUCCESS, null, result);
    }

    @Override
    protected CacheResult do_PUT(K key, V value, long expireAfterWrite, TimeUnit timeUnit) {
        return operationService.put(key, value, expireAfterWrite, timeUnit);
    }

    @Override
    protected CacheResult do_PUT_ALL(Map<? extends K, ? extends V> map, long expireAfterWrite, TimeUnit timeUnit) {
        if (map == null || map.isEmpty()) {
            return CacheResult.SUCCESS_WITHOUT_MSG;
        }
        boolean allSuccess = true;
        for (Map.Entry<? extends K, ? extends V> entry : map.entrySet()) {
            allSuccess &= PUT(entry.getKey(), entry.getValue(), expireAfterWrite, timeUnit).isSuccess();
        }
        return allSuccess ? CacheResult.SUCCESS_WITHOUT_MSG : CacheResult.PART_SUCCESS_WITHOUT_MSG;
    }

    @Override
    protected CacheResult do_REMOVE(K key) {
        return operationService.remove(key);
    }

    CacheResult invalidateOnFailure(K key) {
        return operationService.remove(key, true);
    }

    @Override
    protected CacheResult do_REMOVE_ALL(Set<? extends K> keys) {
        if (keys == null || keys.isEmpty()) {
            return CacheResult.SUCCESS_WITHOUT_MSG;
        }
        boolean allSuccess = true;
        for (K key : keys) {
            allSuccess &= REMOVE(key).isSuccess();
        }
        return allSuccess ? CacheResult.SUCCESS_WITHOUT_MSG : CacheResult.PART_SUCCESS_WITHOUT_MSG;
    }

    @Override
    protected CacheResult do_PUT_IF_ABSENT(K key, V value, long expireAfterWrite, TimeUnit timeUnit) {
        return operationService.putIfAbsent(key, value, expireAfterWrite, timeUnit);
    }

    public VersionContext beginWriteUpdate(K key, long expireAfterWrite, TimeUnit timeUnit) {
        return operationService.beginWriteUpdate(key, expireAfterWrite, timeUnit);
    }

    public void endWriteUpdate(VersionContext context) {
        operationService.endWriteUpdate(context);
    }

    public byte[] cacheKey(K key) {
        try {
            byte[] physical = buildKey(key);
            VersionKeyGenerator.validateCacheKey(physical, config);
            return physical;
        } catch (Exception e) {
            throw new IllegalArgumentException("failed to build redis cache key: " + key, e);
        }
    }

    public byte[] versionKey(K key) {
        return VersionKeyGenerator.versionKey(cacheKey(key), config.getVersionKeyPrefix());
    }

    public byte[] writeMarkerKey(K key) {
        return VersionKeyGenerator.markerKey(cacheKey(key), config.getWriteMarkerKeyPrefix());
    }

    private static <K, V> ConsistencyRedisExecutor newDefaultExecutor(ConsistencyRedisCacheConfig<K, V> config) {
        if (config.getRedisExecutor() != null) {
            return config.getRedisExecutor();
        }
        if (config.getRedisService() != null) {
            return new LettuceConsistencyRedisExecutor(config.getRedisService(), config.getMetrics());
        }
        if (config.getRedisClient() != null) {
            LettuceConnectionManager manager = config.getConnectionManager();
            if (manager == null) {
                manager = LettuceConnectionManager.defaultManager();
            }
            return new LettuceConsistencyRedisExecutor(
                    new LettuceJetCacheEnhancerRedisService(manager.commands(config.getRedisClient())), config.getMetrics());
        }
        throw new IllegalArgumentException("lettuce redisClient is required");
    }
}
