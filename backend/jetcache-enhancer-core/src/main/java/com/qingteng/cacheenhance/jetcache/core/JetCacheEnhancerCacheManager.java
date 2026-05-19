package com.qingteng.cacheenhance.jetcache.core;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheConfigException;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.LoadingCache;
import com.alicp.jetcache.MultiLevelCacheBuilder;
import com.alicp.jetcache.RefreshCache;
import com.alicp.jetcache.SimpleCacheManager;
import com.alicp.jetcache.anno.CacheType;
import com.alicp.jetcache.template.CacheBuilderTemplate;
import com.alicp.jetcache.template.CacheMonitorInstaller;
import com.alicp.jetcache.template.QuickConfig;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class JetCacheEnhancerCacheManager extends SimpleCacheManager implements CacheManager {

    private static final boolean DEFAULT_CACHE_NULL_VALUE = false;
    private static final Method SIMPLE_BUILD_REMOTE = simpleCacheManagerMethod("buildRemote");
    private static final Method SIMPLE_BUILD_LOCAL = simpleCacheManagerMethod("buildLocal");

    private final ConcurrentHashMap<String, Object> creationLocks = new ConcurrentHashMap<>();
    private List<JetCacheEnhancerCacheConverter> cacheConverters = new ArrayList<>();

    public JetCacheEnhancerCacheManager() {
    }

    public JetCacheEnhancerCacheManager(List<JetCacheEnhancerCacheConverter> cacheConverters) {
        setCacheConverters(cacheConverters);
    }

    public void setCacheConverters(List<JetCacheEnhancerCacheConverter> cacheConverters) {
        List<JetCacheEnhancerCacheConverter> sorted = new ArrayList<>();
        if (cacheConverters != null) {
            sorted.addAll(cacheConverters);
        }
        sorted.sort(Comparator.comparingInt(JetCacheEnhancerCacheConverter::getOrder));
        this.cacheConverters = sorted;
    }

    @Override
    public <K, V> Cache<K, V> getOrCreateCache(QuickConfig config) {
        if (getCacheBuilderTemplate() == null) {
            throw new IllegalStateException("cacheBuilderTemplate not set");
        }
        Objects.requireNonNull(config.getArea());
        Objects.requireNonNull(config.getName());
        Cache cache = getCache(config.getArea(), config.getName());
        if (cache != null) {
            return cache;
        }
        String lockKey = config.getArea() + '\0' + config.getName();
        Object lock = creationLocks.computeIfAbsent(lockKey, ignored -> new Object());
        synchronized (lock) {
            try {
                cache = getCache(config.getArea(), config.getName());
                if (cache == null) {
                    cache = create(config);
                    putCache(config.getArea(), config.getName(), cache);
                }
                return cache;
            } finally {
                creationLocks.remove(lockKey, lock);
            }
        }
    }

    private Cache create(QuickConfig config) {
        CacheBuilderTemplate cacheBuilderTemplate = getCacheBuilderTemplate();
        Cache cache;
        if (config.getCacheType() == null || config.getCacheType() == CacheType.REMOTE) {
            cache = buildRemote(config);
        } else if (config.getCacheType() == CacheType.LOCAL) {
            cache = buildLocal(config);
        } else {
            Cache local = buildLocal(config);
            Cache remote = buildRemote(config);
            boolean useExpireOfSubCache = config.getLocalExpire() != null;
            cache = MultiLevelCacheBuilder.createMultiLevelCacheBuilder()
                    .expireAfterWrite(remote.config().getExpireAfterWriteInMillis(), TimeUnit.MILLISECONDS)
                    .addCache(local, remote)
                    .useExpireOfSubCache(useExpireOfSubCache)
                    .cacheNullValue(config.getCacheNullValue() != null
                            ? config.getCacheNullValue() : DEFAULT_CACHE_NULL_VALUE)
                    .buildCache();
        }

        CacheConvertContext context = new CacheConvertContext(config);
        cache = applyConverters(CacheConvertPhase.BEFORE_STANDARD_WRAPPERS, context, cache);

        if (config.getRefreshPolicy() != null && !context.isRefreshHandled()) {
            cache = new RefreshCache<>(cache);
            context.markRefreshHandled();
        } else if (config.getLoader() != null && !context.isLoadingHandled()) {
            cache = new LoadingCache<>(cache);
            context.markLoadingHandled();
        }
        cache.config().setRefreshPolicy(config.getRefreshPolicy());
        cache.config().setLoader(config.getLoader());

        cache = applyConverters(CacheConvertPhase.AFTER_STANDARD_WRAPPERS, context, cache);

        boolean protect = config.getPenetrationProtect() != null ? config.getPenetrationProtect()
                : cacheBuilderTemplate.isPenetrationProtect();
        cache.config().setCachePenetrationProtect(protect);
        cache.config().setPenetrationProtectTimeout(config.getPenetrationProtectTimeout());

        for (CacheMonitorInstaller installer : cacheBuilderTemplate.getCacheMonitorInstallers()) {
            installer.addMonitors(this, cache, config);
        }
        return cache;
    }

    private Cache applyConverters(CacheConvertPhase phase, CacheConvertContext context, Cache cache) {
        Cache current = cache;
        for (JetCacheEnhancerCacheConverter converter : cacheConverters) {
            if (converter.phase() == phase && converter.supports(context, current)) {
                current = converter.convert(context, current);
            }
        }
        return current;
    }

    private Cache buildRemote(QuickConfig config) {
        return invokeSimpleBuild(SIMPLE_BUILD_REMOTE, config);
    }

    private Cache buildLocal(QuickConfig config) {
        return invokeSimpleBuild(SIMPLE_BUILD_LOCAL, config);
    }

    private Cache invokeSimpleBuild(Method method, QuickConfig config) {
        try {
            return (Cache) method.invoke(this, config);
        } catch (InvocationTargetException e) {
            Throwable target = e.getTargetException();
            if (target instanceof RuntimeException) {
                throw (RuntimeException) target;
            }
            if (target instanceof Error) {
                throw (Error) target;
            }
            throw new CacheConfigException("failed to invoke JetCache SimpleCacheManager." + method.getName(), target);
        } catch (IllegalAccessException e) {
            throw new CacheConfigException("failed to access JetCache SimpleCacheManager." + method.getName(), e);
        }
    }

    private static Method simpleCacheManagerMethod(String name) {
        try {
            Method method = SimpleCacheManager.class.getDeclaredMethod(name, QuickConfig.class);
            method.setAccessible(true);
            return method;
        } catch (NoSuchMethodException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
