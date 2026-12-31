package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.qingteng.cacheenhance.jetcache.core.CacheConvertContext;
import com.qingteng.cacheenhance.jetcache.core.CacheConvertPhase;
import com.qingteng.cacheenhance.jetcache.core.JetCacheEnhancerCacheConverter;

public class ConsistencyRefreshCacheConverter implements JetCacheEnhancerCacheConverter {

    @Override
    public CacheConvertPhase phase() {
        return CacheConvertPhase.BEFORE_STANDARD_WRAPPERS;
    }

    @Override
    public boolean supports(CacheConvertContext context, Cache<?, ?> cache) {
        return (context.getQuickConfig().getRefreshPolicy() != null || context.getQuickConfig().getLoader() != null)
                && !context.isRefreshHandled()
                && ConsistencyCacheUtils.containsConsistentRedisCache(cache);
    }

    @Override
    public Cache<?, ?> convert(CacheConvertContext context, Cache<?, ?> cache) {
        // The public builder already protects standalone caches. Move its outer
        // decorator outside the manager's loading/refresh wrappers in the AFTER phase.
        if (cache instanceof ConsistencyComputeIfAbsentCache) {
            cache = ((ConsistencyComputeIfAbsentCache<?, ?>) cache).getTargetCache();
        }
        if (context.getQuickConfig().getRefreshPolicy() == null) {
            return cache;
        }
        context.markRefreshHandled();
        context.markLoadingHandled();
        return new ConsistencyRefreshCache<>(cache);
    }
}
