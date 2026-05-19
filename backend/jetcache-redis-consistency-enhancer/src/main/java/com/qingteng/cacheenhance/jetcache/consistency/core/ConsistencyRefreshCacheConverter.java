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
        return context.getQuickConfig().getRefreshPolicy() != null
                && !context.isRefreshHandled()
                && ConsistencyCacheUtils.containsConsistentRedisCache(cache);
    }

    @Override
    public Cache<?, ?> convert(CacheConvertContext context, Cache<?, ?> cache) {
        context.markRefreshHandled();
        return new ConsistencyRefreshCache<>(cache);
    }
}
