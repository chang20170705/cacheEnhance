package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.alicp.jetcache.Cache;
import com.qingteng.cacheenhance.jetcache.core.CacheConvertContext;
import com.qingteng.cacheenhance.jetcache.core.JetCacheEnhancerCacheConverter;

public class ConsistencyComputeIfAbsentCacheConverter implements JetCacheEnhancerCacheConverter {

    @Override
    public int getOrder() {
        return 1000;
    }

    @Override
    public boolean supports(CacheConvertContext context, Cache<?, ?> cache) {
        return ConsistencyCacheUtils.containsConsistentRedisCache(cache)
                && !ConsistencyCacheUtils.containsComputeIfAbsentProxy(cache);
    }

    @Override
    public Cache<?, ?> convert(CacheConvertContext context, Cache<?, ?> cache) {
        return new ConsistencyComputeIfAbsentCache<>(cache);
    }
}
