package com.qingteng.cacheenhance.jetcache.core;

import com.alicp.jetcache.Cache;

public interface JetCacheEnhancerCacheConverter {

    default int getOrder() {
        return 0;
    }

    default CacheConvertPhase phase() {
        return CacheConvertPhase.AFTER_STANDARD_WRAPPERS;
    }

    boolean supports(CacheConvertContext context, Cache<?, ?> cache);

    Cache<?, ?> convert(CacheConvertContext context, Cache<?, ?> cache);
}
