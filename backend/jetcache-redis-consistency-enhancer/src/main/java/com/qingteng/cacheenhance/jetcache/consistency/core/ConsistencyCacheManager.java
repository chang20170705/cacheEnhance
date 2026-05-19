package com.qingteng.cacheenhance.jetcache.consistency.core;

import com.qingteng.cacheenhance.jetcache.core.JetCacheEnhancerCacheConverter;
import com.qingteng.cacheenhance.jetcache.core.JetCacheEnhancerCacheManager;

import java.util.List;

public class ConsistencyCacheManager extends JetCacheEnhancerCacheManager {

    public ConsistencyCacheManager() {
    }

    public ConsistencyCacheManager(List<JetCacheEnhancerCacheConverter> cacheConverters) {
        super(cacheConverters);
    }
}
