package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.alicp.jetcache.anno.aop.CacheAdvisor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;

public class ConsistencyJetCacheAdvisorVerifier implements SmartInitializingSingleton {

    private final ObjectProvider<CacheAdvisor> cacheAdvisors;

    public ConsistencyJetCacheAdvisorVerifier(ObjectProvider<CacheAdvisor> cacheAdvisors) {
        this.cacheAdvisors = cacheAdvisors;
    }

    @Override
    public void afterSingletonsInstantiated() {
        for (CacheAdvisor advisor : cacheAdvisors) {
            if (!(advisor.getAdvice() instanceof ConsistencyJetCacheMethodInterceptor)) {
                throw new IllegalStateException("JetCache CacheAdvisor advice is not wrapped by redis.consistency; "
                        + "@CacheUpdate cannot safely mark write before invoking method");
            }
        }
    }
}
