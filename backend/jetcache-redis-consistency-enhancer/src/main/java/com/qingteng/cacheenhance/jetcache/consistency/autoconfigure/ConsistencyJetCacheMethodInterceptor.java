// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.anno.aop.CachePointcut;
import com.alicp.jetcache.anno.method.CacheInvokeConfig;
import com.alicp.jetcache.anno.method.CacheInvokeContext;
import com.alicp.jetcache.anno.support.ConfigMap;
import com.alicp.jetcache.anno.support.ConfigProvider;
import com.alicp.jetcache.anno.support.GlobalCacheConfig;
import com.qingteng.cacheenhance.jetcache.consistency.context.CacheWriteTransaction;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyCacheOperationService;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.BeanFactory;

import java.lang.reflect.Method;

public class ConsistencyJetCacheMethodInterceptor implements MethodInterceptor {

    private final MethodInterceptor delegate;
    private final BeanFactory beanFactory;

    private ConfigMap cacheConfigMap;
    private ConfigProvider configProvider;
    private GlobalCacheConfig globalCacheConfig;
    private CacheManager cacheManager;

    public ConsistencyJetCacheMethodInterceptor(MethodInterceptor delegate, BeanFactory beanFactory) {
        this.delegate = delegate;
        this.beanFactory = beanFactory;
    }

    /**
     * Observes transaction suspension during update and invalidation advice.
     *
     * <p>The wrapper opens write scopes before the original JetCache advice invokes the business
     * method, so later JetCache final PUT can consume the same version/owner context.</p>
     */
    @Override
    public Object invoke(MethodInvocation invocation) throws Throwable {
        CacheInvokeContext context = createWriteContext(invocation);
        if (context == null) {
            return delegate.invoke(invocation);
        }
        try (CacheWriteTransaction transaction = CacheWriteTransaction.observe(invocation)) {
            ConsistencyCacheOperationService.UpdateInvocation updateInvocation =
                    ConsistencyCacheOperationService.beginCacheUpdate(context);
            boolean returned = false;
            try {
                Object result = delegate.invoke(invocation);
                returned = true;
                return result;
            } catch (Throwable failure) {
                // JetCache only runs @CacheInvalidate on a normal return. The database
                // can already be committed even though the transaction advice threw.
                ConsistencyCacheOperationService.invalidateOnFailure(context);
                throw failure;
            } finally {
                ConsistencyCacheOperationService.endCacheUpdate(updateInvocation,
                        transaction.needsInvalidation(returned));
            }
        }
    }

    private CacheInvokeContext createWriteContext(MethodInvocation invocation) {
        if (!methodCacheEnabled()) {
            return null;
        }
        Method method = invocation.getMethod();
        Object target = invocation.getThis();
        if (target == null) {
            return null;
        }
        Method specificMethod = AopUtils.getMostSpecificMethod(method, target.getClass());
        Method configMethod = specificMethod;
        CacheInvokeConfig config = findConfig(configMethod, target.getClass());
        if (config == null && specificMethod != method) {
            configMethod = method;
            config = findConfig(configMethod, target.getClass());
        }
        if (config == null || config == CacheInvokeConfig.getNoCacheInvokeConfigInstance()
                || (config.getUpdateAnnoConfig() == null
                && (config.getInvalidateAnnoConfigs() == null || config.getInvalidateAnnoConfigs().isEmpty()))) {
            return null;
        }
        CacheInvokeContext context = configProvider().newContext(cacheManager()).createCacheInvokeContext(cacheConfigMap());
        context.setTargetObject(target);
        context.setMethod(configMethod);
        context.setArgs(invocation.getArguments());
        context.setCacheInvokeConfig(config);
        context.setHiddenPackages(globalCacheConfig().getHiddenPackages());
        return context;
    }

    private CacheInvokeConfig findConfig(Method method, Class<?> targetClass) {
        CacheInvokeConfig config = cacheConfigMap().getByMethodInfo(CachePointcut.getKey(method, targetClass));
        if (config != null) {
            return config;
        }
        Class<?> declaringClass = method.getDeclaringClass();
        if (declaringClass != targetClass) {
            return cacheConfigMap().getByMethodInfo(CachePointcut.getKey(method, declaringClass));
        }
        return null;
    }

    private boolean methodCacheEnabled() {
        GlobalCacheConfig config = globalCacheConfig();
        return config != null && config.isEnableMethodCache();
    }

    private ConfigMap cacheConfigMap() {
        if (cacheConfigMap == null) {
            cacheConfigMap = beanFactory.getBean(ConfigMap.class);
        }
        return cacheConfigMap;
    }

    private ConfigProvider configProvider() {
        if (configProvider == null) {
            configProvider = beanFactory.getBean(ConfigProvider.class);
        }
        return configProvider;
    }

    private GlobalCacheConfig globalCacheConfig() {
        if (globalCacheConfig == null) {
            globalCacheConfig = configProvider().getGlobalCacheConfig();
        }
        return globalCacheConfig;
    }

    private CacheManager cacheManager() {
        if (cacheManager == null) {
            cacheManager = beanFactory.getBean(CacheManager.class);
        }
        return cacheManager;
    }
}
