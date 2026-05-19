package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.alicp.jetcache.CacheConfigException;
import com.alicp.jetcache.anno.CacheUpdate;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Method;

public class ConsistencyCacheUpdateAnnotationValidator implements SmartInitializingSingleton, ApplicationContextAware {

    private ApplicationContext applicationContext;

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.applicationContext = applicationContext;
    }

    @Override
    public void afterSingletonsInstantiated() {
        String[] beanNames = applicationContext.getBeanNamesForType(Object.class, false, false);
        for (String beanName : beanNames) {
            Class<?> beanType = applicationContext.getType(beanName);
            if (beanType == null) {
                continue;
            }
            validateClass(ClassUtils.getUserClass(beanType));
        }
    }

    private void validateClass(Class<?> beanType) {
        ReflectionUtils.doWithMethods(beanType, method -> {
            CacheUpdate cacheUpdate = AnnotatedElementUtils.findMergedAnnotation(method, CacheUpdate.class);
            if (cacheUpdate == null) {
                return;
            }
            if (containsResultReference(cacheUpdate.key()) || containsResultReference(cacheUpdate.condition())) {
                throw new CacheConfigException("@CacheUpdate key/condition must not reference #result because redis.consistency needs to mark the write key before invoking method: "
                        + method);
            }
        }, ReflectionUtils.USER_DECLARED_METHODS);
    }

    private static boolean containsResultReference(String expression) {
        return expression != null && expression.contains("#result");
    }
}
