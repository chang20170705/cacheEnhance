package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.alicp.jetcache.anno.aop.CacheAdvisor;
import org.aopalliance.aop.Advice;
import org.aopalliance.intercept.MethodInterceptor;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.PriorityOrdered;
import org.springframework.transaction.interceptor.BeanFactoryTransactionAttributeSourceAdvisor;
import org.springframework.transaction.interceptor.TransactionInterceptor;

public class ConsistencyJetCacheAdvisorPostProcessor
        implements BeanPostProcessor, BeanFactoryAware, PriorityOrdered {

    private BeanFactory beanFactory;

    @Override
    public void setBeanFactory(BeanFactory beanFactory) throws BeansException {
        this.beanFactory = beanFactory;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        if (bean instanceof BeanFactoryTransactionAttributeSourceAdvisor) {
            BeanFactoryTransactionAttributeSourceAdvisor transaction =
                    (BeanFactoryTransactionAttributeSourceAdvisor) bean;
            Advice advice = transaction.getAdvice();
            if (advice instanceof TransactionInterceptor) {
                transaction.setAdvice(new CacheTransactionInterceptor((TransactionInterceptor) advice));
            }
            return bean;
        }
        if (!(bean instanceof CacheAdvisor)) {
            return bean;
        }
        CacheAdvisor advisor = (CacheAdvisor) bean;
        if (!(advisor.getAdvice() instanceof MethodInterceptor)
                || advisor.getAdvice() instanceof ConsistencyJetCacheMethodInterceptor) {
            return bean;
        }
        advisor.setAdvice(new ConsistencyJetCacheMethodInterceptor((MethodInterceptor) advisor.getAdvice(),
                beanFactory));
        return bean;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }
}
