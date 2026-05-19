package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.beans.factory.support.BeanDefinitionRegistryPostProcessor;
import org.springframework.beans.factory.support.RootBeanDefinition;

public class ConsistencyJetCacheAdvisorPostProcessorRegistrar implements BeanDefinitionRegistryPostProcessor {

    static final String BEAN_NAME = "consistencyJetCacheAdvisorPostProcessor";

    @Override
    public void postProcessBeanDefinitionRegistry(BeanDefinitionRegistry registry) throws BeansException {
        if (!registry.containsBeanDefinition(BEAN_NAME)) {
            registry.registerBeanDefinition(BEAN_NAME,
                    new RootBeanDefinition(ConsistencyJetCacheAdvisorPostProcessor.class));
        }
    }

    @Override
    public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) throws BeansException {
    }
}
