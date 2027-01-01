package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics;
import com.qingteng.cacheenhance.jetcache.consistency.metrics.MicrometerConsistencyMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Kept in a separate configuration so the adapter is never linked without Micrometer. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
@ConditionalOnProperty(prefix = "cacheenhance.metrics", name = "enabled", matchIfMissing = true)
class ConsistencyMetricsConfiguration {
    @Bean
    @ConditionalOnMissingBean(ConsistencyMetrics.class)
    ConsistencyMetrics consistencyMetrics(ObjectProvider<MeterRegistry> registries) {
        MeterRegistry registry = registries.getIfUnique();
        if (registry == null) return ConsistencyMetrics.NONE;
        try {
            return new MicrometerConsistencyMetrics(registry);
        } catch (RuntimeException conflict) {
            LoggerFactory.getLogger(ConsistencyMetricsConfiguration.class)
                    .warn("Consistency metrics are disabled because registration failed", conflict);
            return ConsistencyMetrics.NONE;
        }
    }
}
