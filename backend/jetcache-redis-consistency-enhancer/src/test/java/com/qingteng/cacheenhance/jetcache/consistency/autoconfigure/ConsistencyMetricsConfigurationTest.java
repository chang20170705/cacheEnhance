package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;

class ConsistencyMetricsConfigurationTest {
    @Test
    void absentOrAmbiguousRegistriesDoNotCauseStartupErrors() {
        for (int count : new int[]{0, 2}) {
            try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
                for (int i = 0; i < count; i++) {
                    context.registerBean("registry" + i, SimpleMeterRegistry.class, () -> new SimpleMeterRegistry());
                }
                context.register(ConsistencyMetricsConfiguration.class);
                context.refresh();
                assertSame(ConsistencyMetrics.NONE, context.getBean(ConsistencyMetrics.class));
            }
        }
    }

    @Test
    void anIncompatibleExistingMeterDoesNotPreventStartup() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.registerBean(SimpleMeterRegistry.class, () -> {
                SimpleMeterRegistry registry = new SimpleMeterRegistry();
                registry.timer("cache.consistency.cas.conflict");
                return registry;
            });
            context.register(ConsistencyMetricsConfiguration.class);
            context.refresh();
            assertSame(ConsistencyMetrics.NONE, context.getBean(ConsistencyMetrics.class));
        }
    }

    @Test
    void switchDisablesAutomaticRegistration() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("settings",
                    Collections.singletonMap("cacheenhance.metrics.enabled", false)));
            context.registerBean(SimpleMeterRegistry.class, () -> new SimpleMeterRegistry());
            context.register(ConsistencyMetricsConfiguration.class);
            context.refresh();
            assertTrue(context.getBeansOfType(ConsistencyMetrics.class).isEmpty());
            assertTrue(context.getBean(SimpleMeterRegistry.class).getMeters().isEmpty());
        }
    }
}
