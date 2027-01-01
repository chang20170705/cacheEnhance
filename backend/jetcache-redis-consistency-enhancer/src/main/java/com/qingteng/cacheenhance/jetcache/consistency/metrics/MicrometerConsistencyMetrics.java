package com.qingteng.cacheenhance.jetcache.consistency.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import java.util.EnumMap;

/** One counter per protocol event, shared across keys and cache areas in this registry. */
public final class MicrometerConsistencyMetrics implements ConsistencyMetrics {
    private final EnumMap<Event, Counter> counters = new EnumMap<>(Event.class);

    public MicrometerConsistencyMetrics(MeterRegistry registry) {
        for (Event event : Event.values()) {
            counters.put(event, registry.counter(event.meterName()));
        }
    }

    @Override
    public void increment(Event event, long amount) {
        counters.get(event).increment(amount);
    }
}
