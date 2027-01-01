package com.qingteng.cacheenhance.jetcache.consistency.metrics;

import org.slf4j.LoggerFactory;

/** Optional, low-cardinality observer. Implementations must be thread-safe and non-blocking. */
@FunctionalInterface
public interface ConsistencyMetrics {
    ConsistencyMetrics NONE = (event, amount) -> {};

    enum Event {
        CAS_CONFLICT("cas.conflict"),
        FILL_REJECTED("fill.rejected"),
        WRITE_OVERLAP("write.overlap"),
        INVALIDATE_RETRY("invalidate.retry"),
        INVALIDATE_FAILURE("invalidate.failure"),
        LOAD_WAIT("load.wait"),
        MARKER_EXPIRED("marker.expired");

        private final String name;

        Event(String suffix) {
            name = "cache.consistency." + suffix;
        }

        public String meterName() {
            return name;
        }
    }

    void increment(Event event, long amount);

    /** An observer failure must never change the outcome of a cache operation. */
    static void record(ConsistencyMetrics observer, Event event, long amount) {
        if (observer == NONE || amount <= 0) return;
        try {
            observer.increment(event, amount);
        } catch (RuntimeException failure) {
            LoggerFactory.getLogger(ConsistencyMetrics.class).debug("Failed to record {}", event, failure);
        }
    }
}
