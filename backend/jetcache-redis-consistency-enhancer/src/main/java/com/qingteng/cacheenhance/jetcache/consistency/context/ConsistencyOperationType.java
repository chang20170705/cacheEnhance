package com.qingteng.cacheenhance.jetcache.consistency.context;

/**
 * Describes why a cache write is being attempted.
 */
public enum ConsistencyOperationType {
    READ_LOAD,
    WRITE_UPDATE
}
