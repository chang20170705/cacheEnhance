// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.redis;

/**
 * Low-level Redis script boundary for redis.consistency.
 *
 * <p>Implementations execute atomic Redis operations only. They must not inspect JetCache
 * annotations or ThreadLocal context; protocol orchestration belongs to
 * {@code ConsistencyCacheOperationService}.</p>
 */
public interface ConsistencyRedisExecutor {

    byte[] get(byte[] cacheKey);

    long readVersion(byte[] versionKey, long versionTtlMillis);

    ReadSnapshot readSnapshot(byte[] versionKey,
                              byte[] writeMarkerKey,
                              long versionTtlMillis,
                              long nowMillis,
                              long writeMarkerTimeoutMillis,
                              long writeMarkerKeyTtlMillis);

    boolean hasActiveWrite(byte[] writeMarkerKey,
                           long nowMillis,
                           long writeMarkerTimeoutMillis,
                           long writeMarkerKeyTtlMillis);

    long incrVersion(byte[] versionKey, long versionTtlMillis);

    WriteSnapshot beginWrite(byte[] versionKey,
                             byte[] writeMarkerKey,
                             String ownerId,
                             long nowMillis,
                             long writeMarkerTimeoutMillis,
                             long writeMarkerKeyTtlMillis,
                             long versionTtlMillis);

    CasPutOutcome casPut(byte[] cacheKey,
                         byte[] versionKey,
                         byte[] writeMarkerKey,
                         long expectedVersion,
                         String ownerId,
                         byte[] value,
                         long cacheTtlMillis,
                         long versionTtlMillis,
                         long nowMillis,
                         long writeMarkerTimeoutMillis,
                         long writeMarkerKeyTtlMillis,
                         CasPutMode mode);

    boolean endWrite(byte[] writeMarkerKey,
                     String ownerId,
                     long nowMillis,
                     long writeMarkerTimeoutMillis,
                     long writeMarkerKeyTtlMillis);

    boolean deleteAndEndWrite(byte[] cacheKey,
                              byte[] writeMarkerKey,
                              String ownerId,
                              long nowMillis,
                              long writeMarkerTimeoutMillis,
                              long writeMarkerKeyTtlMillis);

    /**
     * Discards an untrusted update and invalidates reads started before the commit, even
     * when the owner's marker expired. Older executors keep the marker until invalidation
     * completes. Redis implementations can perform both steps in one script.
     */
    default boolean invalidateAndEndWrite(byte[] cacheKey,
                                          byte[] versionKey,
                                          byte[] writeMarkerKey,
                                          String ownerId,
                                          long versionTtlMillis,
                                          long nowMillis,
                                          long writeMarkerTimeoutMillis,
                                          long writeMarkerKeyTtlMillis) {
        boolean invalidated = invalidate(cacheKey, versionKey, writeMarkerKey, versionTtlMillis, nowMillis,
                writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis);
        boolean ended = endWrite(writeMarkerKey, ownerId, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis);
        return invalidated && ended;
    }

    boolean invalidate(byte[] cacheKey,
                       byte[] versionKey,
                       byte[] writeMarkerKey,
                       long versionTtlMillis,
                       long nowMillis,
                       long writeMarkerTimeoutMillis,
                       long writeMarkerKeyTtlMillis);

    boolean putIfAbsent(byte[] cacheKey, byte[] value, long cacheTtlMillis);
}
