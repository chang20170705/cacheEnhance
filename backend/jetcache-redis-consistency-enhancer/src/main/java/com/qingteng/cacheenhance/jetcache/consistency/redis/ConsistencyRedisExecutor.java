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

    boolean invalidate(byte[] cacheKey,
                       byte[] versionKey,
                       byte[] writeMarkerKey,
                       long versionTtlMillis,
                       long nowMillis,
                       long writeMarkerTimeoutMillis,
                       long writeMarkerKeyTtlMillis);

    boolean putIfAbsent(byte[] cacheKey, byte[] value, long cacheTtlMillis);
}
