// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.context;

import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;

import java.util.Arrays;
import java.util.Objects;

public final class VersionContext {

    private final Object key;
    private final long version;
    private final ConsistencyOperationType operationType;
    private final String ownerId;
    private final boolean writeStartedWithActiveMarker;
    private final Object cache;
    private final Object readFrame;
    private final byte[] physicalKey;
    private boolean writeMarkerCleared;
    private boolean deferred;

    public VersionContext(Object key, long version, ConsistencyOperationType operationType) {
        this(key, version, operationType, null);
    }

    public VersionContext(Object key, long version, ConsistencyOperationType operationType, String ownerId) {
        this(key, version, operationType, ownerId, false);
    }

    public VersionContext(Object key,
                          long version,
                          ConsistencyOperationType operationType,
                          String ownerId,
                          boolean writeStartedWithActiveMarker) {
        this(null, key, null, version, operationType, ownerId, writeStartedWithActiveMarker);
    }

    public VersionContext(Object cache, Object key, byte[] physicalKey, long version,
                          ConsistencyOperationType operationType, String ownerId,
                          boolean writeStartedWithActiveMarker) {
        this.cache = cache;
        this.readFrame = ReadLoadContext.currentFrame();
        this.physicalKey = physicalKey == null ? null : physicalKey.clone();
        this.key = Objects.requireNonNull(key, "key");
        this.version = version;
        this.operationType = Objects.requireNonNull(operationType, "operationType");
        this.ownerId = ownerId;
        this.writeStartedWithActiveMarker = writeStartedWithActiveMarker;
    }

    boolean matches(Object cache, Object key) {
        return (cache == null || this.cache == null || this.cache == cache) && this.key.equals(key);
    }

    public boolean belongsToCurrentFrame() {
        return readFrame == ReadLoadContext.currentFrame();
    }

    public boolean matchesPhysicalKey(byte[] key) {
        return physicalKey == null || Arrays.equals(physicalKey, key);
    }

    public byte[] getPhysicalKey() {
        return physicalKey == null ? null : physicalKey.clone();
    }

    public boolean isDeferred() {
        return deferred;
    }

    public void markDeferred() {
        this.deferred = true;
    }

    public Object getKey() {
        return key;
    }

    public long getVersion() {
        return version;
    }

    public ConsistencyOperationType getOperationType() {
        return operationType;
    }

    public String getOwnerId() {
        return ownerId;
    }

    public boolean isWriteStartedWithActiveMarker() {
        return writeStartedWithActiveMarker;
    }

    public boolean isWriteMarkerCleared() {
        return writeMarkerCleared;
    }

    public void markWriteMarkerCleared() {
        this.writeMarkerCleared = true;
    }
}
