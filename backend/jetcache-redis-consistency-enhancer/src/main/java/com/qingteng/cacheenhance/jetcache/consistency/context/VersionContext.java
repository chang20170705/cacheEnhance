package com.qingteng.cacheenhance.jetcache.consistency.context;

import java.util.Objects;

public final class VersionContext {

    private final Object key;
    private final long version;
    private final ConsistencyOperationType operationType;
    private final String ownerId;
    private final boolean writeStartedWithActiveMarker;
    private boolean writeMarkerCleared;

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
        this.key = Objects.requireNonNull(key, "key");
        this.version = version;
        this.operationType = Objects.requireNonNull(operationType, "operationType");
        this.ownerId = ownerId;
        this.writeStartedWithActiveMarker = writeStartedWithActiveMarker;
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
