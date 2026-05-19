package com.qingteng.cacheenhance.jetcache.consistency.redis;

public final class ReadSnapshot {

    private final long version;
    private final boolean readDuringWrite;

    public ReadSnapshot(long version, boolean readDuringWrite) {
        this.version = version;
        this.readDuringWrite = readDuringWrite;
    }

    public long getVersion() {
        return version;
    }

    public boolean isReadDuringWrite() {
        return readDuringWrite;
    }
}
