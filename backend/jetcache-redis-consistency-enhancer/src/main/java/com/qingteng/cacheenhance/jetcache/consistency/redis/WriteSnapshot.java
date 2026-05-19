package com.qingteng.cacheenhance.jetcache.consistency.redis;

public final class WriteSnapshot {

    private final long version;
    private final boolean hadActiveWrite;

    public WriteSnapshot(long version, boolean hadActiveWrite) {
        this.version = version;
        this.hadActiveWrite = hadActiveWrite;
    }

    public long getVersion() {
        return version;
    }

    public boolean isHadActiveWrite() {
        return hadActiveWrite;
    }
}
