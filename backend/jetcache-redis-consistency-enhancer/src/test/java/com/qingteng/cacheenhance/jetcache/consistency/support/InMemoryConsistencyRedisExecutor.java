package com.qingteng.cacheenhance.jetcache.consistency.support;

import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ReadSnapshot;
import com.qingteng.cacheenhance.jetcache.consistency.redis.WriteSnapshot;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class InMemoryConsistencyRedisExecutor implements ConsistencyRedisExecutor {

    private final Map<Key, Entry> values = new ConcurrentHashMap<>();
    private final Map<Key, VersionEntry> versions = new ConcurrentHashMap<>();
    private final Map<Key, MarkerEntry> markers = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> counters = new ConcurrentHashMap<>();

    @Override
    public byte[] get(byte[] cacheKey) {
        Entry entry = values.get(new Key(cacheKey));
        if (entry == null || entry.isExpired()) {
            return null;
        }
        return entry.value;
    }

    @Override
    public long readVersion(byte[] versionKey, long versionTtlMillis) {
        counters.computeIfAbsent("readVersion", ignored -> new AtomicInteger()).incrementAndGet();
        VersionEntry entry = versions.compute(new Key(versionKey), (key, old) -> {
            VersionEntry current = old == null || old.isExpired() ? new VersionEntry(0L) : old;
            current.refresh(versionTtlMillis);
            return current;
        });
        return entry.version;
    }

    @Override
    public synchronized ReadSnapshot readSnapshot(byte[] versionKey,
                                                  byte[] writeMarkerKey,
                                                  long versionTtlMillis,
                                                  long nowMillis,
                                                  long writeMarkerTimeoutMillis,
                                                  long writeMarkerKeyTtlMillis) {
        counters.computeIfAbsent("readSnapshot", ignored -> new AtomicInteger()).incrementAndGet();
        Key markerKey = new Key(writeMarkerKey);
        MarkerEntry marker = markers.get(markerKey);
        boolean hasActiveWrite = false;
        if (marker != null) {
            marker.removeExpired(nowMillis, writeMarkerTimeoutMillis);
            if (marker.owners.isEmpty()) {
                markers.remove(markerKey);
            } else {
                marker.refresh(nowMillis, writeMarkerKeyTtlMillis);
                hasActiveWrite = true;
            }
        }
        VersionEntry entry = versions.compute(new Key(versionKey), (key, old) -> {
            VersionEntry current = old == null || old.isExpired() ? new VersionEntry(0L) : old;
            current.refresh(versionTtlMillis);
            return current;
        });
        return new ReadSnapshot(entry.version, hasActiveWrite);
    }

    @Override
    public long incrVersion(byte[] versionKey, long versionTtlMillis) {
        counters.computeIfAbsent("incrVersion", ignored -> new AtomicInteger()).incrementAndGet();
        VersionEntry entry = versions.compute(new Key(versionKey), (key, old) -> {
            VersionEntry current = old == null || old.isExpired() ? new VersionEntry(0L) : old;
            current.version++;
            current.refresh(versionTtlMillis);
            return current;
        });
        return entry.version;
    }

    @Override
    public boolean hasActiveWrite(byte[] writeMarkerKey,
                                  long nowMillis,
                                  long writeMarkerTimeoutMillis,
                                  long writeMarkerKeyTtlMillis) {
        counters.computeIfAbsent("hasActiveWrite", ignored -> new AtomicInteger()).incrementAndGet();
        Key markerKey = new Key(writeMarkerKey);
        MarkerEntry marker = markers.get(markerKey);
        if (marker == null) {
            return false;
        }
        marker.removeExpired(nowMillis, writeMarkerTimeoutMillis);
        if (marker.owners.isEmpty()) {
            markers.remove(markerKey);
            return false;
        }
        marker.refresh(nowMillis, writeMarkerKeyTtlMillis);
        return true;
    }

    @Override
    public WriteSnapshot beginWrite(byte[] versionKey,
                                    byte[] writeMarkerKey,
                                    String ownerId,
                                    long nowMillis,
                                    long writeMarkerTimeoutMillis,
                                    long writeMarkerKeyTtlMillis,
                                    long versionTtlMillis) {
        counters.computeIfAbsent("beginWrite", ignored -> new AtomicInteger()).incrementAndGet();
        Key markerKey = new Key(writeMarkerKey);
        final boolean[] hadActiveWrite = new boolean[1];
        markers.compute(markerKey, (key, old) -> {
            MarkerEntry current = old == null || old.isExpired(nowMillis) ? new MarkerEntry() : old;
            current.removeExpired(nowMillis, writeMarkerTimeoutMillis);
            hadActiveWrite[0] = !current.owners.isEmpty();
            current.owners.put(ownerId, nowMillis);
            current.refresh(nowMillis, writeMarkerKeyTtlMillis);
            return current;
        });
        return new WriteSnapshot(incrVersion(versionKey, versionTtlMillis), hadActiveWrite[0]);
    }

    @Override
    public CasPutOutcome casPut(byte[] cacheKey,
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
                                CasPutMode mode) {
        counters.computeIfAbsent("casPut:" + mode.name(), ignored -> new AtomicInteger()).incrementAndGet();
        Key markerKey = new Key(writeMarkerKey);
        MarkerEntry marker = markers.get(markerKey);
        if (mode != CasPutMode.READ_LOAD && marker != null) {
            marker.removeExpired(nowMillis, writeMarkerTimeoutMillis);
            if (marker.owners.isEmpty()) {
                markers.remove(markerKey);
            }
        }
        Key version = new Key(versionKey);
        VersionEntry versionEntry = versions.get(version);
        long currentVersion = versionEntry == null || versionEntry.isExpired() ? 0L : versionEntry.version;
        if (currentVersion == expectedVersion) {
            values.put(new Key(cacheKey), new Entry(value, cacheTtlMillis));
            versions.compute(version, (key, old) -> {
                VersionEntry current = old == null || old.isExpired() ? new VersionEntry(expectedVersion) : old;
                current.refresh(versionTtlMillis);
                return current;
            });
            cleanupOwner(markerKey, ownerId, nowMillis, writeMarkerKeyTtlMillis, mode);
            return CasPutOutcome.SUCCESS;
        }
        if (mode == CasPutMode.WRITE_UPDATE) {
            values.remove(new Key(cacheKey));
        }
        cleanupOwner(markerKey, ownerId, nowMillis, writeMarkerKeyTtlMillis, mode);
        return CasPutOutcome.VERSION_CONFLICT;
    }

    @Override
    public boolean endWrite(byte[] writeMarkerKey,
                            String ownerId,
                            long nowMillis,
                            long writeMarkerTimeoutMillis,
                            long writeMarkerKeyTtlMillis) {
        counters.computeIfAbsent("endWrite", ignored -> new AtomicInteger()).incrementAndGet();
        Key markerKey = new Key(writeMarkerKey);
        MarkerEntry marker = markers.get(markerKey);
        if (marker == null) {
            return true;
        }
        marker.removeExpired(nowMillis, writeMarkerTimeoutMillis);
        marker.owners.remove(ownerId);
        if (marker.owners.isEmpty()) {
            markers.remove(markerKey);
        } else {
            marker.refresh(nowMillis, writeMarkerKeyTtlMillis);
        }
        return true;
    }

    @Override
    public boolean deleteAndEndWrite(byte[] cacheKey,
                                     byte[] writeMarkerKey,
                                     String ownerId,
                                     long nowMillis,
                                     long writeMarkerTimeoutMillis,
                                     long writeMarkerKeyTtlMillis) {
        counters.computeIfAbsent("deleteAndEndWrite", ignored -> new AtomicInteger()).incrementAndGet();
        values.remove(new Key(cacheKey));
        Key markerKey = new Key(writeMarkerKey);
        MarkerEntry marker = markers.get(markerKey);
        if (marker == null) {
            return true;
        }
        marker.removeExpired(nowMillis, writeMarkerTimeoutMillis);
        marker.owners.remove(ownerId);
        if (marker.owners.isEmpty()) {
            markers.remove(markerKey);
        } else {
            marker.refresh(nowMillis, writeMarkerKeyTtlMillis);
        }
        return true;
    }

    @Override
    public boolean invalidate(byte[] cacheKey,
                              byte[] versionKey,
                              byte[] writeMarkerKey,
                              long versionTtlMillis,
                              long nowMillis,
                              long writeMarkerTimeoutMillis,
                              long writeMarkerKeyTtlMillis) {
        counters.computeIfAbsent("invalidate", ignored -> new AtomicInteger()).incrementAndGet();
        Key markerKey = new Key(writeMarkerKey);
        MarkerEntry marker = markers.get(markerKey);
        if (marker != null) {
            marker.removeExpired(nowMillis, writeMarkerTimeoutMillis);
            if (marker.owners.isEmpty()) {
                markers.remove(markerKey);
            } else {
                marker.refresh(nowMillis, writeMarkerKeyTtlMillis);
            }
        }
        values.remove(new Key(cacheKey));
        incrVersion(versionKey, versionTtlMillis);
        return true;
    }

    @Override
    public boolean putIfAbsent(byte[] cacheKey, byte[] value, long cacheTtlMillis) {
        Entry existing = values.get(new Key(cacheKey));
        if (existing != null && !existing.isExpired()) {
            return false;
        }
        values.put(new Key(cacheKey), new Entry(value, cacheTtlMillis));
        return true;
    }

    public long version(byte[] versionKey) {
        VersionEntry entry = versions.get(new Key(versionKey));
        return entry == null || entry.isExpired() ? 0L : entry.version;
    }

    public int count(String counterName) {
        AtomicInteger counter = counters.get(counterName);
        return counter == null ? 0 : counter.get();
    }

    public int markerCount(byte[] writeMarkerKey) {
        MarkerEntry marker = markers.get(new Key(writeMarkerKey));
        return marker == null || marker.isExpired(System.currentTimeMillis()) ? 0 : marker.owners.size();
    }

    private void cleanupOwner(Key markerKey, String ownerId, long nowMillis, long writeMarkerKeyTtlMillis, CasPutMode mode) {
        if (mode == CasPutMode.READ_LOAD || ownerId == null) {
            return;
        }
        MarkerEntry marker = markers.get(markerKey);
        if (marker == null) {
            return;
        }
        marker.owners.remove(ownerId);
        if (marker.owners.isEmpty()) {
            markers.remove(markerKey);
        } else {
            marker.refresh(nowMillis, writeMarkerKeyTtlMillis);
        }
    }

    private static final class Entry {
        private final byte[] value;
        private final long expireAt;

        private Entry(byte[] value, long ttlMillis) {
            this.value = value;
            this.expireAt = ttlMillis <= 0 ? Long.MAX_VALUE : System.currentTimeMillis() + ttlMillis;
        }

        private boolean isExpired() {
            return System.currentTimeMillis() >= expireAt;
        }
    }

    private static final class VersionEntry {
        private long version;
        private long expireAt = Long.MAX_VALUE;

        private VersionEntry(long version) {
            this.version = version;
        }

        private void refresh(long ttlMillis) {
            this.expireAt = ttlMillis <= 0 ? Long.MAX_VALUE : System.currentTimeMillis() + ttlMillis;
        }

        private boolean isExpired() {
            return System.currentTimeMillis() >= expireAt;
        }
    }

    private static final class MarkerEntry {
        private final Map<String, Long> owners = new ConcurrentHashMap<>();
        private long expireAt = Long.MAX_VALUE;

        private void refresh(long nowMillis, long ttlMillis) {
            this.expireAt = nowMillis + ttlMillis;
        }

        private void removeExpired(long nowMillis, long timeoutMillis) {
            long expireBefore = nowMillis - timeoutMillis;
            owners.entrySet().removeIf(entry -> entry.getValue() < expireBefore);
        }

        private boolean hasEffectiveOwners(long nowMillis) {
            return !owners.isEmpty() && !isExpired(nowMillis);
        }

        private boolean isExpired(long nowMillis) {
            return nowMillis >= expireAt;
        }
    }

    private static final class Key {
        private final byte[] key;

        private Key(byte[] key) {
            this.key = key;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Key && Arrays.equals(key, ((Key) o).key);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(key);
        }

        @Override
        public String toString() {
            return new String(key, StandardCharsets.UTF_8);
        }
    }
}
