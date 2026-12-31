// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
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
    public synchronized byte[] get(byte[] cacheKey) {
        Entry entry = values.get(new Key(cacheKey));
        if (entry == null || entry.isExpired()) {
            return null;
        }
        return entry.value;
    }

    @Override
    public synchronized long readVersion(byte[] versionKey, long versionTtlMillis) {
        counters.computeIfAbsent("readVersion", ignored -> new AtomicInteger()).incrementAndGet();
        VersionEntry entry = versions.compute(new Key(versionKey), (key, old) -> {
            VersionEntry current = old == null || old.isExpired() ? new VersionEntry(0L) : old;
            current.extend(versionTtlMillis);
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
            current.extend(versionTtlMillis);
            return current;
        });
        return new ReadSnapshot(entry.version, hasActiveWrite);
    }

    @Override
    public synchronized long incrVersion(byte[] versionKey, long versionTtlMillis) {
        return increment(versionKey, versionTtlMillis, true);
    }

    private long increment(byte[] versionKey, long versionTtlMillis, boolean keepValue) {
        counters.computeIfAbsent("incrVersion", ignored -> new AtomicInteger()).incrementAndGet();
        VersionEntry entry = versions.compute(new Key(versionKey), (key, old) -> {
            VersionEntry current = old == null || old.isExpired() ? new VersionEntry(0L) : old;
            current.version = Math.incrementExact(current.version);
            if (keepValue) {
                current.extend(versionTtlMillis);
            } else {
                current.refresh(versionTtlMillis);
            }
            return current;
        });
        return entry.version;
    }

    @Override
    public synchronized boolean hasActiveWrite(byte[] writeMarkerKey,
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
    public synchronized WriteSnapshot beginWrite(byte[] versionKey,
                                                 byte[] writeMarkerKey,
                                                 String ownerId,
                                                 long nowMillis,
                                                 long writeMarkerTimeoutMillis,
                                                 long writeMarkerKeyTtlMillis,
                                                 long versionTtlMillis) {
        counters.computeIfAbsent("beginWrite", ignored -> new AtomicInteger()).incrementAndGet();
        long version = incrVersion(versionKey, versionTtlMillis);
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
        return new WriteSnapshot(version, hadActiveWrite[0]);
    }

    @Override
    public synchronized CasPutOutcome casPut(byte[] cacheKey,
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
        boolean canPublish = mode == CasPutMode.READ_LOAD;
        if (!canPublish) {
            Key markerKey = new Key(writeMarkerKey);
            MarkerEntry marker = markers.get(markerKey);
            if (marker != null) {
                marker.removeExpired(nowMillis, writeMarkerTimeoutMillis);
                canPublish = ownerId != null && marker.owners.remove(ownerId) != null;
                if (marker.owners.isEmpty()) {
                    markers.remove(markerKey);
                } else {
                    marker.refresh(nowMillis, writeMarkerKeyTtlMillis);
                }
            }
        }
        VersionEntry version = versions.get(new Key(versionKey));
        if (canPublish && version != null && !version.isExpired() && version.version == expectedVersion) {
            values.put(new Key(cacheKey), new Entry(value, cacheTtlMillis));
            version.refresh(versionTtlMillis);
            return CasPutOutcome.SUCCESS;
        }
        if (mode == CasPutMode.WRITE_UPDATE) {
            values.remove(new Key(cacheKey));
            increment(versionKey, versionTtlMillis, false);
        }
        return CasPutOutcome.VERSION_CONFLICT;
    }

    @Override
    public synchronized boolean endWrite(byte[] writeMarkerKey,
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
    public synchronized boolean deleteAndEndWrite(byte[] cacheKey,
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
    public synchronized boolean invalidateAndEndWrite(byte[] cacheKey,
                                                      byte[] versionKey,
                                                      byte[] writeMarkerKey,
                                                      String ownerId,
                                                      long versionTtlMillis,
                                                      long nowMillis,
                                                      long writeMarkerTimeoutMillis,
                                                      long writeMarkerKeyTtlMillis) {
        counters.computeIfAbsent("invalidateAndEndWrite", ignored -> new AtomicInteger()).incrementAndGet();
        return ConsistencyRedisExecutor.super.invalidateAndEndWrite(cacheKey, versionKey, writeMarkerKey,
                ownerId, versionTtlMillis, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis);
    }

    @Override
    public synchronized boolean invalidate(byte[] cacheKey,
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
        increment(versionKey, versionTtlMillis, false);
        return true;
    }

    @Override
    public synchronized boolean putIfAbsent(byte[] cacheKey, byte[] value, long cacheTtlMillis) {
        Entry existing = values.get(new Key(cacheKey));
        if (existing != null && !existing.isExpired()) {
            return false;
        }
        values.put(new Key(cacheKey), new Entry(value, cacheTtlMillis));
        return true;
    }

    public synchronized long version(byte[] versionKey) {
        VersionEntry entry = versions.get(new Key(versionKey));
        return entry == null || entry.isExpired() ? 0L : entry.version;
    }

    public synchronized int count(String counterName) {
        AtomicInteger counter = counters.get(counterName);
        return counter == null ? 0 : counter.get();
    }

    public synchronized int markerCount(byte[] writeMarkerKey) {
        MarkerEntry marker = markers.get(new Key(writeMarkerKey));
        return marker == null || marker.isExpired(System.currentTimeMillis()) ? 0 : marker.owners.size();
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
        private long expireAt;

        private VersionEntry(long version) {
            this.version = version;
        }

        private void extend(long ttlMillis) {
            long previous = expireAt;
            refresh(ttlMillis);
            expireAt = Math.max(previous, expireAt);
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
            if (isExpired(nowMillis)) {
                owners.clear();
                return;
            }
            long expireBefore = nowMillis - timeoutMillis;
            owners.entrySet().removeIf(entry -> entry.getValue() < expireBefore);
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
