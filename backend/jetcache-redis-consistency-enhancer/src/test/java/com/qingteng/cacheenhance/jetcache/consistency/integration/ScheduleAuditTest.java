package com.qingteng.cacheenhance.jetcache.consistency.integration;

import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheResultCode;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheConfig;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.JavaSerialization;
import com.qingteng.cacheenhance.jetcache.core.ReadLoadContext;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Exhaustive only for this bounded history. Redis, Lua, the Java operation service and
 * thread-local state are real. The DB is a read-committed single register with one or two
 * successful writes. The driver schedules synchronous steps, without Spring advice,
 * retries, TTL expiry or process failures. Each actor runs on its own thread.
 */
@EnabledIfEnvironmentVariable(named="JETCACHE_REDIS_URI", matches=".+")
class ScheduleAuditTest {
    private static void enumerate(String trace, int reads, int b, int c, List<String> all) {
        if (reads == 3 && b == 3 && c == 3) {
            all.add(trace);
            return;
        }
        if (reads < 3) enumerate(trace + "rst".charAt(reads), reads + 1, b, c, all);
        if (b < 3) enumerate(trace + "bBu".charAt(b), reads, b + 1, c, all);
        if (c < 3) enumerate(trace + "cCv".charAt(c), reads, b, c + 1, all);
    }

    private static final class History {
        final ConsistentRedisCache<String, String> cache;
        final String key;
        final VersionContext[] writers = new VersionContext[2];
        String db = "A";
        boolean miss;
        String snapshot;

        History(ConsistentRedisCache<String, String> cache, String key) {
            this.cache = cache;
            this.key = key;
        }

        void read(char action) {
            if (action == 'r') {
                ReadLoadContext.enter(cache, key);
                CacheGetResult<String> hit = cache.GET(key);
                miss = hit.getResultCode() == CacheResultCode.NOT_EXISTS;
                assertTrue(miss || hit.isSuccess(), key);
            } else if (action == 's') {
                if (miss) snapshot = db;
            } else {
                try {
                    if (miss) cache.PUT(key, snapshot);
                } finally {
                    ReadLoadContext.exit();
                }
            }
        }

        void write(int i, char action) {
            if (action == 'b' || action == 'c') {
                writers[i] = cache.beginWriteUpdate(key, 0, null);
            } else if (action == 'B' || action == 'C') {
                db = String.valueOf(action);
            } else {
                try {
                    cache.PUT(key, i == 0 ? "B" : "C");
                } finally {
                    try {
                        cache.endWriteUpdate(writers[i]);
                    } finally {
                        ConsistencyCacheContext.pop(writers[i]);
                    }
                }
            }
        }
    }

    @Test
    void oneReaderWithOneOrTwoWriters() throws Exception {
        try (PrintWriter out = new PrintWriter("target/schedule-audit.csv", "UTF-8")) {
            out.println("trace,db,cache,owners");
            checkSet(1, 20, out);
            checkSet(2, 1680, out);
            assertFalse(out.checkError());
        }
    }

    private void checkSet(int writers, int total, PrintWriter out) throws Exception {
        List<String> all = new ArrayList<>();
        enumerate("", 0, 0, writers == 2 ? 0 : 3, all);
        assertEquals(total, all.size());
        assertEquals((long)total, all.stream().distinct().count());
        ExecutorService[] actors = {Executors.newSingleThreadExecutor(),
                Executors.newSingleThreadExecutor(), Executors.newSingleThreadExecutor()};
        RedisClient client = RedisClient.create(System.getenv("JETCACHE_REDIS_URI"));
        try (StatefulRedisConnection<byte[], byte[]> connection = client.connect(ByteArrayCodec.INSTANCE)) {
            ConsistencyRedisCacheConfig<String, String> config = new ConsistencyRedisCacheConfig<>();
            config.setKeyPrefix("schedule:" + UUID.randomUUID() + ":");
            config.setExpireAfterWriteInMillis(60000L);
            config.setValueEncoder(JavaSerialization::serialize);
            config.setValueDecoder(JavaSerialization::deserialize);
            ConsistentRedisCache<String, String> cache = new ConsistentRedisCache<>(config,
                    new LettuceConsistencyRedisExecutor(connection.sync()));
            int empty = 0;
            int fresh = 0;
            int stale = 0;
            int owners = 0;
            List<String> witnesses = new ArrayList<>();
            for (String trace : all) {
                History h = new History(cache, trace);
                for (char action : trace.toCharArray()) {
                    int index = "rst".indexOf(action) >= 0 ? 0 : ("bBu".indexOf(action) >= 0 ? 1 : 2);
                    actors[index].submit(() -> {
                        if (index == 0) h.read(action); else h.write(index - 1, action);
                    }).get(5, TimeUnit.SECONDS);
                }
                CacheGetResult<String> actual = cache.GET(trace);
                if (actual.getResultCode() == CacheResultCode.NOT_EXISTS) {
                    empty++;
                } else {
                    assertTrue(actual.isSuccess(), "Redis GET failed " + trace);
                    if (h.db.equals(actual.getValue())) fresh++;
                    else {
                        stale++;
                        if (witnesses.size() < 5) witnesses.add(trace + " DB=" + h.db + " cache=" + actual.getValue());
                    }
                }
                long remaining = connection.sync().zcard(cache.writeMarkerKey(trace));
                if (remaining > 0) owners++;
                out.printf("%s,%s,%s,%d%n", trace, h.db, actual.isSuccess() ? actual.getValue() : "-", remaining);
                connection.sync().del(cache.cacheKey(trace), cache.versionKey(trace), cache.writeMarkerKey(trace));
            }
            System.out.printf("AUDIT schedules=%d fresh=%d absent=%d stale=%d ownerLeaks=%d%n",
                    all.size(), fresh, empty, stale, owners);
            assertEquals(0, stale, witnesses.toString());
            assertEquals(0, owners);
            assertTrue(fresh > 0, "Not all writes should be discarded");
            if (writers == 1) assertEquals(total, fresh);
            else assertTrue(empty > 0, "Overlapping updates should also exercise invalidation");
        } finally {
            for (ExecutorService e : actors) e.shutdownNow();
            client.shutdown();
        }
    }
}
