package com.qingteng.cacheenhance.lab;

import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutMode;
import com.qingteng.cacheenhance.jetcache.consistency.redis.CasPutOutcome;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.redis.RedisScriptOutput;
import com.qingteng.cacheenhance.jetcache.redis.lettuce.LettuceJetCacheEnhancerRedisService;
import io.lettuce.core.KillArgs;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.ByteArrayCodec;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/** This probe can pause only the dedicated server identified by the Docker launcher. */
final class TransportProbe {
    static void run() throws Exception {
        String uri = System.getenv("JETCACHE_REDIS_URI");
        assertTrue(uri.matches("redis://127\\.0\\.0\\.1:[0-9]+/0"));
        RedisClient client = RedisClient.create(uri);
        try (StatefulRedisConnection<byte[], byte[]> app = client.connect(ByteArrayCodec.INSTANCE);
             StatefulRedisConnection<byte[], byte[]> control = client.connect(ByteArrayCodec.INSTANCE)) {
            RedisCommands<byte[], byte[]> admin = control.sync();
            String id = System.getenv("CACHE_LAB_REDIS_ID");
            assertNotNull(id);
            assertTrue(Arrays.asList(admin.info("server").split("\\r?\\n")).contains("run_id:" + id));
            AtomicInteger attempts = new AtomicInteger();
            LettuceConsistencyRedisExecutor executor = new LettuceConsistencyRedisExecutor(
                    new LettuceJetCacheEnhancerRedisService(app.sync()) {
                        @Override
                        public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
                            attempts.incrementAndGet();
                            return super.eval(script, output, keys, args);
                        }
                    });
            byte[] value = "v".getBytes(UTF_8), version = "revision".getBytes(UTF_8), owners = "owners".getBytes(UTF_8);
            byte[] old = "A".getBytes(UTF_8);
            admin.set(value, old);
            long snapshot = executor.incrVersion(version, 60_000);
            attempts.set(0);
            app.setTimeout(Duration.ofMillis(700));
            assertEquals("OK", admin.clientPause(900));
            long start = System.nanoTime();
            assertTrue(executor.invalidate(value, version, owners, 60_000, System.currentTimeMillis(), 60_000, 90_000));
            long delayed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertEquals(2, attempts.get(), "expected one actual timeout and one retry");
            assertNull(admin.get(value));
            assertNotEquals(snapshot, Long.parseLong(new String(admin.get(version), UTF_8)));
            assertEquals(CasPutOutcome.VERSION_CONFLICT, executor.casPut(value, version, owners, snapshot,
                    null, old, 60_000, 90_000, System.currentTimeMillis(), 60_000, 90_000, CasPutMode.READ_LOAD));
            assertNull(admin.get(value));

            app.setTimeout(Duration.ofSeconds(5));
            long session = app.sync().clientId();
            start = System.nanoTime();
            assertEquals(1L, admin.clientKill(KillArgs.Builder.id(session)));
            long deadline = start + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < deadline) {
                try {
                    if (app.sync().clientId() != session) break;
                } catch (io.lettuce.core.RedisException ex) {
                    // Lettuce may still be reconnecting.
                }
                Thread.sleep(25);
            }
            assertNotEquals(session, app.sync().clientId().longValue());
            long reconnect = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            long current = executor.readVersion(version, 60_000);
            assertEquals(CasPutOutcome.SUCCESS, executor.casPut(value, version, owners, current, null,
                    "B".getBytes(UTF_8), 60_000, 90_000, System.currentTimeMillis(), 60_000, 90_000, CasPutMode.READ_LOAD));
            assertEquals("B", new String(admin.get(value), UTF_8));
            Files.write(Paths.get(System.getenv("CACHE_LAB_OUT"), "transport.csv"), Arrays.asList(
                    "scenario,elapsed_ms,version,cache", "timeout_retry," + delayed + "," + current + ",absent",
                    "reconnect," + reconnect + "," + current + ",B"));
        } finally {
            client.shutdown();
        }
    }
}
