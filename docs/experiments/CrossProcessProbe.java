import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheLoader;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheBuilder;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.JavaSerialization;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Run via run-cross-jvm.py against its disposable single-node Redis Cluster. */
public final class CrossProcessProbe {
    private static final String[] KEYS = {"x", "{x}", "user:{}", "user:a}b", "user:{42}", "~t{x}"};
    private static final int ROUNDS = 40;
    private static final int WORKERS = 24;

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    public static void main(String[] args) throws Exception {
        check(args.length == 2 || (args.length == 3 && "write".equals(args[2])), "expected port and run ID");
        int port = Integer.parseInt(args[0]);
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + port + "/0");
        try (StatefulRedisConnection<byte[], byte[]> connection = client.connect(ByteArrayCodec.INSTANCE)) {
            // Verify both JVMs reached the exact process identified via docker exec before writing.
            String server = connection.sync().info("server");
            check(Arrays.asList(server.split("\\r?\\n")).contains("run_id:" + args[1]), "Redis run ID mismatch");
            ConsistencyRedisCacheBuilder<?> builder = ConsistencyRedisCacheBuilder.createConsistencyRedisCacheBuilder();
            builder.setKeyPrefix("");
            builder.setExpireAfterWriteInMillis(60_000L);
            builder.setValueEncoder(JavaSerialization::serialize);
            builder.setValueDecoder(JavaSerialization::deserialize);
            builder.getConfig().setCachePenetrationProtect(true);
            builder.getConfig().setRedisExecutor(new LettuceConsistencyRedisExecutor(connection.sync()));
            Cache<String, String> cache = builder.buildCache();
            if (args.length == 3) {
                writeAndInvalidate(cache);
            } else {
                probeReaders(cache, args[0], args[1]);
                stress(cache);
            }
        } finally {
            client.shutdown();
        }
    }

    private static void writeAndInvalidate(Cache<String, String> cache) {
        for (String key : KEYS) {
            check(cache.PUT(key, "B").isSuccess(), "PUT failed for " + key);
            check("B".equals(cache.get(key)), "writer could not read B for " + key);
            check(cache.REMOVE(key).isSuccess(), "REMOVE failed for " + key);
        }
        System.out.println("PROBE Writer JVM published B then invalidated all six keys");
    }

    private static void startWriter(String port, String runId) throws Exception {
        File java = new File(new File(System.getProperty("java.home"), "bin"), "java");
        Process writer = new ProcessBuilder(java.getPath(), "-cp", System.getProperty("java.class.path"),
                CrossProcessProbe.class.getName(), port, runId, "write").inheritIO().start();
        try {
            check(writer.waitFor(30, TimeUnit.SECONDS), "writer timed out");
            check(writer.exitValue() == 0, "writer exit code " + writer.exitValue());
        } finally {
            if (writer.isAlive()) {
                writer.destroyForcibly();
            }
        }
    }

    private static void probeReaders(Cache<String, String> cache, String port, String runId) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(KEYS.length * 2);
        CountDownLatch loaded = new CountDownLatch(KEYS.length);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger reloads = new AtomicInteger();
        List<Future<String>> early = new ArrayList<>();
        List<Future<String>> late = new ArrayList<>();
        try {
            for (String key : KEYS) {
                early.add(pool.submit(() -> cache.computeIfAbsent(key, (CacheLoader<String, String>) k -> {
                    loaded.countDown();
                    check(release.await(60, TimeUnit.SECONDS), "timed out holding " + k);
                    return "A";
                })));
            }
            check(loaded.await(10, TimeUnit.SECONDS), "first reads did not all reach their loaders");
            startWriter(port, runId);

            Set<Thread> readers = ConcurrentHashMap.newKeySet();
            for (String key : KEYS) {
                late.add(pool.submit(() -> {
                    readers.add(Thread.currentThread());
                    return cache.computeIfAbsent(key, k -> {
                        reloads.incrementAndGet();
                        return "B";
                    });
                }));
            }
            // Require real contention. A late request arriving after release would not exercise sharing.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while (readers.stream().filter(CrossProcessProbe::waitingForLoad).count() != KEYS.length) {
                check(System.nanoTime() < deadline, "late readers did not all wait for the first loads");
                Thread.sleep(2);
            }
            release.countDown();
            for (int i = 0; i < KEYS.length; i++) {
                check("A".equals(early.get(i).get(5, TimeUnit.SECONDS)), "first read " + KEYS[i]);
                check("B".equals(late.get(i).get(5, TimeUnit.SECONDS)), "late read " + KEYS[i]);
                check("B".equals(cache.get(KEYS[i])), "published value " + KEYS[i]);
            }
            check(reloads.get() == KEYS.length, "unexpected reload count " + reloads.get());
            System.out.println("PROBE Reader JVM 6/6: R1=A, R2=B, Redis=B, one reload per key");
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private static boolean waitingForLoad(Thread thread) {
        Thread.State state = thread.getState();
        if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) {
            return false;
        }
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getClassName().endsWith(".LocalLoadCoordinator") && frame.getMethodName().equals("load")) {
                return true;
            }
        }
        return false;
    }

    private static void stress(Cache<String, String> cache) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(WORKERS);
        AtomicInteger loads = new AtomicInteger();
        try {
            for (int round = 0; round < ROUNDS; round++) {
                String key = "stress-" + round;
                CyclicBarrier start = new CyclicBarrier(WORKERS);
                List<Future<String>> results = new ArrayList<>();
                for (int i = 0; i < WORKERS; i++) {
                    results.add(pool.submit(() -> {
                        start.await(5, TimeUnit.SECONDS);
                        return cache.computeIfAbsent(key, (CacheLoader<String, String>) k -> {
                            loads.incrementAndGet();
                            Thread.sleep(6);
                            return k;
                        });
                    }));
                }
                for (Future<String> result : results) {
                    check(key.equals(result.get(5, TimeUnit.SECONDS)), "wrong value for " + key);
                }
                check(loads.get() == round + 1, "expected a single load for " + key);
            }
            System.out.printf("PROBE %d waves x %d requests, %d actual loads%n", ROUNDS, WORKERS, loads.get());
        } finally {
            pool.shutdownNow();
        }
    }
}
