import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheLoader;
import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.ProxyCache;
import com.qingteng.cacheenhance.jetcache.consistency.context.ConsistencyCacheContext;
import com.qingteng.cacheenhance.jetcache.consistency.context.VersionContext;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheBuilder;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.support.JavaSerialization;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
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
    private enum Write { PUT_REMOVE, REMOVE_ONLY, PUT_ONLY, NONE }

    // In particular, changing x must not fence the unchanged {x} (same slot, distinct metadata).
    private static Write action(String key, boolean controls) {
        if (!controls) return Write.PUT_REMOVE;
        if (key.equals("x") || key.equals("user:{42}")) return Write.REMOVE_ONLY;
        if (key.equals("user:{}")) return Write.PUT_ONLY;
        return Write.NONE;
    }

    private static final int ROUNDS = 40;
    private static final int WORKERS = 24;
    private static final String RACE_KEY = "race:{shared}";

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    public static void main(String[] args) throws Exception {
        check(args.length == 2 || (args.length == 3 && ("write".equals(args[2]) || "controls".equals(args[2])))
                        || (args.length == 4 && ("BC".equals(args[2]) || "CB".equals(args[2]))),
                "expected port and run ID");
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
            if (args.length == 4) {
                runParticipant(cache, args[2], args[3]);
            } else if (args.length == 3) {
                writeAndInvalidate(cache, "controls".equals(args[2]));
            } else {
                probeReaders(cache, args[0], args[1], false);
                for (String key : KEYS) check(cache.REMOVE(key).isSuccess(), "reset " + key);
                probeReaders(cache, args[0], args[1], true);
                for (String order : Arrays.asList("BC", "CB")) {
                    overlappingWrites(cache, connection, args[0], args[1], order);
                }
                stress(cache);
            }
        } finally {
            client.shutdown();
        }
    }

    private static void writeAndInvalidate(Cache<String, String> cache, boolean controls) {
        for (String key : KEYS) {
            Write mode = action(key, controls);
            if (mode == Write.PUT_REMOVE || mode == Write.PUT_ONLY) {
                check(cache.PUT(key, "B-" + key).isSuccess(), "PUT failed for " + key);
                check(("B-" + key).equals(cache.get(key)), "writer could not read B for " + key);
            }
            if (mode == Write.PUT_REMOVE || mode == Write.REMOVE_ONLY) {
                check(cache.REMOVE(key).isSuccess(), "REMOVE failed for " + key);
            }
        }
        if (!controls) System.out.println("PROBE Writer JVM published B then invalidated all six keys");
    }

    private static Process launch(String port, String runId, String... role) throws IOException {
        File java = new File(new File(System.getProperty("java.home"), "bin"), "java");
        ProcessBuilder child = new ProcessBuilder(java.getPath(), "-cp", System.getProperty("java.class.path"),
                CrossProcessProbe.class.getName(), port, runId);
        child.command().addAll(Arrays.asList(role));
        return child.inheritIO().start();
    }

    private static void startWriter(String port, String runId, boolean controls) throws Exception {
        Process writer = launch(port, runId, controls ? "controls" : "write");
        try {
            check(writer.waitFor(30, TimeUnit.SECONDS), "writer timed out");
            check(writer.exitValue() == 0, "writer exit code " + writer.exitValue());
        } finally {
            if (writer.isAlive()) {
                writer.destroyForcibly();
            }
        }
    }

    // The runner gives all four JVMs a private working directory. Atomic replacement models
    // a committed single-row value outside Redis. Separate files are barriers, never locks.
    private static void commit(Path dir, String value) throws IOException {
        Path staged = Files.write(dir.resolve("staged-" + value), value.getBytes(StandardCharsets.UTF_8));
        Files.move(staged, dir.resolve("truth"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private static String truth(Path dir) throws IOException {
        return new String(Files.readAllBytes(dir.resolve("truth")), StandardCharsets.UTF_8);
    }

    private static void await(Path dir, String event, Process producer) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!Files.exists(dir.resolve(event))) {
            check(producer == null || producer.isAlive(), "child exited before " + event);
            check(System.nanoTime() < deadline, "timed out waiting for " + event);
            Thread.sleep(5);
        }
    }

    @SuppressWarnings("unchecked")
    private static ConsistentRedisCache<String, String> raw(Cache<String, String> cache) {
        Cache<?, ?> current = cache;
        while (current instanceof ProxyCache) {
            current = ((ProxyCache<?, ?>) current).getTargetCache();
        }
        ConsistentRedisCache<String, String> raw = (ConsistentRedisCache<String, String>) current;
        check(Arrays.equals(raw.cacheKey(RACE_KEY), RACE_KEY.getBytes(StandardCharsets.UTF_8)), "physical key");
        return raw;
    }

    private static void requireMiss(Cache<String, String> cache, String phase) {
        check(cache.GET(RACE_KEY).getResultCode() == CacheResultCode.NOT_EXISTS, "expected miss " + phase);
    }

    private static void runParticipant(Cache<String, String> cache, String order, String role) throws Exception {
        Path dir = Paths.get("race-" + order);
        ConsistentRedisCache<String, String> raw = raw(cache);
        if ("read".equals(role)) {
            // R1 is still blocked in another JVM. R2 must be able to load independently
            // but cannot publish a value read while both write markers are active.
            AtomicInteger calls = new AtomicInteger();
            String observed = cache.computeIfAbsent(RACE_KEY, (CacheLoader<String, String>) key -> {
                calls.incrementAndGet();
                return truth(dir);
            });
            check(calls.get() == 1 && order.substring(0, 1).equals(observed), "independent in-flight read");
            requireMiss(cache, "after in-flight read");
            return;
        }
        check("B".equals(role) || "C".equals(role), "unknown participant");
        VersionContext write = raw.beginWriteUpdate(RACE_KEY, 0, null);
        try {
            check(write.isWriteStartedWithActiveMarker() == "C".equals(role), "writer overlap " + role);
            Files.write(dir.resolve("owner-" + role), write.getOwnerId().getBytes(StandardCharsets.UTF_8));
            Files.createFile(dir.resolve("begun-" + role));
            await(dir, "commit-" + role, null);
            commit(dir, role);
            Files.createFile(dir.resolve("committed-" + role));
            await(dir, "finish-" + role, null);
            // A transport or serialization failure must not pass as a deliberate conflict.
            CacheResult result = raw.PUT(RACE_KEY, role);
            String reason = "B".equals(role) ? "version conflict" : "concurrent write in progress";
            check(result.getResultCode() == CacheResultCode.FAIL && reason.equals(result.getMessage()),
                    "unexpected PUT for " + role + ": " + result.getResultCode() + " " + result.getMessage());
            check(write.isWriteMarkerCleared(), "write did not consume its owner " + role);
        } finally {
            try {
                raw.endWriteUpdate(write);
            } finally {
                ConsistencyCacheContext.pop(write);
            }
        }
    }

    private static void joined(Process child, String role) throws Exception {
        check(child.waitFor(20, TimeUnit.SECONDS), "timeout in " + role);
        check(child.exitValue() == 0, "child failed " + role + ": " + child.exitValue());
    }

    private static void overlappingWrites(Cache<String, String> cache, StatefulRedisConnection<byte[], byte[]> redis,
                                          String port, String runId, String order) throws Exception {
        Path dir = Files.createDirectory(Paths.get("race-" + order));
        commit(dir, "A");
        String first = order.substring(0, 1);
        String last = order.substring(1);
        byte[] marker = raw(cache).writeMarkerKey(RACE_KEY);
        check(redis.sync().zcard(marker) == 0, "leaked owner at start");
        check(cache.REMOVE(RACE_KEY).isSuccess(), "reset race key");
        requireMiss(cache, "at start");
        ExecutorService reader = Executors.newSingleThreadExecutor();
        CountDownLatch captured = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Map<String, Process> children = new HashMap<>();
        try {
            Future<String> old = reader.submit(() -> cache.computeIfAbsent(RACE_KEY,
                    (CacheLoader<String, String>) key -> {
                        String snapshot = truth(dir);
                        captured.countDown();
                        check(resume.await(55, TimeUnit.SECONDS), "old read timed out");
                        return snapshot;
                    }));
            check(captured.await(5, TimeUnit.SECONDS), "R1 did not read A");
            // Always begin B then C. Vary the commit order and finish cache writes in reverse.
            int owners = 0;
            for (String role : Arrays.asList("B", "C")) {
                Process child = launch(port, runId, order, role);
                children.put(role, child);
                await(dir, "begun-" + role, child);
                owners++;
                byte[] token = Files.readAllBytes(dir.resolve("owner-" + role));
                check(redis.sync().zcard(marker) == owners && redis.sync().zscore(marker, token) != null,
                        "missing owner " + role);
            }
            for (String role : Arrays.asList(first, last)) {
                Files.createFile(dir.resolve("commit-" + role));
                await(dir, "committed-" + role, children.get(role));
                check(role.equals(truth(dir)), "unexpected commit " + role);
                check(redis.sync().zcard(marker) == 2 && !old.isDone(), "lost overlap at commit " + role);
                if (role.equals(first)) {
                    Process independent = launch(port, runId, order, "read");
                    children.put("read", independent);
                    joined(independent, "R2");
                    requireMiss(cache, "between commits");
                }
            }
            for (String role : Arrays.asList(last, first)) {
                Files.createFile(dir.resolve("finish-" + role));
                joined(children.get(role), role);
                owners--;
                byte[] token = Files.readAllBytes(dir.resolve("owner-" + role));
                check(redis.sync().zcard(marker) == owners && redis.sync().zscore(marker, token) == null,
                        "wrong owner removed by " + role);
                requireMiss(cache, "after writer " + role);
            }
            resume.countDown();
            check("A".equals(old.get(5, TimeUnit.SECONDS)), "R1 did not return its snapshot");
            requireMiss(cache, "after stale fill");
            AtomicInteger reloads = new AtomicInteger();
            String loaded = cache.computeIfAbsent(RACE_KEY, (CacheLoader<String, String>) key -> {
                reloads.incrementAndGet();
                return truth(dir);
            });
            check(last.equals(loaded) && reloads.get() == 1, "reload did not match the last commit");
            check(last.equals(cache.computeIfAbsent(RACE_KEY, key -> {
                throw new AssertionError("next request missed the reloaded value");
            })), "wrong hit after reload");
            check(loaded.equals(truth(dir)) && loaded.equals(cache.get(RACE_KEY)) && redis.sync().zcard(marker) == 0,
                    "final cache, truth or owner mismatch");
            System.out.printf("PROBE 4 JVMs key=%s begin=BC commit=%s finish=%s%s owners=0/1/2/1/0 "
                            + "R1=A R2=%s staleFill=miss reloads=1 truth=hit=%s%n",
                    RACE_KEY, order, last, first, first, loaded);
        } finally {
            resume.countDown();
            reader.shutdownNow();
            for (Process child : children.values()) {
                if (child.isAlive()) child.destroyForcibly();
            }
        }
    }

    private static void probeReaders(Cache<String, String> cache, String port, String runId, boolean controls) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(KEYS.length * 2);
        CountDownLatch loaded = new CountDownLatch(KEYS.length);
        CountDownLatch release = new CountDownLatch(1);
        Map<String, AtomicInteger> reloads = new ConcurrentHashMap<>();
        List<Future<String>> early = new ArrayList<>();
        List<Future<String>> late = new ArrayList<>();
        try {
            for (String key : KEYS) {
                early.add(pool.submit(() -> cache.computeIfAbsent(key, (CacheLoader<String, String>) k -> {
                    loaded.countDown();
                    check(release.await(60, TimeUnit.SECONDS), "timed out holding " + k);
                    return "A-" + k;
                })));
            }
            check(loaded.await(10, TimeUnit.SECONDS), "first reads did not all reach their loaders");
            startWriter(port, runId, controls);

            List<Thread> readers = new CopyOnWriteArrayList<>();
            int expectedWaiters = 0;
            for (String key : KEYS) {
                boolean published = action(key, controls) == Write.PUT_ONLY;
                if (!published) {
                    check(cache.GET(key).getResultCode() == CacheResultCode.NOT_EXISTS, "expected miss " + key);
                    expectedWaiters++;
                }
                reloads.put(key, new AtomicInteger());
                late.add(pool.submit(() -> {
                    if (!published) readers.add(Thread.currentThread());
                    return cache.computeIfAbsent(key, k -> {
                        reloads.get(k).incrementAndGet();
                        return "B-" + k;
                    });
                }));
                if (published) {
                    check(("B-" + key).equals(late.get(late.size() - 1).get(5, TimeUnit.SECONDS)),
                            "published key should be an immediate hit: " + key);
                }
            }
            // Require real contention. A late request arriving after release would not exercise sharing.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while (readers.stream().filter(CrossProcessProbe::waitingForLoad).count() != expectedWaiters) {
                check(System.nanoTime() < deadline, "late readers did not all wait for the first loads");
                Thread.sleep(2);
            }
            release.countDown();
            for (int i = 0; i < KEYS.length; i++) {
                String key = KEYS[i];
                Write mode = action(key, controls);
                String expected = (mode == Write.NONE ? "A-" : "B-") + key;
                int expectedLoads = mode == Write.PUT_REMOVE || mode == Write.REMOVE_ONLY ? 1 : 0;
                check(("A-" + key).equals(early.get(i).get(5, TimeUnit.SECONDS)), "first read " + key);
                check(expected.equals(late.get(i).get(5, TimeUnit.SECONDS)), "late read " + key);
                check(expected.equals(cache.get(key)), "published value " + key);
                check(reloads.get(key).get() == expectedLoads, "wrong reload count for " + key);
            }
            System.out.println(controls
                    ? "PROBE Controls 6/6: REMOVE-only=2, PUT-only=1, untouched=3"
                    : "PROBE Reader JVM 6/6: R1=A, R2=B, Redis=B, one reload per key");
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
