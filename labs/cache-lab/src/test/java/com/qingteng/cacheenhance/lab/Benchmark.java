package com.qingteng.cacheenhance.lab;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.CacheValueHolder;
import com.alicp.jetcache.event.CacheGetEvent;
import com.alicp.jetcache.event.CachePutEvent;
import com.alicp.jetcache.redis.lettuce.RedisLettuceCacheBuilder;
import com.alicp.jetcache.support.JavaValueDecoder;
import com.alicp.jetcache.support.JavaValueEncoder;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheBuilder;
import com.qingteng.cacheenhance.jetcache.consistency.core.VersionKeyGenerator;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.ByteArrayCodec;

import java.io.BufferedWriter;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

/** Closed-loop Redis comparison. The authoritative value is in process, not a SQL timing. */
public final class Benchmark {
    private static final String[] BACKENDS = {"aside", "lettuce", "consistency"};
    private static final long TTL = TimeUnit.HOURS.toMillis(1);

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static byte[] bytes(String key) {
        return key.getBytes(StandardCharsets.UTF_8);
    }

    /** One connection, one codec, identical Redis keys and TTL on all three paths. */
    static final class Store {
        private final RedisCommands<byte[], byte[]> redis;
        private final Cache<String, byte[]> cache;
        private final String versionPrefix;
        private final LongAdder hits = new LongAdder();
        private final LongAdder misses = new LongAdder();
        private final LongAdder puts = new LongAdder();
        private final LongAdder rejected = new LongAdder();
        private final AtomicReference<String> error = new AtomicReference<>();

        Store(String backend, RedisClient client, StatefulRedisConnection<byte[], byte[]> connection) {
            redis = connection.sync();
            if ("aside".equals(backend)) {
                cache = null;
                versionPrefix = null;
                return;
            }
            RedisLettuceCacheBuilder<?> builder;
            if ("consistency".equals(backend)) {
                ConsistencyRedisCacheBuilder<?> enhanced =
                        ConsistencyRedisCacheBuilder.createConsistencyRedisCacheBuilder();
                enhanced.getConfig().setRedisExecutor(new LettuceConsistencyRedisExecutor(redis));
                versionPrefix = enhanced.getConfig().getVersionKeyPrefix();
                builder = enhanced;
            } else {
                require("lettuce".equals(backend), "Unknown backend " + backend);
                builder = RedisLettuceCacheBuilder.createRedisLettuceCacheBuilder();
                versionPrefix = null;
            }
            builder.setRedisClient(client);
            builder.setConnection(connection);
            builder.setKeyPrefix("");
            builder.setExpireAfterWriteInMillis(TTL);
            builder.setValueEncoder(JavaValueEncoder.INSTANCE);
            builder.setValueDecoder(JavaValueDecoder.INSTANCE);
            builder.getConfig().setCachePenetrationProtect(true);
            // computeIfAbsent can return the loader result even if a cache operation failed.
            builder.addMonitor(event -> {
                if (event instanceof CacheGetEvent) {
                    CacheResult result = ((CacheGetEvent) event).getResult();
                    if (result.isSuccess()) hits.increment();
                    else if (result.getResultCode() == CacheResultCode.NOT_EXISTS) misses.increment();
                    else error.compareAndSet(null, "GET " + result.getMessage());
                } else if (event instanceof CachePutEvent) {
                    CacheResult result = ((CachePutEvent) event).getResult();
                    if (!result.isSuccess()) {
                        if (versionPrefix != null && "version conflict".equals(result.getMessage())) {
                            rejected.increment();
                        } else {
                            error.compareAndSet(null, "PUT " + result.getMessage());
                        }
                    }
                    puts.increment();
                }
            });
            cache = builder.buildCache();
        }

        byte[] versionKey(String key) {
            return versionPrefix == null ? null : VersionKeyGenerator.versionKey(bytes(key), versionPrefix);
        }

        byte[] get(String key) {
            if (cache != null) {
                CacheGetResult<byte[]> result = cache.GET(key);
                if (result.getResultCode() == CacheResultCode.NOT_EXISTS) return null;
                if (!result.isSuccess()) throw new AssertionError("GET failed " + result.getMessage());
                return result.getValue();
            }
            byte[] raw = redis.get(bytes(key));
            if (raw == null) {
                misses.increment();
                return null;
            }
            CacheValueHolder<?> holder = (CacheValueHolder<?>) JavaValueDecoder.INSTANCE.apply(raw);
            require(holder.getExpireTime() > System.currentTimeMillis(), "Unexpected expiry");
            hits.increment();
            return (byte[]) holder.getValue();
        }

        void put(String key, byte[] value) {
            if (cache != null) {
                CacheResult result = cache.PUT(key, value);
                if (!result.isSuccess()) throw new AssertionError("PUT failed " + result.getMessage());
            } else {
                byte[] raw = JavaValueEncoder.INSTANCE.apply(new CacheValueHolder<>(value, TTL));
                require("OK".equals(redis.psetex(bytes(key), TTL, raw)), "PSETEX failed");
                puts.increment();
            }
        }

        byte[] read(String key, Function<String, byte[]> loader) {
            if (cache != null) return cache.computeIfAbsent(key, loader);
            byte[] value = get(key);
            if (value == null) {
                value = loader.apply(key);
                put(key, value);
            }
            return value;
        }

        void invalidate(String key) {
            if (cache == null) {
                redis.del(bytes(key));
            } else {
                CacheResult result = cache.REMOVE(key);
                if (!result.isSuccess() && result.getResultCode() != CacheResultCode.NOT_EXISTS) {
                    throw new AssertionError("REMOVE failed " + result.getMessage());
                }
            }
        }

        void checkErrors() {
            if (error.get() != null) throw new AssertionError(error.get());
        }

        // Native JetCache dispatches monitors asynchronously. Wait outside the timed interval.
        private void awaitEvents(long expectedGets, long expectedPuts) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (puts.sum() < expectedPuts || hits.sum() + misses.sum() < expectedGets) {
                checkErrors();
                require(System.nanoTime() < deadline, "Missing JetCache monitor events");
                Thread.sleep(1);
            }
            checkErrors();
        }
    }

    private enum Scenario {
        hit(256, 0), hit_large(4096, 0), read99(256, 1), read90(256, 10),
        hot90(256, 10), cold_wave(256, 0);

        final int size;
        final int percentWrites;

        Scenario(int size, int percentWrites) {
            this.size = size;
            this.percentWrites = percentWrites;
        }
    }

    private static int option(String name, int defaultValue) {
        int n = Integer.parseInt(System.getenv().getOrDefault(name, String.valueOf(defaultValue)));
        require(n > 0, name + " must be positive");
        return n;
    }

    public static void run() throws Exception {
        int threads = option("CACHE_LAB_THREADS", 8);
        int ops = option("CACHE_LAB_OPS", 5000);
        int rounds = option("CACHE_LAB_ROUNDS", 3);
        require(ops >= 100 && threads <= ops, "Use at least 100 ops and no more threads than ops");
        RedisClient client = RedisClient.create(System.getenv("JETCACHE_REDIS_URI"));
        ExecutorService workers = Executors.newFixedThreadPool(threads);
        try (StatefulRedisConnection<byte[], byte[]> connection = client.connect(ByteArrayCodec.INSTANCE);
             BufferedWriter csv = Files.newBufferedWriter(Paths.get(System.getenv("CACHE_LAB_OUT"), "benchmark.csv"))) {
            csv.write("round,workload,backend,payload_bytes,threads,ops,reads,writes,cache_hits,cache_misses,"
                    + "loaders,rejected_fills,errors,seconds,ops_s,p50_us,p95_us,p99_us,redis_cpu_s,"
                    + "redis_commands,redis_hits,redis_misses,used_memory_bytes,stale_keys\n");
            for (int round = 0; round <= rounds; round++) {
                for (Scenario scenario : Scenario.values()) {
                    int count = round == 0 ? Math.min(ops, 1000) : ops;
                    Plan plan = new Plan(scenario, threads, count, round);
                    for (int j = 0; j < BACKENDS.length; j++) {
                        String backend = BACKENDS[(j + round + scenario.ordinal()) % BACKENDS.length];
                        String row = plan.measure(workers, backend, new Store(backend, client, connection));
                        if (round > 0) {
                            csv.write(row);
                            csv.newLine();
                            csv.flush();
                            System.out.println("BENCH " + row);
                        }
                    }
                }
            }
        } finally {
            workers.shutdownNow();
            client.shutdown();
        }
    }

    private static byte[] value(int key, int revision, int size) {
        return ByteBuffer.allocate(size).putInt(key).putInt(revision).array();
    }

    /** Same precomputed stream per worker across all backends. Thread scheduling can still differ. */
    private static final class Plan {
        final Scenario scenario;
        final int threads, ops, round, writes;
        final boolean waves;
        final int[] index;
        final boolean[] write;
        final String[] keys;

        Plan(Scenario scenario, int threads, int requested, int round) {
            this.scenario = scenario;
            this.threads = threads;
            this.round = round;
            waves = scenario == Scenario.cold_wave;
            int batches = Math.min(round == 0 ? 8 : 48, Math.max(1, requested / threads));
            ops = waves ? batches * threads : requested;
            keys = new String[waves ? batches : scenario == Scenario.hot90 ? 1 : 128];
            String prefix = "benchmark:" + UUID.randomUUID() + ":";
            for (int k = 0; k < keys.length; k++) keys[k] = prefix + k;
            index = new int[ops];
            write = new boolean[ops];
            writes = (int) (ops * (long) scenario.percentWrites / 100);
            Random rng = new Random(20270101L + round);
            Arrays.fill(write, 0, writes, true);
            for (int i = ops - 1; i >= 0; i--) {
                index[i] = waves ? i / threads : rng.nextInt(keys.length);
                int j = rng.nextInt(i + 1);
                boolean tmp = write[j];
                write[j] = write[i];
                write[i] = tmp;
            }
        }

        String measure(ExecutorService workers, String backend, Store store) throws Exception {
            AtomicReferenceArray<byte[]> source = new AtomicReferenceArray<>(keys.length);
            for (int k = 0; k < keys.length; k++) {
                source.set(k, value(k, 0, scenario.size));
                if (!waves) store.put(keys[k], source.get(k));
            }
            store.awaitEvents(0, waves ? 0 : keys.length);
            long seeded = store.puts.sum();
            long[] latencies = new long[ops];
            LongAdder loads = new LongAdder();
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch start = new CountDownLatch(1);
            CyclicBarrier wave = new CyclicBarrier(threads);
            List<Future<?>> futures = new ArrayList<>();
            for (int n = 0; n < threads; n++) {
                int worker = n;
                futures.add(workers.submit(() -> {
                    ready.countDown();
                    require(start.await(20, TimeUnit.SECONDS), "Start timed out");
                    for (int i = worker; i < ops; i += threads) {
                        if (waves) wave.await(15, TimeUnit.SECONDS);
                        int k = index[i];
                        long begin = System.nanoTime();
                        if (write[i]) {
                            source.set(k, value(k, i + 1, scenario.size));
                            store.invalidate(keys[k]);
                        } else {
                            byte[] result = store.read(keys[k], ignored -> {
                                loads.increment();
                                if (waves) {
                                    try {
                                        Thread.sleep(3);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        throw new IllegalStateException(e);
                                    }
                                }
                                return source.get(k);
                            });
                            require(result != null && result.length == scenario.size && ByteBuffer.wrap(result).getInt() == k,
                                    "Missing or wrong-key payload");
                        }
                        latencies[i] = System.nanoTime() - begin;
                    }
                    return null;
                }));
            }
            require(ready.await(10, TimeUnit.SECONDS), "Workers not ready");
            Stats before = new Stats(store.redis.info("all"));
            long begin = System.nanoTime();
            start.countDown();
            for (Future<?> future : futures) future.get(5, TimeUnit.MINUTES);
            double seconds = (System.nanoTime() - begin) / 1e9;
            Stats after = new Stats(store.redis.info("all"));
            long loaders = loads.sum();
            long expectedGets = "lettuce".equals(backend) ? after.gets - before.gets : ops - writes;
            store.awaitEvents(expectedGets, seeded + loaders);
            long hits = store.hits.sum(), misses = store.misses.sum();
            long rejected = store.rejected.sum();
            long errors = after.errors - before.errors;
            require(errors == 0 && after.evicted == before.evicted, "Redis error or eviction");
            require(hits + misses >= ops - writes, "Missing GETs");
            if (waves) {
                require(loaders >= keys.length && loaders <= ops, "Impossible wave load count");
                if (!"aside".equals(backend)) require(loaders == keys.length, "Load protection failed");
            } else if (writes == 0) {
                require(loaders == 0 && hits == ops && misses == 0, "Primed hit test missed");
            }

            int stale = verifyAndClean(store, source);
            Arrays.sort(latencies);
            return String.format(Locale.ROOT,
                    "%d,%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.6f,%.2f,%.2f,%.2f,%.2f,%.6f,%d,%d,%d,%d,%d",
                    round, scenario, backend, scenario.size, threads, ops, ops - writes, writes, hits, misses,
                    loaders, rejected, errors, seconds, ops / seconds, micros(latencies, 50), micros(latencies, 95),
                    micros(latencies, 99), after.cpu - before.cpu, after.commands - before.commands - 1,
                    after.hits - before.hits, after.misses - before.misses, after.used, stale);
        }

        // Inspect before a fresh load can repair an empty key. Baseline races are recorded, not hidden.
        private int verifyAndClean(Store store, AtomicReferenceArray<byte[]> source) {
            int stale = 0;
            List<byte[]> cleanup = new ArrayList<>();
            for (int k = 0; k < keys.length; k++) {
                String key = keys[k];
                byte[] expected = source.get(k);
                byte[] raw = store.redis.get(bytes(key));
                require(raw != null || writes > 0, "A read-only workload lost a value");
                if (raw != null) {
                    Object cached = ((CacheValueHolder<?>) JavaValueDecoder.INSTANCE.apply(raw)).getValue();
                    if (!Arrays.equals(expected, (byte[]) cached)) {
                        require(store.versionPrefix == null && writes > 0, "Stale enhanced value for " + key);
                        stale++;
                        store.invalidate(key);
                        raw = null;
                    }
                }
                if (raw == null) {
                    require(Arrays.equals(expected, store.read(key, ignored -> expected)), "Reload returned wrong value");
                    require(Arrays.equals(expected, store.get(key)), "Reload could not repopulate Redis");
                }
                cleanup.add(bytes(key));
                if (store.versionPrefix != null) cleanup.add(store.versionKey(key));
            }
            store.checkErrors();
            store.redis.del(cleanup.toArray(new byte[0][]));
            return stale;
        }
    }

    private static double micros(long[] sorted, int percentile) {
        return sorted[(int) Math.ceil(sorted.length * (percentile / 100.0)) - 1] / 1000.0;
    }

    /** Redis INFO deltas cover the entire exclusive Redis process, including nested Lua commands. */
    private static final class Stats {
        final long commands, hits, misses, evicted, errors, used, gets;
        final double cpu;

        Stats(String info) {
            java.util.Properties p = new java.util.Properties();
            for (String line : info.split("\\r?\\n")) {
                int i = line.indexOf(':');
                if (i > 0) p.setProperty(line.substring(0, i), line.substring(i + 1));
            }
            cpu = Double.parseDouble(p.getProperty("used_cpu_sys")) + Double.parseDouble(p.getProperty("used_cpu_user"));
            commands = Long.parseLong(p.getProperty("total_commands_processed"));
            hits = Long.parseLong(p.getProperty("keyspace_hits"));
            misses = Long.parseLong(p.getProperty("keyspace_misses"));
            evicted = Long.parseLong(p.getProperty("evicted_keys"));
            errors = Long.parseLong(p.getProperty("total_error_replies"));
            used = Long.parseLong(p.getProperty("used_memory"));
            String get = p.getProperty("cmdstat_get", "calls=0");
            gets = Long.parseLong(get.substring("calls=".length()).split(",")[0]);
        }
    }
}
