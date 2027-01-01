package com.qingteng.cacheenhance.lab;

import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.ByteArrayCodec;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/** Redis footprint and fixed-concurrency, fully warmed hit traffic across independent clients. */
public final class ScaleProbe {
    private static final String[] BACKENDS = {"aside", "lettuce", "consistency"};
    private static final byte[] VALUE = new byte[256];
    private static final int BATCH = 512;
    private static final int HOT_KEYS = 128;
    private static final String BULK =
            "for i=1,#KEYS do redis.call('psetex',KEYS[i],ARGV[1],ARGV[2]) end return #KEYS";

    static {
        new Random(20270101).nextBytes(VALUE);
    }

    private static void require(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }

    private static int setting(String name, int fallback) {
        return Integer.parseInt(System.getenv().getOrDefault(name, Integer.toString(fallback)));
    }

    private static String prefix() {
        return "lab:" + UUID.randomUUID().toString().substring(0, 12) + ":";
    }

    private static String key(String prefix, int i) {
        return prefix + (1000000 + i); // 24 bytes at every tested cardinality.
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }

    private static long field(String info, String name) {
        for (String line : info.split("\\r?\\n")) {
            if (line.startsWith(name + ":")) return Long.parseLong(line.substring(name.length() + 1));
        }
        throw new AssertionError("Missing Redis INFO field " + name);
    }

    private static PrintWriter csv(String file) throws Exception {
        return new PrintWriter(Files.newBufferedWriter(Paths.get(System.getenv("CACHE_LAB_OUT"), file)));
    }

    private static Benchmark.Store[] stores(RedisClient client, StatefulRedisConnection<byte[], byte[]> connection) {
        Benchmark.Store[] result = new Benchmark.Store[BACKENDS.length];
        for (int i = 0; i < result.length; i++) result[i] = new Benchmark.Store(BACKENDS[i], client, connection);
        return result;
    }

    /** Repeat the exact payload and expiry policy of a real PUT. Never use this path to measure PUT speed. */
    private static final class Template {
        final byte[] value;
        final long ttl;
        final String encoding;

        Template(RedisCommands<byte[], byte[]> redis, byte[] k) {
            value = redis.get(k);
            ttl = redis.pttl(k);
            encoding = redis.objectEncoding(k);
            require(value != null && ttl > 0 && encoding != null, "Invalid PUT template");
        }

        void copy(RedisCommands<byte[], byte[]> redis, byte[][] keys) {
            Long copied = redis.eval(BULK, ScriptOutputType.INTEGER, keys, bytes(Long.toString(ttl)), value);
            require(copied == keys.length, "Incomplete memory batch");
        }

        void verify(RedisCommands<byte[], byte[]> redis, byte[] k) {
            long remaining = redis.pttl(k);
            require(remaining > 0 && remaining <= ttl && encoding.equals(redis.objectEncoding(k))
                    && Arrays.equals(value, redis.get(k)), "Replica differs from PUT template");
        }
    }

    // All groups overwrite the same key set. Adding the version keys last avoids
    // polluting the controls with metadata and avoids dictionary-shrink artifacts.
    public static void memory() throws Exception {
        int count = setting("CACHE_LAB_KEYS", 10000);
        require(count > 0 && count <= 1000000, "CACHE_LAB_KEYS must be 1..1000000");
        String prefix = prefix();
        RedisClient client = RedisClient.create(System.getenv("JETCACHE_REDIS_URI"));
        try (StatefulRedisConnection<byte[], byte[]> c = client.connect(ByteArrayCodec.INSTANCE);
             PrintWriter out = csv("memory.csv")) {
            RedisCommands<byte[], byte[]> r = c.sync();
            Benchmark.Store[] stores = stores(client, c);
            long initial = r.dbsize();
            Template[] values = new Template[stores.length];
            Template version = null;
            String sample = key(prefix, 0);
            try {
                for (int i = 0; i < stores.length; i++) {
                    stores[i].put(sample, VALUE);
                    require(Arrays.equals(stores[i].get(sample), VALUE), "Template GET failed");
                    values[i] = new Template(r, bytes(sample));
                    require(values[i].value.length == values[0].value.length, "Unequal encoded value sizes");
                    byte[] v = stores[i].versionKey(sample);
                    require((v != null) == (i == stores.length - 1), "Unexpected version layout");
                    if (v != null) {
                        version = new Template(r, v);
                        r.del(v);
                    }
                    r.del(bytes(sample));
                }
                require(r.dbsize() == initial, "Sample leaked metadata");
                values[0].copy(r, new byte[][]{bytes(sample)}); // prime the bulk script cache
                r.del(bytes(sample));
                long before = field(r.info("memory"), "used_memory");
                out.println("backend,keys,payload_bytes,key_bytes,value_bytes,physical_keys,baseline_bytes,used_bytes,delta_bytes,bytes_per_key");
                for (int i = 0; i < stores.length; i++) {
                    Benchmark.Store store = stores[i];
                    boolean enhanced = store.versionKey(sample) != null;
                    for (int offset = 0; offset < count; offset += BATCH) {
                        byte[][] keys = new byte[Math.min(count - offset, BATCH)][];
                        for (int j = 0; j < keys.length; j++) keys[j] = bytes(key(prefix, offset + j));
                        values[i].copy(r, keys);
                        if (enhanced) {
                            for (int j = 0; j < keys.length; j++) keys[j] = store.versionKey(key(prefix, offset + j));
                            version.copy(r, keys);
                        }
                    }
                    for (int j : new int[]{0, count / 2, count - 1}) {
                        String k = key(prefix, j);
                        values[i].verify(r, bytes(k));
                        if (enhanced) version.verify(r, store.versionKey(k));
                        require(Arrays.equals(store.get(k), VALUE), "Populated value unreadable");
                    }
                    store.checkErrors();
                    long physical = r.dbsize() - initial;
                    require(physical == (enhanced ? 2L : 1L) * count, "Unexpected key count or eviction");
                    long used = field(r.info("memory"), "used_memory");
                    out.printf(Locale.ROOT, "%s,%d,%d,%d,%d,%d,%d,%d,%d,%.2f%n", BACKENDS[i], count, VALUE.length,
                            bytes(sample).length, values[i].value.length, physical, before, used, used - before,
                            (used - before) / (double) count);
                    require(!out.checkError(), "Failed to write memory.csv");
                    System.out.printf("MEMORY backend=%s keys=%d physical=%d deltaBytes=%d%n",
                            BACKENDS[i], count, physical, used - before);
                }
            } finally {
                clear(r, stores[stores.length - 1], prefix, count);
            }
            require(r.dbsize() == initial, "Memory probe leaked keys");
        } finally {
            client.shutdown();
        }
    }

    private static void clear(RedisCommands<byte[], byte[]> r, Benchmark.Store enhanced, String prefix, int count) {
        for (int offset = 0; offset < count; offset += BATCH) {
            byte[][] keys = new byte[2 * Math.min(count - offset, BATCH)][];
            for (int j = 0; j < keys.length; j += 2) {
                String k = key(prefix, offset + j / 2);
                keys[j] = bytes(k);
                keys[j + 1] = enhanced.versionKey(k);
            }
            r.del(keys);
        }
    }

    /** Starts two JVMs once. Only the first receives work during the single-client trials. */
    public static void multi() throws Exception {
        int ops = setting("CACHE_LAB_OPS", 5000);
        int threads = setting("CACHE_LAB_THREADS", 8);
        int rounds = setting("CACHE_LAB_ROUNDS", 3);
        require(threads >= 2 && threads <= 256 && ops >= threads && rounds >= 1, "Invalid multi-JVM load settings");
        RedisClient client = RedisClient.create(System.getenv("JETCACHE_REDIS_URI"));
        try (StatefulRedisConnection<byte[], byte[]> c = client.connect(ByteArrayCodec.INSTANCE);
             PrintWriter out = csv("multi.csv");
             Worker first = new Worker(); Worker second = new Worker()) {
            Benchmark.Store[] stores = stores(client, c);
            Worker[] pair = {first, second};
            out.println("round,backend,jvms,threads,payload_bytes,ops,seconds,ops_s,p50_us,p95_us,p99_us,redis_hits,redis_misses");
            for (int round = 0; round < rounds; round++) {
                for (int i = 0; i < BACKENDS.length; i++) {
                    int group = (i + round) % BACKENDS.length;
                    String prefix = prefix();
                    try {
                        for (int j = 0; j < HOT_KEYS; j++) stores[group].put(key(prefix, j), VALUE);
                        for (int t = 0; t < 2; t++) {
                            int clients = 1 + ((round + i + t) % 2);
                            measure(c.sync(), out, Arrays.copyOf(pair, clients), group, prefix, round + 1, threads, ops);
                        }
                        stores[group].checkErrors();
                    } finally {
                        clear(c.sync(), stores[stores.length - 1], prefix, HOT_KEYS);
                    }
                }
            }
        } finally {
            client.shutdown();
        }
    }

    private static void measure(RedisCommands<byte[], byte[]> redis, PrintWriter out, Worker[] workers,
                                int group, String prefix, int round, int threads, int ops) throws Exception {
        long[] samples = new long[ops];
        for (int i = 0; i < workers.length; i++) {
            Worker w = workers[i];
            int from = i * threads / workers.length;
            int to = (i + 1) * threads / workers.length;
            w.out.writeInt(group);
            w.out.writeUTF(prefix);
            w.out.writeInt(to - from);
            w.out.writeInt((int) ((long) to * ops / threads - (long) from * ops / threads));
            w.out.flush();
        }
        for (Worker w : workers) require(w.in.readBoolean(), "Worker not ready");
        String before = redis.info("stats");
        // A single parent clock includes barrier overhead, excluding process startup,
        // connection setup, warmup and the transfer of individual latency samples.
        long start = System.nanoTime();
        for (Worker w : workers) {
            w.out.writeBoolean(true);
            w.out.flush();
        }
        for (Worker w : workers) require(w.in.readBoolean(), "Worker failed");
        double seconds = (System.nanoTime() - start) * 1e-9;
        String after = redis.info("stats");
        long hits = field(after, "keyspace_hits") - field(before, "keyspace_hits");
        long misses = field(after, "keyspace_misses") - field(before, "keyspace_misses");
        require(hits == ops && misses == 0, "Unexpected Redis traffic: hits=" + hits + " misses=" + misses);
        int n = 0;
        for (Worker w : workers) {
            int count = w.in.readInt();
            for (int i = 0; i < count; i++) samples[n++] = w.in.readLong();
        }
        require(n == ops, "Incomplete latency sample");
        Arrays.sort(samples);
        out.printf(Locale.ROOT, "%d,%s,%d,%d,%d,%d,%.6f,%.2f,%.2f,%.2f,%.2f,%d,%d%n", round, BACKENDS[group],
                workers.length, threads, VALUE.length, ops, seconds, ops / seconds,
                percentile(samples, 50), percentile(samples, 95), percentile(samples, 99), hits, misses);
        require(!out.checkError(), "Failed to write multi.csv");
        System.out.printf(Locale.ROOT, "MULTI round=%d backend=%s jvms=%d threads=%d hits=%d ops_s=%.2f%n",
                round, BACKENDS[group], workers.length, threads, hits, ops / seconds);
    }

    private static double percentile(long[] sorted, int p) {
        return sorted[(int) Math.ceil(sorted.length * (p / 100.0)) - 1] / 1000.0;
    }

    private static final class Worker implements AutoCloseable {
        final Process child;
        final Socket socket;
        final DataInputStream in;
        final DataOutputStream out;

        Worker() throws Exception {
            try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
                server.setSoTimeout(30000);
                child = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                        "-XX:ActiveProcessorCount=2", "-cp", System.getProperty("java.class.path"),
                        ScaleProbe.class.getName(), Integer.toString(server.getLocalPort())).inheritIO().start();
                try {
                    socket = server.accept();
                    socket.setSoTimeout(120000);
                    socket.setTcpNoDelay(true);
                    in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
                    out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
                } catch (Exception e) {
                    child.destroyForcibly();
                    throw e;
                }
            }
        }

        @Override
        public void close() throws Exception {
            try {
                out.writeInt(-1);
                out.flush();
                require(child.waitFor(15, TimeUnit.SECONDS) && child.exitValue() == 0, "Worker shutdown failed");
            } finally {
                if (child.isAlive()) child.destroyForcibly();
                socket.close();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        RedisClient client = RedisClient.create(System.getenv("JETCACHE_REDIS_URI"));
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), Integer.parseInt(args[0]));
             StatefulRedisConnection<byte[], byte[]> c = client.connect(ByteArrayCodec.INSTANCE)) {
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(300000);
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            Benchmark.Store[] stores = stores(client, c);
            for (int group; (group = in.readInt()) != -1; ) {
                serve(stores[group], in.readUTF(), in.readInt(), in.readInt(), in, out);
            }
        } finally {
            client.shutdown();
        }
    }

    private static void serve(Benchmark.Store store, String prefix, int threads, int ops,
                              DataInputStream in, DataOutputStream out) throws Exception {
        long[] samples = new long[ops];
        String[] keys = new String[HOT_KEYS];
        for (int i = 0; i < keys.length; i++) keys[i] = key(prefix, i);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        Future<?>[] tasks = new Future<?>[threads];
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        try {
            for (int i = 0; i < threads; i++) {
                int index = i;
                tasks[i] = pool.submit(() -> {
                    try {
                        for (int j = 0; j < 256; j++) {
                            require(Arrays.equals(VALUE, store.get(keys[j % keys.length])), "Warmup missed");
                        }
                    } finally {
                        ready.countDown();
                    }
                    require(go.await(90, TimeUnit.SECONDS), "No start signal");
                    for (int j = index; j < ops; j += threads) {
                        String k = keys[j % keys.length];
                        long start = System.nanoTime();
                        byte[] value = store.get(k);
                        samples[j] = System.nanoTime() - start;
                        require(Arrays.equals(VALUE, value), "Unexpected cache value");
                    }
                    return null;
                });
            }
            require(ready.await(90, TimeUnit.SECONDS), "Warmup timed out");
            for (Future<?> task : tasks) if (task.isDone()) task.get();
            out.writeBoolean(true);
            out.flush();
            require(in.readBoolean(), "Missing start signal");
            go.countDown();
            for (Future<?> task : tasks) task.get(90, TimeUnit.SECONDS);
            store.checkErrors();
            out.writeBoolean(true);
            out.flush();
            out.writeInt(ops);
            for (long sample : samples) out.writeLong(sample);
            out.flush();
        } finally {
            pool.shutdownNow();
        }
    }
}
