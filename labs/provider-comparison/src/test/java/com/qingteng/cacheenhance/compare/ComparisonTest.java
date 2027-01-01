package com.qingteng.cacheenhance.compare;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.BufferedWriter;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/** Observe the actual AOP paths. Incorrect cache values are measurements, setup failures abort the run. */
public class ComparisonTest {
    private static final int DEADLINE = 20;
    private final ExecutorService pool = Executors.newFixedThreadPool(2);
    private JdbcTemplate db;
    private Adapter cache;
    private BufferedWriter csv;
    private String prefix;

    private static HikariDataSource source(String isolation) {
        HikariDataSource ds = new HikariDataSource();
        ds.setJdbcUrl(System.getenv("CACHE_LAB_JDBC_URL"));
        ds.setUsername(System.getenv("CACHE_LAB_DB_USER"));
        ds.setPassword(System.getenv("CACHE_LAB_DB_PASSWORD"));
        ds.setMaximumPoolSize(5);
        ds.setMinimumIdle(1);
        ds.setConnectionTimeout(10000);
        ds.setTransactionIsolation("TRANSACTION_" + isolation);
        ds.addDataSourceProperty("socketTimeout", "30000");
        assertEquals(isolation.replace('_', '-'),
                new JdbcTemplate(ds).queryForObject("SELECT @@session.transaction_isolation", String.class));
        return ds;
    }

    private static Adapter open(String provider, HikariDataSource ds) {
        return provider.startsWith("jetcache") || provider.equals("cacheenhance")
                ? JetAdapter.open(provider, ds) : SpringAdapter.open(provider, ds);
    }

    /** B commits on the driver, C commits in this JVM while B's afterCommit is held. */
    public static void main(String[] args) throws Exception {
        try (HikariDataSource ds = source(args[1]); Adapter writer = open(args[0], ds);
             Socket socket = new Socket(InetAddress.getLoopbackAddress(), Integer.parseInt(args[2]))) {
            socket.setSoTimeout(60000);
            DataInputStream in = new DataInputStream(socket.getInputStream());
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            out.writeUTF("ready");
            for (String key = in.readUTF(); !key.isEmpty(); key = in.readUTF()) {
                // Require a hit on the same physical entry primed in the other process.
                int before = writer.loads();
                assertEquals("A", writer.read(key, null));
                assertEquals(before, writer.loads(), "the two JVMs did not share a cache");
                out.writeUTF("shared");
                assertEquals("commit", in.readUTF());
                assertEquals("C", writer.update(key, "C", false, null));
                out.writeUTF(value(writer.peek(key)));
            }
        }
    }

    @Test
    void compare() throws Exception {
        int rounds = Integer.parseInt(System.getenv("CACHE_LAB_ROUNDS"));
        try (BufferedWriter file = Files.newBufferedWriter(Paths.get(System.getenv("CACHE_LAB_OUT"), "compare.csv"))) {
            csv = file;
            csv.write("provider,isolation,round,scenario,ordering,db,after_writer,after_race,next,reloads,second,after_reads,r1,r2,r2_window\n");
            for (String isolation : new String[]{"READ_COMMITTED", "REPEATABLE_READ"}) {
                try (HikariDataSource ds = source(isolation)) {
                    db = new JdbcTemplate(ds);
                    Files.write(Paths.get(System.getenv("CACHE_LAB_OUT"), "mysql-version.txt"),
                            java.util.Collections.singletonList(db.queryForObject("SELECT VERSION()", String.class)));
                    db.execute("CREATE TABLE IF NOT EXISTS cache_compare (id VARCHAR(128) PRIMARY KEY, label VARCHAR(8) NOT NULL) ENGINE=InnoDB");
                    for (String provider : System.getenv("CACHE_COMPARE_PROVIDERS").split(",")) {
                        System.out.println("COMPARE " + provider + " " + isolation);
                        try (Adapter integration = open(provider, ds)) {
                            cache = integration;
                            for (int i = 1; i <= rounds; i++) {
                                prefix = provider + "," + isolation + "," + i + ",";
                                sequential();
                                race(false, false);
                                race(true, false);
                                race(true, true);
                                rollback();
                                committedWithError();
                            }
                            if (!(provider.startsWith("caffeine") || provider.startsWith("ehcache"))) {
                                reverseWrites(provider, isolation, rounds);
                            }
                        }
                    }
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private String key() {
        String id = UUID.randomUUID().toString();
        assertEquals(1, db.update("INSERT INTO cache_compare VALUES (?, 'A')", id));
        return id;
    }

    private String truth(String id) {
        return db.queryForObject("SELECT label FROM cache_compare WHERE id=?", String.class, id);
    }

    private static String value(String v) { return v == null ? "MISS" : v; }

    private void measure(String scenario, String id, String order, String expectedDb, String writerCache)
            throws Exception {
        measure(scenario, id, order, expectedDb, writerCache, "-", "-", "-");
    }

    private void measure(String scenario, String id, String order, String expectedDb, String writerCache,
                         String old, String during, String r2Window) throws Exception {
        assertEquals(expectedDb, truth(id));
        String raw = value(cache.peek(id));
        int before = cache.loads();
        String next = cache.read(id, null);
        String second = cache.read(id, null);
        int reloads = cache.loads() - before;
        String row = String.join(",", scenario, order, expectedDb, writerCache, raw, next,
                Integer.toString(reloads), second, value(cache.peek(id)), old, during, r2Window);
        csv.write(prefix + row + "\n");
        csv.flush();
        System.out.println("OBSERVED " + prefix + row);
    }

    private void prime(String id) {
        int before = cache.loads();
        assertEquals("A", cache.read(id, null));
        assertEquals("A", cache.read(id, null));
        assertEquals(1, cache.loads() - before, "expected exactly one load followed by a hit");
        assertEquals("A", cache.peek(id));
    }

    private void sequential() throws Exception {
        String id = key();
        prime(id);
        assertEquals("B", cache.update(id, "B", false, null));
        measure("SEQUENTIAL_PUT", id, "serial", "B", value(cache.peek(id)));
        id = key();
        prime(id);
        cache.invalidate(id, "B", null);
        measure("SEQUENTIAL_EVICT", id, "serial", "B", value(cache.peek(id)));
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(DEADLINE, TimeUnit.SECONDS), "missing barrier");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private void race(boolean evict, boolean withSecond) throws Exception {
        AtomicLong readerId = new AtomicLong(), writerId = new AtomicLong();
        String id = key();
        CountDownLatch selected = new CountDownLatch(1), committed = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Future<String> reader = pool.submit(() -> cache.read(id, () -> {
            readerId.set(Thread.currentThread().getId());
            selected.countDown();
            await(release);
        }));
        Future<?> writer;
        String observed = "PENDING", order = "writer_pending";
        String r2Window = "-";
        Future<String> second = null;
        try {
            await(selected);
            writer = pool.submit(() -> {
                writerId.set(Thread.currentThread().getId());
                if (evict) cache.invalidate(id, "B", committed::countDown);
                else assertEquals("B", cache.update(id, "B", false, committed::countDown));
            });
            await(committed);
            assertEquals("B", truth(id), "writer must have physically committed");
            try {
                writer.get(1500, TimeUnit.MILLISECONDS);
                observed = value(cache.peek(id));
                order = "writer_first";
            } catch (TimeoutException stillWriting) {
                // A timer alone cannot prove serialization. Check which thread holds the monitor.
                ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(writerId.get(), 64);
                if (info != null && info.getLockOwnerId() == readerId.get()
                        && (info.getThreadState() == Thread.State.BLOCKED || info.getThreadState() == Thread.State.WAITING
                        || info.getThreadState() == Thread.State.TIMED_WAITING)) order = "blocked_on_reader";
                // A distributed wait does not appear as a JVM monitor owned by R1.
                if (info != null && order.equals("writer_pending")) {
                    for (StackTraceElement frame : info.getStackTrace()) {
                        if (frame.getClassName().equals("org.springframework.data.redis.cache.DefaultRedisCacheWriter")
                                && frame.getMethodName().equals("checkAndPotentiallyWaitUntilUnlocked")) {
                            order = "redis_lock_wait";
                        }
                    }
                }
            }
            if (withSecond && order.equals("writer_first")) {
                CountDownLatch entered = new CountDownLatch(1);
                second = pool.submit(() -> {
                    entered.countDown();
                    return cache.read(id, null);
                });
                await(entered);
                try {
                    second.get(500, TimeUnit.MILLISECONDS);
                    r2Window = "returned";
                } catch (TimeoutException possiblyWaiting) {
                    r2Window = "pending";
                    // A load coordinator may wait for R1. Inspect the actual result after R1 is released.
                }
            }
            assertFalse(reader.isDone());
        } finally {
            release.countDown();
        }
        String old = reader.get(DEADLINE, TimeUnit.SECONDS);
        writer.get(DEADLINE, TimeUnit.SECONDS);
        String r2 = second == null ? "-" : second.get(DEADLINE, TimeUnit.SECONDS);
        measure(withSecond ? "LATE_READER" : evict ? "SLOW_EVICT" : "SLOW_PUT", id, order, "B", observed, old, r2, r2Window);
    }

    private void rollback() throws Exception {
        String id = key();
        prime(id);
        assertEquals("B", cache.update(id, "B", true, null));
        measure("ROLLBACK", id, "rollback_only", "A", value(cache.peek(id)));
    }

    private void committedWithError() throws Exception {
        String id = key();
        prime(id);
        IllegalStateException failure = new IllegalStateException("afterCommit callback failed");
        assertSame(failure, assertThrows(IllegalStateException.class,
                () -> cache.invalidate(id, "B", () -> { throw failure; })));
        // The independent connection must see B despite the exception received by the caller.
        measure("COMMIT_ERROR", id, "after_commit_error", "B", value(cache.peek(id)));
    }

    private void reverseWrites(String provider, String isolation, int rounds) throws Exception {
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            listener.setSoTimeout(45000);
            Process other = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                    getClass().getName(), provider, isolation, String.valueOf(listener.getLocalPort()))
                    .inheritIO().start();
            try (Socket socket = listener.accept()) {
                socket.setSoTimeout(15000);
                DataInputStream in = new DataInputStream(socket.getInputStream());
                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                assertEquals("ready", in.readUTF());
                for (int i = 1; i <= rounds; i++) {
                    prefix = provider + "," + isolation + "," + i + ",";
                    String id = key();
                    prime(id);
                    out.writeUTF(id);
                    assertEquals("shared", in.readUTF());
                    CountDownLatch committed = new CountDownLatch(1), release = new CountDownLatch(1);
                    Future<String> first = pool.submit(() -> cache.update(id, "B", false, () -> {
                        committed.countDown();
                        await(release);
                    }));
                    String afterC;
                    try {
                        await(committed);
                        assertEquals("B", truth(id));
                        out.writeUTF("commit");
                        afterC = in.readUTF();
                        assertEquals("C", truth(id));
                        assertEquals(afterC, value(cache.peek(id)), "JVMs disagree before B resumes");
                        assertFalse(first.isDone());
                    } finally {
                        release.countDown();
                    }
                    assertEquals("B", first.get(DEADLINE, TimeUnit.SECONDS));
                    measure("REVERSE", id, "commit_BC_finish_CB", "C", afterC);
                }
                out.writeUTF("");
                assertTrue(other.waitFor(30, TimeUnit.SECONDS));
                assertEquals(0, other.exitValue());
            } finally {
                if (other.isAlive()) other.destroyForcibly().waitFor();
            }
        }
    }
}
