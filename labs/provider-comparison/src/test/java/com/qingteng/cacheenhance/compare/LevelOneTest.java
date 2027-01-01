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
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/** Separate serialized loads from stale fills. A timeout is never evidence of a lock. */
public class LevelOneTest {
    private static final int DEADLINE = 20;
    private final ExecutorService workers = Executors.newFixedThreadPool(3);
    private JdbcTemplate db;
    private SpringAdapter cache;
    private BufferedWriter csv;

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
        return ds;
    }

    private static void verifyIsolation(JdbcTemplate db, String isolation) {
        assertEquals(isolation.replace('_', '-'),
                db.queryForObject("SELECT @@session.transaction_isolation", String.class));
    }

    @Test
    void levelOne() throws Exception {
        int rounds = Integer.parseInt(System.getenv("CACHE_LAB_ROUNDS"));
        Path out = Paths.get(System.getenv("CACHE_LAB_OUT"));
        try (BufferedWriter file = Files.newBufferedWriter(out.resolve("level-one.csv"))) {
            csv = file;
            csv.write("provider,isolation,round,topology,operation,key_scope,waiter,ordering,r2_phase,r2_evidence,"
                    + "db,after_writer,r1,r2,after_race,next,reloads,second,after_reads\n");
            for (String isolation : new String[]{"READ_COMMITTED", "REPEATABLE_READ"}) {
                try (HikariDataSource ds = source(isolation)) {
                    db = new JdbcTemplate(ds);
                    verifyIsolation(db, isolation);
                    Files.write(out.resolve("mysql-version.txt"),
                            Collections.singletonList(db.queryForObject("SELECT VERSION()", String.class)));
                    db.execute("CREATE TABLE IF NOT EXISTS cache_compare (id VARCHAR(128) PRIMARY KEY, "
                            + "label VARCHAR(8) NOT NULL) ENGINE=InnoDB");
                    for (String provider : System.getenv("CACHE_COMPARE_PROVIDERS").split(",")) {
                        System.out.println("LEVEL ONE " + provider + " " + isolation);
                        try (Adapter backend = SpringAdapter.open(provider, ds)) {
                            cache = (SpringAdapter) backend;
                            runRounds(provider, isolation, rounds, null);
                            if (provider.startsWith("spring-redis")) twoJvms(provider, isolation, rounds);
                        }
                    }
                }
            }
        } finally {
            workers.shutdownNow();
        }
    }

    private String newKey() {
        String id = UUID.randomUUID().toString();
        assertEquals(1, db.update("INSERT INTO cache_compare VALUES (?, 'A')", id));
        return id;
    }

    private String truth(String id) {
        return db.queryForObject("SELECT label FROM cache_compare WHERE id=?", String.class, id);
    }

    private void runRounds(String provider, String isolation, int rounds, Wire other) throws Exception {
        for (int n = 1; n <= rounds; n++) {
            for (boolean evict : new boolean[]{false, true}) {
                String prefix = String.join(",", provider, isolation, Integer.toString(n),
                        other == null ? "same_jvm" : "two_jvms", evict ? "EVICT" : "PUT");
                boolean locking = provider.contains("-locking-");
                race(prefix + ",same,no", locking, other, evict, false, false);
                race(prefix + ",same,yes", locking, other, evict, true, false);
                // Same cache name, distinct business keys. This is a scope probe, not an L1 requirement.
                race(prefix + ",different,no", locking, other, evict, false, true);
            }
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(DEADLINE, TimeUnit.SECONDS), "Missing synchronization signal");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** A task is either complete, waiting on R1's monitor, or sleeping in the actual Redis lock loop. */
    private final class Attempt {
        final AtomicLong thread = new AtomicLong();
        final Future<String> result;

        Attempt(Callable<String> operation) {
            result = workers.submit(() -> {
                thread.set(Thread.currentThread().getId());
                return operation.call();
            });
        }

        String finish() throws Exception {
            return result.get(DEADLINE, TimeUnit.SECONDS);
        }

        String evidence(long r1, String completed) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            ThreadInfo info = null;
            while (System.nanoTime() < deadline) {
                if (result.isDone()) {
                    finish(); // also propagate errors
                    return completed;
                }
                if (thread.get() > 0) {
                    info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.get(), 96);
                    if (info != null && r1 > 0 && info.getLockOwnerId() == r1
                            && (info.getThreadState() == Thread.State.BLOCKED
                            || info.getThreadState() == Thread.State.WAITING
                            || info.getThreadState() == Thread.State.TIMED_WAITING)) {
                        return "blocked_on_reader";
                    }
                    if (info != null && info.getThreadState() == Thread.State.TIMED_WAITING) {
                        for (StackTraceElement frame : info.getStackTrace()) {
                            if (frame.getClassName().equals("org.springframework.data.redis.cache.DefaultRedisCacheWriter")
                                    && frame.getMethodName().equals("checkAndPotentiallyWaitUntilUnlocked")) {
                                assertTrue(cache.hasRedisLoadLock(), "Redis cache lock disappeared");
                                return "redis_lock_wait";
                            }
                        }
                    }
                }
                Thread.sleep(2);
            }
            throw new AssertionError("No positive evidence of completion or a lock: " + info);
        }
    }

    private Attempt startWrite(String id, boolean evict) {
        CountDownLatch committed = new CountDownLatch(1);
        Attempt write = new Attempt(() -> {
            if (evict) cache.invalidate(id, "B", committed::countDown);
            else assertEquals("B", cache.update(id, "B", false, committed::countDown));
            return "done";
        });
        await(committed);
        return write;
    }

    private static String value(String text) {
        return text == null ? "MISS" : text;
    }

    private void race(String prefix, boolean locking, Wire other, boolean evict,
                      boolean waiter, boolean differentKey) throws Exception {
        String id = newKey();
        String readId = differentKey ? newKey() : id;
        assertNull(cache.peek(readId));
        if (differentKey) {
            // Ensure the unrelated key really has an entry to update or evict.
            assertEquals("A", cache.read(id, null));
            assertEquals("A", cache.peek(id));
        }
        if (locking) assertFalse(cache.hasRedisLoadLock());
        CountDownLatch selected = new CountDownLatch(1), release = new CountDownLatch(1);
        Attempt first = new Attempt(() -> cache.read(readId, () -> {
            selected.countDown();
            await(release);
        }));
        Attempt localWrite = null, second = null;
        String ordering, phase = "-", evidence = "-", afterWriter = "-";
        try {
            await(selected);
            if (locking) assertTrue(cache.hasRedisLoadLock(), "R1 must hold the Redis cache lock before W starts");
            if (other == null) {
                localWrite = startWrite(id, evict);
                ordering = localWrite.evidence(first.thread.get(), "writer_first");
            } else {
                other.out.writeUTF(id);
                other.out.writeBoolean(evict);
                ordering = other.in.readUTF();
            }
            assertEquals("B", truth(id), "The other connection must see the committed write");
            boolean finished = "writer_first".equals(ordering);
            if (finished) afterWriter = value(cache.peek(id));
            if (waiter) {
                // Phase describes when R2 starts. Only the post-T2 call must already see B.
                phase = finished ? "after_t2" : "before_t2";
                second = new Attempt(() -> cache.read(id, null));
                evidence = second.evidence(first.thread.get(), "returned");
            }
            if (locking) assertTrue(cache.hasRedisLoadLock());
            assertFalse(first.result.isDone(), "R1 escaped its barrier");
            if (!finished && localWrite != null) assertFalse(localWrite.result.isDone());
        } finally {
            release.countDown();
        }
        String r1 = first.finish();
        assertEquals("A", r1);
        assertEquals("done", other == null ? localWrite.finish() : other.in.readUTF());
        if (!"writer_first".equals(ordering)) afterWriter = value(cache.peek(id));
        String r2 = waiter ? second.finish() : "-";
        if (differentKey) assertEquals("A", cache.peek(readId));
        if (locking) assertFalse(cache.hasRedisLoadLock());
        String dbValue = truth(id);
        assertEquals("B", dbValue);
        // No application read is allowed to repair the value before this observation.
        String afterRace = value(cache.peek(id));
        int before = cache.loads();
        String next = cache.read(id, null);
        String hit = cache.read(id, null);
        int reloads = cache.loads() - before;
        String row = String.join(",", prefix, ordering, phase, evidence, dbValue, afterWriter, r1, r2,
                afterRace, next, Integer.toString(reloads), hit, value(cache.peek(id)));
        csv.write(row + "\n");
        csv.flush();
        System.out.println("LEVEL ONE OBSERVED " + row);
    }

    private static final class Wire {
        final DataInputStream in;
        final DataOutputStream out;

        Wire(Socket socket) throws Exception {
            socket.setSoTimeout(45000);
            socket.setTcpNoDelay(true);
            in = new DataInputStream(socket.getInputStream());
            out = new DataOutputStream(socket.getOutputStream());
        }
    }

    private void twoJvms(String provider, String isolation, int rounds) throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(45000);
            Process other = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                    getClass().getName(), provider, isolation, Integer.toString(server.getLocalPort()))
                    .inheritIO().start();
            try (Socket socket = server.accept()) {
                Wire child = new Wire(socket);
                String probe = newKey();
                assertEquals("A", cache.read(probe, null));
                child.out.writeUTF(probe);
                assertEquals("shared", child.in.readUTF());
                assertEquals("B", cache.peek(probe), "The driver's cache must observe the child write");
                runRounds(provider, isolation, rounds, child);
                child.out.writeUTF("");
                assertTrue(other.waitFor(30, TimeUnit.SECONDS));
                assertEquals(0, other.exitValue());
            } finally {
                if (other.isAlive()) other.destroyForcibly().waitFor();
            }
        }
    }

    /** The child instruments the writer's own thread. Thread IDs are never compared across JVMs. */
    public static void main(String[] args) throws Exception {
        LevelOneTest test = new LevelOneTest();
        try (HikariDataSource ds = source(args[1]); Adapter writer = SpringAdapter.open(args[0], ds);
             Socket socket = new Socket(InetAddress.getLoopbackAddress(), Integer.parseInt(args[2]))) {
            verifyIsolation(new JdbcTemplate(ds), args[1]);
            test.cache = (SpringAdapter) writer;
            Wire driver = new Wire(socket);
            String probe = driver.in.readUTF();
            int before = writer.loads();
            assertEquals("A", writer.read(probe, null));
            assertEquals(before, writer.loads(), "Shared cache probe must be a hit");
            assertEquals("B", writer.update(probe, "B", false, null));
            driver.out.writeUTF("shared");
            for (String id = driver.in.readUTF(); !id.isEmpty(); id = driver.in.readUTF()) {
                Attempt write = test.startWrite(id, driver.in.readBoolean());
                driver.out.writeUTF(write.evidence(-1, "writer_first"));
                driver.out.writeUTF(write.finish());
            }
        } finally {
            test.workers.shutdownNow();
        }
    }
}
