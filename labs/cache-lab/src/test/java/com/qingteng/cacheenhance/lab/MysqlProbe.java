package com.qingteng.cacheenhance.lab;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheGetResult;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import com.qingteng.cacheenhance.lab.MysqlApplication.Items;
import io.lettuce.core.api.sync.RedisCommands;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/** Two Spring Boot JVMs. Only scheduling signals travel through files, all item state is in MySQL/Redis. */
public final class MysqlProbe {
    private enum Scenario { PLAIN, UPDATE, INVALIDATE, ROLLBACK, LOCK_WAIT, CRASH }

    private final Path dir;
    private final String isolation;
    private final String prefix;
    private final Items items;
    private final JdbcTemplate db;
    private final CacheManager manager;
    private final RedisCommands<byte[], byte[]> redis;
    private final ExecutorService pool = Executors.newSingleThreadExecutor();
    private Process child;

    @SuppressWarnings("unchecked")
    private MysqlProbe(ConfigurableApplicationContext app, Path dir, String isolation, String prefix) {
        this.dir = dir;
        this.isolation = isolation;
        this.prefix = prefix;
        items = app.getBean(Items.class);
        db = new JdbcTemplate(app.getBean(DataSource.class));
        manager = app.getBean(CacheManager.class);
        redis = (RedisCommands<byte[], byte[]>) app.getBean(AutoConfigureBeans.class)
                .getCustomContainer().get("remote.default.commands");
    }

    public static void run() throws Exception {
        List<String> rows = new ArrayList<>();
        rows.add("isolation,scenario,db,cache_before_read,next_read,reloads,version,owners,lock_observed,compensated");
        for (String level : new String[]{"READ_COMMITTED", "REPEATABLE_READ"}) {
            Path dir = Files.createTempDirectory("cache-lab-barrier-");
            try (ConfigurableApplicationContext app = MysqlApplication.start(level)) {
                new MysqlProbe(app, dir, level, UUID.randomUUID() + ":").drive(rows);
            } finally {
                try (Stream<Path> files = Files.list(dir)) {
                    for (Path p : (Iterable<Path>) files::iterator) Files.deleteIfExists(p);
                }
                Files.deleteIfExists(dir);
            }
        }
        assertEquals(1 + 2 * Scenario.values().length, rows.size());
        Files.write(Paths.get(System.getenv("CACHE_LAB_OUT"), "mysql.csv"), rows, StandardCharsets.UTF_8);
    }

    public static void main(String[] args) {
        try (ConfigurableApplicationContext app = MysqlApplication.start(args[1])) {
            new MysqlProbe(app, Paths.get(args[0]), args[1], args[2]).write();
        }
    }

    private void write() {
        prime();
        signal("ready", "");
        for (Scenario scenario : Scenario.values()) {
            await("start-" + scenario);
            String id = prefix + scenario;
            switch (scenario) {
                case PLAIN:
                    assertEquals("B", items.updatePlain(id));
                    break;
                case UPDATE:
                    assertEquals("B", items.update(id, "B", null, null, false));
                    break;
                case INVALIDATE:
                    items.invalidate(id, null);
                    break;
                case ROLLBACK:
                    assertEquals("B", items.update(id, "B", null, () -> {
                        signal("rollback-pending", "");
                        await("rollback");
                    }, true));
                    break;
                case LOCK_WAIT:
                    assertEquals("B", items.update(id, "B", conn -> signal("blocker", Long.toString(conn)), () -> {
                        signal("locked", "");
                        await("commit");
                        Items.onCommit(() -> {
                            signal("committed", "");
                            await("finish");
                        });
                    }, false));
                    break;
                case CRASH:
                    items.invalidate(id, () -> {
                        signal("before-eviction", "");
                        await("never-released"); // Parent kills this disposable child at the commit/Redis boundary.
                    });
                    fail("writer unexpectedly survived the crash control");
            }
            signal("done-" + scenario, "");
        }
    }

    private void drive(List<String> rows) throws Exception {
        db.execute("CREATE TABLE IF NOT EXISTS cache_lab_item "
                + "(id VARCHAR(64) PRIMARY KEY, label VARCHAR(8) NOT NULL) ENGINE=InnoDB");
        try {
            insert(prefix + "prime");
            prime();
            String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            child = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                    "-XX:ActiveProcessorCount=2", "-cp", cp, MysqlProbe.class.getName(),
                    dir.toString(), isolation, prefix).inheritIO().start();
            await("ready");
            for (Scenario scenario : Scenario.values()) {
                String id = prefix + scenario;
                insert(id);
                if (scenario == Scenario.PLAIN || scenario == Scenario.UPDATE || scenario == Scenario.INVALIDATE) {
                    slowRead(id, scenario);
                } else {
                    assertEquals("A", items.read(id, null));
                    assertEquals("A", cached(id, false));
                    signal("start-" + scenario, "");
                    if (scenario == Scenario.ROLLBACK) {
                        await("rollback-pending");
                        assertEquals(1L, owners(id));
                        assertEquals("A", sql(id));
                        signal("rollback", "");
                        await("done-" + scenario);
                    } else if (scenario == Scenario.LOCK_WAIT) {
                        lockWait(id);
                    } else {
                        await("before-eviction");
                        assertEquals("B", sql(id));
                        assertEquals("A", cached(id, false));
                        assertTrue(child.isAlive());
                        stopWriter();
                    }
                }
                verify(id, scenario, rows);
            }
        } finally {
            stopWriter();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(35, TimeUnit.SECONDS), "actor did not stop");
            db.update("DELETE FROM cache_lab_item WHERE id LIKE ?", prefix + "%");
        }
    }

    private void insert(String id) {
        assertEquals(1, db.update("INSERT INTO cache_lab_item (id, label) VALUES (?, 'A')", id));
    }

    private String sql(String id) {
        return db.queryForObject("SELECT label FROM cache_lab_item WHERE id=?", String.class, id);
    }

    private void prime() {
        // Resolve both named caches in each application before the first annotation-based update.
        assertEquals("A", items.read(prefix + "prime", null));
        assertEquals("A", items.plain(prefix + "prime", null));
    }

    private void slowRead(String id, Scenario scenario) throws Exception {
        boolean plain = scenario == Scenario.PLAIN;
        CountDownLatch captured = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Runnable hold = () -> {
            captured.countDown();
            try {
                assertTrue(resume.await(40, TimeUnit.SECONDS), "old SELECT was not released");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        Future<String> old = pool.submit(() -> plain ? items.plain(id, hold) : items.read(id, hold));
        try {
            if (!captured.await(10, TimeUnit.SECONDS)) {
                if (old.isDone()) old.get();
                fail("reader did not reach its loader");
            }
            signal("start-" + scenario, "");
            await("done-" + scenario);
            assertEquals("B", sql(id));
            assertEquals(scenario == Scenario.INVALIDATE ? null : "B", cached(id, plain));
            assertFalse(old.isDone());
        } finally {
            resume.countDown();
        }
        assertEquals("A", old.get(10, TimeUnit.SECONDS), "in-flight read should retain its initial snapshot");
    }

    private void lockWait(String id) throws Exception {
        await("locked");
        long blocker = Long.parseLong(await("blocker"));
        assertEquals(1L, owners(id));
        CompletableFuture<Long> waiting = new CompletableFuture<>();
        Future<String> other = pool.submit(() -> items.update(id, "C", waiting::complete, null, false));
        long contender = waiting.get(10, TimeUnit.SECONDS);
        assertNotEquals(blocker, contender);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        // Prove that C waits on B's record lock. An elapsed-time threshold alone cannot establish this.
        while (db.queryForObject(
                "SELECT COUNT(*) FROM performance_schema.data_lock_waits w "
                        + "JOIN performance_schema.threads r ON r.THREAD_ID=w.REQUESTING_THREAD_ID "
                        + "JOIN performance_schema.threads b ON b.THREAD_ID=w.BLOCKING_THREAD_ID "
                        + "JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID "
                        + "WHERE r.PROCESSLIST_ID=? AND b.PROCESSLIST_ID=? AND l.OBJECT_SCHEMA=DATABASE() "
                        + "AND l.OBJECT_NAME='cache_lab_item' AND l.LOCK_TYPE='RECORD'",
                Long.class, contender, blocker) == 0) {
            if (other.isDone()) fail("contender completed before lock release: " + other.get());
            assertTrue(System.nanoTime() < deadline, "InnoDB wait edge not found");
            Thread.sleep(10);
        }
        assertEquals(2L, owners(id));
        assertEquals("A", sql(id));
        signal("commit", "");
        await("committed");
        assertEquals("C", other.get(15, TimeUnit.SECONDS));
        assertEquals("C", sql(id));
        assertNull(cached(id, false), "overlapping writer must not publish C");
        assertEquals(1L, owners(id));
        signal("finish", "");
        await("done-" + Scenario.LOCK_WAIT);
    }

    private void verify(String id, Scenario s, List<String> rows) {
        boolean plain = s == Scenario.PLAIN;
        boolean crash = s == Scenario.CRASH;
        String truth = sql(id);
        assertEquals(s == Scenario.ROLLBACK ? "A" : s == Scenario.LOCK_WAIT ? "C" : "B", truth);
        String before = cached(id, plain);
        String expected = s == Scenario.UPDATE ? "B" : s == Scenario.LOCK_WAIT || s == Scenario.INVALIDATE ? null : "A";
        assertEquals(expected, before, "unexpected Redis state before next read " + s);
        String version = "";
        if (!plain) {
            byte[] raw = redis.get(enhanced().versionKey(id));
            assertNotNull(raw);
            version = new String(raw, StandardCharsets.US_ASCII);
            assertEquals(crash ? "0" : s == Scenario.LOCK_WAIT ? "4" : "1", version);
        }
        long owners = owners(id);
        assertEquals(0L, owners);
        int loads = items.loads();
        String next = plain ? items.plain(id, null) : items.read(id, null);
        assertEquals(plain || crash ? "A" : truth, next);
        assertEquals(next, cached(id, plain));
        assertEquals(next, plain ? items.plain(id, null) : items.read(id, null));
        int reloads = items.loads() - loads;
        assertEquals(before == null ? 1 : 0, reloads);
        if (crash) {
            // A separate, explicit compensation is necessary after the process died.
            assertTrue(enhanced().REMOVE(id).isSuccess());
            assertNull(cached(id, false));
            assertEquals(truth, items.read(id, null));
            assertEquals(truth, cached(id, false));
            assertEquals(1, items.loads() - loads);
        }
        String row = String.join(",", isolation, s.name(), truth, before == null ? "MISS" : before, next,
                Integer.toString(reloads), version, Long.toString(owners), Boolean.toString(s == Scenario.LOCK_WAIT),
                Boolean.toString(crash));
        rows.add(row);
        System.out.println("MYSQL " + row);
    }

    private String cached(String id, boolean plain) {
        CacheGetResult<?> get = manager.getCache(plain ? "plain" : "default", MysqlApplication.CACHE).GET(id);
        if (get.getResultCode() == CacheResultCode.NOT_EXISTS) return null;
        assertEquals(CacheResultCode.SUCCESS, get.getResultCode());
        return (String) get.getValue();
    }

    @SuppressWarnings("unchecked")
    private ConsistentRedisCache<String, String> enhanced() {
        Cache<?, ?> c = manager.getCache(MysqlApplication.CACHE);
        while (c instanceof ProxyCache) c = ((ProxyCache<?, ?>) c).getTargetCache();
        return (ConsistentRedisCache<String, String>) c;
    }

    private long owners(String id) {
        return redis.zcard(enhanced().writeMarkerKey(id));
    }

    private void stopWriter() throws InterruptedException {
        if (child != null && child.isAlive()) {
            child.destroyForcibly();
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), "writer JVM did not exit");
        }
    }

    private void signal(String name, String value) {
        try {
            Path staged = Files.write(dir.resolve(name + ".part"), value.getBytes(StandardCharsets.UTF_8));
            Files.move(staged, dir.resolve(name), StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new AssertionError("Cannot signal " + name, e);
        }
    }

    private String await(String event) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        Path file = dir.resolve(event);
        try {
            while (!Files.exists(file)) {
                assertTrue(child == null || child.isAlive(), "writer exited before " + event);
                assertTrue(System.nanoTime() < deadline, "timed out waiting for " + event);
                Thread.sleep(10);
            }
            return new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new AssertionError("Cannot receive " + event, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
