package com.qingteng.cacheenhance.jetcache.consistency.transaction;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheValueHolder;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import io.lettuce.core.api.sync.RedisCommands;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Each R/S/T runs a real @Cached call: capture (or hit), then release the loader.
 * B/C update, X updates and rolls back, I commits and invalidates. Each write
 * has three steps: enter its method, complete the H2 transaction, return through
 * JetCache. A single driver chooses the steps, without random sleeps.
 * Replay with -Dcache.seed=... -Dcache.case=... (zero based).
 */
@SpringBootTest(classes = {TransactionReviewTest.Config.class, SeededConcurrencyTest.Service.class}, properties = {
        "jetcache.remote.default.type=redis.consistency",
        "jetcache.remote.default.uri=${JETCACHE_REDIS_URI:redis://127.0.0.1:6379/0}",
        "jetcache.remote.default.keyPrefix=seeded:",
        "jetcache.remote.default.expireAfterWriteInMillis=60000",
        "jetcache.remote.default.valueEncoder=JAVA",
        "jetcache.remote.default.valueDecoder=JAVA",
        "jetcache.remote.default.keyConvertor=FASTJSON2",
        "jetcache.penetrationProtect=false"
})
class SeededConcurrencyTest {
    private static final String NAME = "history:";
    private static final int CASES = 96;
    private static final String STEPS = "RRSSTTBBBCCCIIIXXX";
    @Autowired private Service service;
    @Autowired private JdbcTemplate db;
    @Autowired private CacheManager manager;
    @Autowired private AutoConfigureBeans beans;
    private final ExecutorService pool = Executors.newFixedThreadPool(7);

    public static class Service {
        @Autowired private JdbcTemplate db;

        @Cached(name = NAME, key = "#id", expire = 60)
        public String read(String id, Actor actor) {
            String value = select(db, id);
            if (actor != null) {
                actor.reached.complete(value);
                await(actor.finish);
            }
            return value;
        }

        @Transactional
        @CacheUpdate(name = NAME, key = "#id", value = "#result")
        public String update(String id, Actor actor) {
            return change(id, actor);
        }

        @Transactional
        @CacheInvalidate(name = NAME, key = "#id")
        public String invalidate(String id, Actor actor) {
            return change(id, actor);
        }

        private String change(String id, Actor actor) {
            assertTrue(TransactionSynchronizationManager.isActualTransactionActive());
            actor.reached.complete(actor.name);
            await(actor.executeSql);
            assertEquals(1, db.update("update seeded_history set label=? where id=?", actor.name, id));
            if (actor.name.equals("X")) TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCompletion(int status) {
                    // SQL locks have been released. Hold this proxy call before the cache advice finishes.
                    actor.transaction.complete(status);
                    await(actor.finish);
                }
            });
            return actor.name;
        }
    }

    public static final class Actor {
        final String name;
        final CompletableFuture<String> reached = new CompletableFuture<>();
        final CompletableFuture<Integer> transaction = new CompletableFuture<>();
        final CountDownLatch executeSql = new CountDownLatch(1);
        final CountDownLatch finish = new CountDownLatch(1);
        CompletableFuture<String> result;
        String expectedReturn;
        boolean miss;

        Actor(char name) {
            this.name = String.valueOf(name);
        }
    }

    private static void await(CountDownLatch gate) {
        try {
            if (!gate.await(12, TimeUnit.SECONDS)) throw new AssertionError("actor timed out");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static String select(JdbcTemplate db, String id) {
        return db.queryForObject("select label from seeded_history where id=?", String.class, id);
    }

    private static String shuffle(long seed, int index) {
        Random random = new Random(seed ^ (0x9e3779b97f4a7c15L * (index + 1L)));
        char[] steps = STEPS.toCharArray();
        for (int i = steps.length - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            char old = steps[i];
            steps[i] = steps[j];
            steps[j] = old;
        }
        return new String(steps);
    }

    // Infer allowed publications from the input intervals only, independent
    // of Redis versions, owners, return codes or application-side snapshots.
    private static boolean mayPublish(String steps, char actor) {
        int start = steps.indexOf(actor);
        int end = steps.lastIndexOf(actor);
        for (char other : new char[]{'B', 'C', 'X'}) {
            if (other != actor && steps.indexOf(other) < end && steps.lastIndexOf(other) > start) {
                return false;
            }
        }
        int removal = steps.lastIndexOf('I');
        return removal < start || removal > end;
    }

    @Test
    @SuppressWarnings("unchecked")
    void replayMixedHistories() throws Exception {
        long seed = Long.parseLong(System.getProperty("cache.seed", "20260101"));
        int requested = Integer.parseInt(System.getProperty("cache.case", "-1"));
        assertTrue(requested >= -1 && requested < CASES, "case must be -1 (all) or 0..95");
        db.execute("create table if not exists seeded_history(id varchar(64) primary key, label varchar(8))");
        RedisCommands<byte[], byte[]> redis = (RedisCommands<byte[], byte[]>)
                beans.getCustomContainer().get("remote.default.commands");
        try {
            // First control primes the real annotation cache and checks hits, successful
            // writes, rollback preservation, invalidation and healthy repopulation.
            run("RRBBBXXXIIISSCCCTT", true, redis);
            // Cold late readers cannot republish A after overlapping writers and invalidation.
            run("RSBCXICBXICBXIRSTT", false, redis);
            int warm = 0;
            int fresh = 0;
            int count = 0;
            for (int i = 0; i < CASES; i++) {
                if (requested != -1 && i != requested) continue;
                String trace = shuffle(seed, i);
                boolean primed = (i & 1) == 0;
                try {
                    if (run(trace, primed, redis)) fresh++;
                } catch (Exception | AssertionError failure) {
                    throw new AssertionError("Replay -Dcache.seed=" + seed + " -Dcache.case=" + i
                            + " warm=" + primed + " trace=" + trace, failure);
                }
                count++;
                if (primed) warm++;
            }
            assertEquals(requested == -1 ? CASES : 1, count);
            System.out.printf("SEEDED seed=%d cases=%d controls=2 warm=%d cold=%d fresh=%d absent=%d%n",
                    seed, count, warm, count - warm, fresh, count - fresh);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @SuppressWarnings("unchecked")
    private boolean run(String trace, boolean warm, RedisCommands<byte[], byte[]> redis) throws Exception {
        String id = UUID.randomUUID().toString();
        assertEquals(1, db.update("insert into seeded_history values(?, 'A')", id));
        if (warm) assertEquals("A", service.read(id, null));
        Cache<?, ?> target = manager.getCache(NAME);
        while (target instanceof ProxyCache) target = ((ProxyCache<?, ?>) target).getTargetCache();
        ConsistentRedisCache<String, String> cache = (ConsistentRedisCache<String, String>) target;
        byte[] data = cache.cacheKey(id);
        byte[] version = cache.versionKey(id);
        byte[] marker = cache.writeMarkerKey(id);
        Map<Character, Actor> actors = new HashMap<>();
        Map<Character, String> owners = new HashMap<>();
        String committed = "A";
        String expected = warm ? committed : null;
        int advances = 0;
        int step = 0;
        try {
            for (; step < trace.length(); step++) {
                char action = trace.charAt(step);
                boolean reader = "RST".indexOf(action) >= 0;
                Actor actor = actors.computeIfAbsent(action, Actor::new);
                boolean start = trace.indexOf(action) == step;
                if (start) {
                    actor.expectedReturn = reader ? (expected == null ? committed : expected) : actor.name;
                    actor.miss = reader && expected == null;
                    actor.result = CompletableFuture.supplyAsync(() -> reader ? service.read(id, actor)
                            : action == 'I' ? service.invalidate(id, actor) : service.update(id, actor), pool);
                    Object observed = CompletableFuture.anyOf(actor.reached, actor.result).get(5, TimeUnit.SECONDS);
                    assertEquals(actor.expectedReturn, observed);
                    assertEquals(!reader || actor.miss, actor.reached.isDone(), "unexpected origin call");
                    if (!reader || actor.miss) assertFalse(actor.result.isDone(), "actor returned before release");
                    if (!reader && action != 'I') advances++;
                } else if (trace.lastIndexOf(action) != step) {
                    actor.executeSql.countDown();
                    CompletableFuture.anyOf(actor.transaction, actor.result).get(5, TimeUnit.SECONDS);
                    int status = action == 'X' ? TransactionSynchronization.STATUS_ROLLED_BACK
                            : TransactionSynchronization.STATUS_COMMITTED;
                    assertEquals(status, actor.transaction.getNow(-1));
                    assertFalse(actor.result.isDone(), "cache advice did not wait for transaction completion");
                    if (action != 'X') committed = actor.name;
                    assertEquals(committed, select(db, id), "H2 state after transaction");
                } else {
                    actor.finish.countDown();
                    assertEquals(actor.expectedReturn, actor.result.get(5, TimeUnit.SECONDS));
                    owners.remove(action);
                    if (reader) {
                        if (actor.miss && mayPublish(trace, action)) expected = actor.expectedReturn;
                    } else if (action != 'X') {
                        if (action == 'I' || !mayPublish(trace, action)) {
                            expected = null;
                            advances++;
                        } else {
                            expected = actor.name;
                        }
                    }
                }
                Set<String> live = new HashSet<>();
                for (byte[] bytes : redis.zrange(marker, 0, -1)) live.add(new String(bytes, StandardCharsets.UTF_8));
                if (start && !reader && action != 'I') {
                    Set<String> newOwner = new HashSet<>(live);
                    newOwner.removeAll(owners.values());
                    assertEquals(1, newOwner.size(), "missing or duplicated writer lease");
                    owners.put(action, newOwner.iterator().next());
                }
                assertEquals(new HashSet<>(owners.values()), live, "active writer identities");
                byte[] raw = redis.get(data);
                if (expected == null) {
                    assertNull(raw, "unexpected shared Redis value");
                } else {
                    assertNotNull(raw, "missing shared Redis value");
                    CacheValueHolder<?> entry = (CacheValueHolder<?>) cache.config().getValueDecoder().apply(raw);
                    assertEquals(expected, entry.getValue(), "shared Redis value");
                }
            }
            assertEquals(committed, select(db, id));
            assertTrue(owners.isEmpty());
            assertEquals(String.valueOf(advances), new String(redis.get(version), StandardCharsets.US_ASCII));
            if (expected != null) assertEquals(committed, expected, "stale after all actors completed");
            assertEquals(committed, service.read(id, null), "next call must observe the committed DB state");
            assertEquals(committed, cache.GET(id).getValue(), "healthy read must populate Redis");
            return expected != null;
        } catch (Exception | AssertionError failure) {
            throw new AssertionError("trace=" + trace + " after " + trace.substring(0, Math.min(step + 1, trace.length())), failure);
        } finally {
            actors.values().forEach(actor -> {
                actor.executeSql.countDown();
                actor.finish.countDown();
            });
            // On a failed assertion, release all held transactions before deleting
            // the row and keys. The original actor failure is reported above.
            CompletableFuture<?>[] pending = actors.values().stream().map(actor -> actor.result)
                    .filter(result -> result != null).toArray(CompletableFuture<?>[]::new);
            CompletableFuture.allOf(pending).handle((v, error) -> null).get(10, TimeUnit.SECONDS);
            redis.del(data, version, marker);
            db.update("delete from seeded_history where id=?", id);
        }
    }
}
