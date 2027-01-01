package example.cache;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.config.EnableMethodCache;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabase;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseBuilder;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseType;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.Assert;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@SpringBootApplication
@EnableMethodCache(basePackages = "example.cache", order = 0)
@EnableTransactionManagement(order = 100)
public class CacheDemo {
    private static final String CACHE = "items:";

    @Bean
    EmbeddedDatabase dataSource() {
        return new EmbeddedDatabaseBuilder().generateUniqueName(true).setType(EmbeddedDatabaseType.H2).build();
    }

    @Bean
    PrometheusMeterRegistry registry() {
        return new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    }

    @Bean
    Items items(JdbcTemplate db) {
        return new Items(db);
    }

    public static class Items {
        private final JdbcTemplate db;

        Items(JdbcTemplate db) {
            this.db = db;
        }

        @Cached(name = CACHE, key = "#id", expire = 60)
        public String read(String id, Runnable afterSelect) {
            String value = select(db, id);
            afterSelect.run();
            return value;
        }

        @CacheUpdate(name = CACHE, key = "#id", value = "#result")
        @Transactional
        public String update(String id) {
            Assert.state(TransactionSynchronizationManager.isActualTransactionActive(), "No Spring transaction");
            Assert.state(db.update("UPDATE items SET label='B' WHERE id=?", id) == 1, "Update missed the row");
            return select(db, id);
        }
    }

    private static String select(JdbcTemplate db, String id) {
        return db.queryForObject("SELECT label FROM items WHERE id=?", String.class, id);
    }

    public static void main(String[] args) throws Exception {
        Assert.hasText(System.getenv("JETCACHE_REDIS_URI"), "Set JETCACHE_REDIS_URI to a disposable Redis");
        try (ConfigurableApplicationContext app = SpringApplication.run(CacheDemo.class, args)) {
            JdbcTemplate db = app.getBean(JdbcTemplate.class);
            Items items = app.getBean(Items.class);
            String id = UUID.randomUUID().toString();
            db.execute("CREATE TABLE items (id VARCHAR(36) PRIMARY KEY, label VARCHAR(8))");
            db.update("INSERT INTO items VALUES (?, 'A')", id);

            CompletableFuture<Void> selected = new CompletableFuture<>();
            CompletableFuture<Void> release = new CompletableFuture<>();
            CompletableFuture<String> reader = CompletableFuture.supplyAsync(() -> items.read(id, () -> {
                selected.complete(null);
                release.join();
            }));
            Cache<String, String> cache;
            String committed;
            try {
                CompletableFuture.anyOf(selected, reader).get(15, TimeUnit.SECONDS);
                Assert.state(selected.isDone() && !reader.isDone(), "Expected an in-flight load");
                Assert.state("B".equals(items.update(id)), "Writer did not return B");
                committed = select(db, id);
                Assert.state("B".equals(committed), "Database transaction did not commit B");
                cache = app.getBean(CacheManager.class).getCache(CACHE);
                Assert.state("B".equals(cache.GET(id).getValue()), "Writer did not cache B");
            } finally {
                release.complete(null);
            }

            String old = reader.get(15, TimeUnit.SECONDS);
            String stored = cache.GET(id).getValue(); // Observe Redis before another loader could repair it.
            Assert.state("A".equals(old) && "B".equals(stored), "Stale fill was not fenced");
            String next = items.read(id, () -> { throw new AssertionError("Unexpected second SELECT"); });
            Assert.state("B".equals(next), "Expected a cache hit on B");
            System.out.printf("DEMO reader=%s db=%s redis=%s next=%s%n", old, committed, stored, next);
            verifyCounters(app.getBean(PrometheusMeterRegistry.class).scrape());
        }
    }

    private static void verifyCounters(String scrape) {
        Map<String, Double> samples = new HashMap<>();
        for (String line : scrape.split("\\r?\\n")) {
            if (line.startsWith("cache_consistency_")) {
                String[] fields = line.split(" ");
                samples.put(fields[0], Double.valueOf(fields[1]));
            }
        }
        String[] counters = {"cas_conflict", "fill_rejected", "write_overlap", "invalidate_retry",
                "invalidate_failure", "load_wait", "marker_expired"};
        for (String counter : counters) {
            String name = "cache_consistency_" + counter + "_total";
            double expected = counter.equals("cas_conflict") || counter.equals("fill_rejected") ? 1 : 0;
            Assert.state(Double.valueOf(expected).equals(samples.get(name)), "Missing or incorrect sample " + name);
        }
        System.out.printf("DEMO counters=%d cas.conflict=%.0f fill.rejected=%.0f%n", counters.length,
                samples.get("cache_consistency_cas_conflict_total"), samples.get("cache_consistency_fill_rejected_total"));
    }
}
