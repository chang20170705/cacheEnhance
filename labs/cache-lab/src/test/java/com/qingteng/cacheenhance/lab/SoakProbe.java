package com.qingteng.cacheenhance.lab;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.CacheResultCode;
import com.alicp.jetcache.ProxyCache;
import com.alicp.jetcache.autoconfigure.AutoConfigureBeans;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistentRedisCache;
import io.lettuce.core.api.sync.RedisCommands;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.io.BufferedWriter;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/** Two long-lived application instances. One slow read overlaps each separate writer transaction. */
public final class SoakProbe {
    private static final String ID = "soak";

    public static void main(String[] args) throws Exception {
        try (ConfigurableApplicationContext writer = MysqlApplication.start("READ_COMMITTED");
             Socket socket = new Socket(InetAddress.getLoopbackAddress(), Integer.parseInt(args[0]))) {
            socket.setSoTimeout(90_000);
            MysqlApplication.Items service = writer.getBean(MysqlApplication.Items.class);
            DataInputStream input = new DataInputStream(socket.getInputStream());
            DataOutputStream output = new DataOutputStream(socket.getOutputStream());
            for (int step = input.readInt(); step > 0; step = input.readInt()) {
                if (step == 1) assertEquals("A", service.read("warm", null));
                if (step % 3 == 0) {
                    service.invalidate(ID, null);
                } else {
                    service.update(ID, "V" + step, null, null, step % 3 == 2);
                }
                output.writeInt(step);
            }
        }
    }

    static void run() throws Exception {
        try (ConfigurableApplicationContext app = MysqlApplication.start("REPEATABLE_READ");
             ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(90_000);
            Process writer = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("java.class.path"), SoakProbe.class.getName(),
                    Integer.toString(server.getLocalPort())).inheritIO().start();
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(60_000);
                cycles(app, new DataInputStream(peer.getInputStream()), new DataOutputStream(peer.getOutputStream()));
                assertTrue(writer.waitFor(30, TimeUnit.SECONDS));
                assertEquals(0, writer.exitValue());
            } finally {
                if (writer.isAlive()) writer.destroyForcibly().waitFor();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void cycles(ConfigurableApplicationContext app, DataInputStream reply, DataOutputStream request)
            throws Exception {
        JdbcTemplate db = new JdbcTemplate(app.getBean(DataSource.class));
        db.execute("CREATE TABLE cache_lab_item (id varchar(64) PRIMARY KEY, label varchar(64)) ENGINE=InnoDB");
        db.update("INSERT INTO cache_lab_item VALUES (?, 'A'), ('warm', 'A')", ID);
        MysqlApplication.Items service = app.getBean(MysqlApplication.Items.class);
        assertEquals("A", service.read(ID, null));
        Cache<?, ?> decorated = app.getBean(CacheManager.class).getCache(MysqlApplication.CACHE);
        while (decorated instanceof ProxyCache) decorated = ((ProxyCache<?, ?>) decorated).getTargetCache();
        ConsistentRedisCache<String, String> cache = (ConsistentRedisCache<String, String>) decorated;
        RedisCommands<byte[], byte[]> redis = (RedisCommands<byte[], byte[]>) app.getBean(AutoConfigureBeans.class)
                .getCustomContainer().get("remote.default.commands");
        long duration = TimeUnit.SECONDS.toNanos(Long.parseLong(System.getenv("CACHE_LAB_SECONDS")));
        long start = System.nanoTime();
        long lastReport = start;
        long previous = System.currentTimeMillis();
        long maximumGap = 0;
        String committed = "A";
        try (BufferedWriter csv = Files.newBufferedWriter(Paths.get(System.getenv("CACHE_LAB_OUT"), "soak.csv"))) {
            csv.write("utc,elapsed_s,cycles,commits,rollbacks,invalidations,max_cycle_gap_ms\n");
            for (int i = 1; ; i++) {
                final int step = i;
                assertTrue(cache.REMOVE(ID).isSuccess());
                AtomicBoolean selected = new AtomicBoolean();
                String old = service.read(ID, () -> {
                    assertTrue(selected.compareAndSet(false, true));
                    try {
                        request.writeInt(step);
                        assertEquals(step, reply.readInt(), "writer did not finish this transaction");
                    } catch (IOException ex) {
                        throw new UncheckedIOException(ex);
                    }
                });
                assertTrue(selected.get());
                assertEquals(committed, old, "delayed reader");
                if (i % 3 == 1) committed = "V" + i;
                if (i % 3 == 0) committed = "B";
                assertEquals(committed, db.queryForObject("SELECT label FROM cache_lab_item WHERE id=?",
                        String.class, ID));
                if (i % 3 == 1) assertEquals(committed, cache.GET(ID).getValue());
                else assertEquals(CacheResultCode.NOT_EXISTS, cache.GET(ID).getResultCode());
                assertEquals(0L, redis.zcard(cache.writeMarkerKey(ID)));
                assertEquals(committed, service.read(ID, null));
                assertEquals(committed, cache.GET(ID).getValue());

                long now = System.nanoTime();
                long wall = System.currentTimeMillis();
                maximumGap = Math.max(maximumGap, wall - previous);
                assertTrue(maximumGap < 120_000, "interrupted soak, no successful cycle for two minutes");
                previous = wall;
                boolean done = now - start >= duration && i >= 3;
                if (done || i == 1 || now - lastReport >= TimeUnit.MINUTES.toNanos(1)) {
                    csv.write(Instant.now() + "," + TimeUnit.NANOSECONDS.toSeconds(now - start) + "," + i + ","
                            + ((i + 2) / 3) + "," + ((i + 1) / 3) + "," + (i / 3) + "," + maximumGap + "\n");
                    csv.flush();
                    lastReport = now;
                }
                if (done) break;
                Thread.sleep(200);
            }
        }
        request.writeInt(0);
    }
}
