package com.qingteng.cacheenhance.lab;

import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.config.EnableMethodCache;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.session.LocalCacheScope;
import org.mybatis.spring.SqlSessionFactoryBean;
import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongConsumer;

import static org.junit.jupiter.api.Assertions.*;

/** The same application definition is used by the driver and the independent writer JVM. */
@Configuration
@EnableAutoConfiguration
@EnableMethodCache(basePackages = "com.qingteng.cacheenhance.lab", order = 0)
@EnableTransactionManagement(order = 100)
public class MysqlApplication {
    static final String CACHE = "mysql-items:";

    static ConfigurableApplicationContext start(String isolation) {
        Properties properties = new Properties();
        properties.setProperty("lab.isolation", isolation);
        properties.setProperty("spring.main.banner-mode", "off");
        properties.setProperty("logging.level.root", "WARN");
        for (String area : new String[]{"plain", "default"}) {
            String p = "jetcache.remote." + area + ".";
            properties.setProperty(p + "type", area.equals("plain") ? "redis.lettuce" : "redis.consistency");
            properties.setProperty(p + "uri", System.getenv("JETCACHE_REDIS_URI"));
            properties.setProperty(p + "keyPrefix", "lab:" + area + ":");
            properties.setProperty(p + "valueEncoder", "JAVA");
            properties.setProperty(p + "valueDecoder", "JAVA");
            properties.setProperty(p + "keyConvertor", "FASTJSON2");
            properties.setProperty(p + "expireAfterWriteInMillis", "180000");
        }
        return new SpringApplicationBuilder(MysqlApplication.class).web(WebApplicationType.NONE)
                .properties(properties).run();
    }

    @Bean
    HikariDataSource dataSource(@Value("${lab.isolation}") String isolation) {
        HikariDataSource ds = new HikariDataSource();
        ds.setJdbcUrl(System.getenv("CACHE_LAB_JDBC_URL"));
        ds.setUsername(System.getenv("CACHE_LAB_DB_USER"));
        ds.setPassword(System.getenv("CACHE_LAB_DB_PASSWORD"));
        ds.setMaximumPoolSize(5);
        ds.setMinimumIdle(1);
        ds.setConnectionTimeout(10000);
        ds.setTransactionIsolation("TRANSACTION_" + isolation);
        ds.addDataSourceProperty("connectTimeout", "10000");
        ds.addDataSourceProperty("socketTimeout", "30000");
        return ds;
    }

    @Bean
    DataSourceTransactionManager transactionManager(HikariDataSource ds) {
        return new DataSourceTransactionManager(ds);
    }

    @Bean
    Items items(HikariDataSource ds, @Value("${lab.isolation}") String isolation) throws Exception {
        org.apache.ibatis.session.Configuration cfg = new org.apache.ibatis.session.Configuration();
        // Force both reads in one transaction to reach MySQL, even for the identical SELECT.
        cfg.setLocalCacheScope(LocalCacheScope.STATEMENT);
        cfg.addMapper(ItemMapper.class);
        SqlSessionFactoryBean factory = new SqlSessionFactoryBean();
        factory.setDataSource(ds);
        factory.setConfiguration(cfg);
        return new Items(new SqlSessionTemplate(factory.getObject()).getMapper(ItemMapper.class), isolation);
    }

    public interface ItemMapper {
        @Select("SELECT @@session.transaction_isolation")
        String isolation();

        @Select("SELECT CONNECTION_ID()")
        long connection();

        @Select("SELECT label FROM cache_lab_item WHERE id=#{id}")
        String read(@Param("id") String id);

        @Update("UPDATE cache_lab_item SET label=#{label} WHERE id=#{id}")
        int change(@Param("id") String id, @Param("label") String label);
    }

    public static class Items {
        private final AtomicInteger loads = new AtomicInteger();
        private final ItemMapper mapper;
        private final String isolation;

        Items(ItemMapper mapper, String isolation) {
            this.mapper = mapper;
            this.isolation = isolation;
        }

        public int loads() {
            return loads.get();
        }

        private void checkTransaction() {
            assertTrue(TransactionSynchronizationManager.isActualTransactionActive());
            assertEquals(isolation.replace('_', '-'), mapper.isolation());
        }

        @Cached(name = CACHE, key = "#id", expire = 180)
        @Transactional(readOnly = true)
        public String read(String id, Runnable afterSelect) {
            return select(id, afterSelect);
        }

        @Cached(area = "plain", name = CACHE, key = "#id", expire = 180)
        @Transactional(readOnly = true)
        public String plain(String id, Runnable afterSelect) {
            return select(id, afterSelect);
        }

        private String select(String id, Runnable afterSelect) {
            checkTransaction();
            loads.incrementAndGet();
            String captured = mapper.read(id);
            if (afterSelect != null) {
                assertNotNull(captured);
                long connection = mapper.connection();
                afterSelect.run();
                assertEquals(connection, mapper.connection());
                assertEquals(isolation.equals("READ_COMMITTED") ? "B" : captured, mapper.read(id),
                        "second nonlocking SELECT after the independent writer committed");
            }
            return captured;
        }

        @Transactional
        @CacheUpdate(name = CACHE, key = "#id", value = "#result")
        public String update(String id, String label, LongConsumer before, Runnable after, boolean rollback) {
            checkTransaction();
            if (before != null) before.accept(mapper.connection());
            assertEquals(1, mapper.change(id, label));
            if (after != null) after.run();
            if (rollback) TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
            return mapper.read(id);
        }

        @Transactional
        @CacheUpdate(area = "plain", name = CACHE, key = "#id", value = "#result")
        public String updatePlain(String id) {
            checkTransaction();
            assertEquals(1, mapper.change(id, "B"));
            return mapper.read(id);
        }

        @Transactional
        @CacheInvalidate(name = CACHE, key = "#id")
        public void invalidate(String id, Runnable committed) {
            checkTransaction();
            assertEquals(1, mapper.change(id, "B"));
            if (committed != null) onCommit(committed);
        }

        static void onCommit(Runnable callback) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    callback.run();
                }
            });
        }
    }
}
