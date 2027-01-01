package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics;
import com.alicp.jetcache.CacheBuilder;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.SimpleCacheManager;
import com.alicp.jetcache.anno.support.SpringConfigProvider;
import com.alicp.jetcache.autoconfigure.ConfigTree;
import com.alicp.jetcache.autoconfigure.JetCacheAutoConfiguration;
import com.alicp.jetcache.autoconfigure.JetCacheCondition;
import com.alicp.jetcache.autoconfigure.RedisLettuceAutoConfiguration;
import com.alicp.jetcache.redis.lettuce.RedisLettuceCacheBuilder;
import com.alicp.jetcache.redis.lettuce.RedisLettuceCacheConfig;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyCacheManager;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyComputeIfAbsentCacheConverter;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyJetCacheRegistrar;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRefreshCacheConverter;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheBuilder;
import com.qingteng.cacheenhance.jetcache.consistency.core.ConsistencyRedisCacheConfig;
import com.alicp.jetcache.anno.aop.CacheAdvisor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.ConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.consistency.redis.LettuceConsistencyRedisExecutor;
import com.qingteng.cacheenhance.jetcache.core.JetCacheEnhancerCacheConverter;
import com.qingteng.cacheenhance.jetcache.redis.JetCacheEnhancerRedisService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.beans.factory.annotation.Autowired;
import com.qingteng.cacheenhance.jetcache.redis.lettuce.LettuceJetCacheEnhancerRedisService;
import org.springframework.context.event.EventListenerFactory;
import org.springframework.core.env.Environment;
import org.springframework.transaction.config.TransactionManagementConfigUtils;
import org.springframework.transaction.event.TransactionalEventListenerFactory;

import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;

@Configuration
@Import(ConsistencyMetricsConfiguration.class)
@AutoConfigureBefore(JetCacheAutoConfiguration.class)
@Conditional(ConsistencyRedisAutoConfiguration.ConsistencyRedisCondition.class)
public class ConsistencyRedisAutoConfiguration {

    private static final Logger logger = LoggerFactory.getLogger(ConsistencyRedisAutoConfiguration.class);

    public static final String AUTO_INIT_BEAN_NAME = "consistencyRedisAutoInit";

    @Bean
    public static BeanFactoryPostProcessor consistencyRedisAvailabilityLogger(Environment environment) {
        return beanFactory -> {
            if (beanFactory.getBeanNamesForType(JetCacheEnhancerRedisService.class, true, false).length == 0) {
                logger.debug("redis.consistency will use JetCache lettuce area configuration unless a JetCacheEnhancerRedisService bean is provided.");
            }
        };
    }

    @Bean(name = AUTO_INIT_BEAN_NAME)
    public ConsistencyRedisAutoInit consistencyRedisAutoInit(
            ObjectProvider<JetCacheEnhancerRedisService> redisServiceProvider) {
        return new ConsistencyRedisAutoInit(redisServiceProvider);
    }

    @Bean
    public static ConsistencyJetCacheAdvisorPostProcessorRegistrar consistencyJetCacheAdvisorPostProcessorRegistrar() {
        return new ConsistencyJetCacheAdvisorPostProcessorRegistrar();
    }

    @Bean
    public static EventListenerFactory consistencyAfterCommitListenerFactory(
            @Qualifier(TransactionManagementConfigUtils.TRANSACTIONAL_EVENT_LISTENER_FACTORY_BEAN_NAME)
            ObjectProvider<TransactionalEventListenerFactory> listenerFactory) {
        return new AfterCommitListenerFactory(listenerFactory.getIfAvailable());
    }

    @Bean
    public static ConsistencyCacheUpdateAnnotationValidator consistencyCacheUpdateAnnotationValidator() {
        return new ConsistencyCacheUpdateAnnotationValidator();
    }

    @Bean
    public ConsistencyJetCacheAdvisorVerifier consistencyJetCacheAdvisorVerifier(ObjectProvider<CacheAdvisor> cacheAdvisors) {
        return new ConsistencyJetCacheAdvisorVerifier(cacheAdvisors);
    }

    @Bean(name = "jcCacheManager", destroyMethod = "close")
    @ConditionalOnMissingBean(CacheManager.class)
    public SimpleCacheManager consistencyCacheManager(
            SpringConfigProvider springConfigProvider,
            ObjectProvider<JetCacheEnhancerCacheConverter> cacheConverters) {
        List<JetCacheEnhancerCacheConverter> converters = cacheConverters.orderedStream().collect(Collectors.toList());
        ConsistencyCacheManager cacheManager = new ConsistencyCacheManager(converters);
        cacheManager.setCacheBuilderTemplate(springConfigProvider.getCacheBuilderTemplate());
        return cacheManager;
    }

    @Bean
    @ConditionalOnMissingBean
    public ConsistencyRefreshCacheConverter consistencyRefreshCacheConverter() {
        return new ConsistencyRefreshCacheConverter();
    }

    @Bean
    @ConditionalOnMissingBean
    public ConsistencyComputeIfAbsentCacheConverter consistencyComputeIfAbsentCacheConverter() {
        return new ConsistencyComputeIfAbsentCacheConverter();
    }

    public static class ConsistencyRedisCondition extends JetCacheCondition {
        public ConsistencyRedisCondition() {
            super(ConsistencyJetCacheRegistrar.REMOTE_TYPE);
        }
    }

    public static class ConsistencyRedisAutoInit extends RedisLettuceAutoConfiguration.RedisLettuceAutoInit {

        private final ObjectProvider<JetCacheEnhancerRedisService> redisServiceProvider;

        private ConsistencyMetrics metrics = ConsistencyMetrics.NONE;

        @Autowired(required = false)
        void setMetrics(ConsistencyMetrics metrics) {
            this.metrics = metrics;
        }

        public ConsistencyRedisAutoInit() {
            this(null);
        }

        public ConsistencyRedisAutoInit(ObjectProvider<JetCacheEnhancerRedisService> redisServiceProvider) {
            this.redisServiceProvider = redisServiceProvider;
            this.typeNames = new String[]{ConsistencyJetCacheRegistrar.REMOTE_TYPE};
        }

        @Override
        protected CacheBuilder initCache(ConfigTree ct, String cacheAreaWithPrefix) {
            CacheBuilder lettuceBuilder = super.initCache(ct, cacheAreaWithPrefix);
            if (!(lettuceBuilder instanceof RedisLettuceCacheBuilder)) {
                throw new IllegalStateException("JetCache lettuce auto init did not create RedisLettuceCacheBuilder");
            }
            RedisLettuceCacheConfig redisConfig = ((RedisLettuceCacheBuilder<?>) lettuceBuilder).getConfig();
            ConsistencyRedisCacheBuilder<?> builder = ConsistencyRedisCacheBuilder.createConsistencyRedisCacheBuilder();
            copyLettuceConfig(redisConfig, builder.getConfig());
            builder.getConfig().setMetrics(metrics);
            JetCacheEnhancerRedisService redisService = redisServiceProvider == null ? null : redisServiceProvider.getIfAvailable();
            if (redisService != null) {
                builder.getConfig().setRedisService(redisService);
            }
            ConsistencyRedisExecutor redisExecutor = consistencyRedisExecutor(cacheAreaWithPrefix, redisService);
            builder.getConfig().setRedisExecutor(redisExecutor);
            parseConsistencyConfig(ct, builder.getConfig());
            return builder;
        }

        /**
         * Creates the area-scoped Redis script executor and stores it in JetCache customContainer.
         *
         * <p>The executor is bound to the same Lettuce commands JetCache created for this area, so
         * consistency scripts and cache value operations use one Redis configuration source.</p>
         */
        private ConsistencyRedisExecutor consistencyRedisExecutor(String cacheAreaWithPrefix,
                                                                 JetCacheEnhancerRedisService redisService) {
            String key = ConsistencyJetCacheRegistrar.scriptExecutorKey(cacheAreaWithPrefix);
            Object existing = autoConfigureBeans.getCustomContainer().get(key);
            if (existing instanceof ConsistencyRedisExecutor) {
                return (ConsistencyRedisExecutor) existing;
            }
            ConsistencyRedisExecutor executor;
            if (redisService != null) {
                executor = new LettuceConsistencyRedisExecutor(redisService, metrics);
            } else {
                Object commands = autoConfigureBeans.getCustomContainer().get(cacheAreaWithPrefix + ".commands");
                executor = new LettuceConsistencyRedisExecutor(new LettuceJetCacheEnhancerRedisService(commands), metrics);
            }
            autoConfigureBeans.getCustomContainer().put(key, executor);
            return executor;
        }

        private void copyLettuceConfig(RedisLettuceCacheConfig source, ConsistencyRedisCacheConfig target) {
            target.setKeyConvertor(source.getKeyConvertor());
            target.setExpireAfterWriteInMillis(source.getExpireAfterWriteInMillis());
            target.setExpireAfterAccessInMillis(source.getExpireAfterAccessInMillis());
            target.setDefaultExpireInMillis(source.getDefaultExpireInMillis());
            target.setCacheNullValue(source.isCacheNullValue());
            target.setCachePenetrationProtect(source.isCachePenetrationProtect());
            target.setPenetrationProtectTimeout(source.getPenetrationProtectTimeout());
            target.setLoader(source.getLoader());
            target.setRefreshPolicy(source.getRefreshPolicy());
            target.setMonitors(source.getMonitors());
            target.setTryLockInquiryCount(source.getTryLockInquiryCount());
            target.setTryLockLockCount(source.getTryLockLockCount());
            target.setTryLockUnlockCount(source.getTryLockUnlockCount());

            target.setKeyPrefix(source.getKeyPrefix());
            target.setKeyPrefixSupplier(source.getKeyPrefixSupplier());
            target.setValueEncoder(source.getValueEncoder());
            target.setValueDecoder(source.getValueDecoder());
            target.setBroadcastChannel(source.getBroadcastChannel());

            target.setRedisClient(source.getRedisClient());
            target.setConnection(source.getConnection());
            target.setPubSubConnection(source.getPubSubConnection());
            target.setConnectionManager(source.getConnectionManager());
            target.setAsyncResultTimeoutInMillis(source.getAsyncResultTimeoutInMillis());
        }

        private void parseConsistencyConfig(ConfigTree ct, ConsistencyRedisCacheConfig target) {
            String versionTtlExtraInMillis = ct.getProperty("versionTtlExtraInMillis");
            if (versionTtlExtraInMillis != null) {
                target.setVersionTtlExtra(Duration.ofMillis(Long.parseLong(versionTtlExtraInMillis)));
            }
            String rejectPermanentCacheTtl = ct.getProperty("rejectPermanentCacheTtl");
            if (rejectPermanentCacheTtl != null) {
                target.setRejectPermanentCacheTtl(Boolean.parseBoolean(rejectPermanentCacheTtl));
            }
            String versionKeyPrefix = ct.getProperty("versionKeyPrefix");
            if (versionKeyPrefix != null && !versionKeyPrefix.trim().isEmpty()) {
                target.setVersionKeyPrefix(versionKeyPrefix.trim());
            }
            String writeMarkerTimeoutInMillis = ct.getProperty("writeMarkerTimeoutInMillis");
            if (writeMarkerTimeoutInMillis != null) {
                target.setWriteMarkerTimeout(Duration.ofMillis(Long.parseLong(writeMarkerTimeoutInMillis)));
            }
            String writeMarkerKeyTtlInMillis = ct.getProperty("writeMarkerKeyTtlInMillis");
            if (writeMarkerKeyTtlInMillis != null) {
                target.setWriteMarkerKeyTtl(Duration.ofMillis(Long.parseLong(writeMarkerKeyTtlInMillis)));
            }
            String writeMarkerKeyPrefix = ct.getProperty("writeMarkerKeyPrefix");
            if (writeMarkerKeyPrefix != null && !writeMarkerKeyPrefix.trim().isEmpty()) {
                target.setWriteMarkerKeyPrefix(writeMarkerKeyPrefix.trim());
            }
        }
    }
}
