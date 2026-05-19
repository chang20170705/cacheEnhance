package com.qingteng.cacheenhance.jetcache.autorefresh.autoconfigure;

import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.anno.support.SpringConfigProvider;
import com.qingteng.cacheenhance.jetcache.autorefresh.CachedAutoRefreshManager;
import com.qingteng.cacheenhance.jetcache.autorefresh.CachedAutoRefreshProperties;
import com.qingteng.cacheenhance.jetcache.autorefresh.CachedAutoRefreshScanner;
import com.qingteng.cacheenhance.jetcache.autorefresh.PreAutoRefreshCache;
import com.qingteng.cacheenhance.jetcache.redis.DefaultRedisLeaseService;
import com.qingteng.cacheenhance.jetcache.redis.JetCacheEnhancerRedisService;
import com.qingteng.cacheenhance.jetcache.redis.RedisLeaseService;
import com.qingteng.cacheenhance.jetcache.redis.springdata.SpringDataJetCacheEnhancerRedisService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializer;

@Configuration
@ConditionalOnClass({RedisConnectionFactory.class, RedisTemplate.class})
@AutoConfigureAfter(RedisAutoConfiguration.class)
@EnableConfigurationProperties(CachedAutoRefreshProperties.class)
public class CachedAutoRefreshAutoConfiguration {

    private static final Logger logger = LoggerFactory.getLogger(CachedAutoRefreshAutoConfiguration.class);

    @Bean
    public static BeanFactoryPostProcessor cachedAutoRefreshRedisAvailabilityLogger(Environment environment) {
        return beanFactory -> {
            boolean enabled = Boolean.parseBoolean(environment.getProperty("jetcache.auto-refresh.enabled", "true"));
            if (enabled && beanFactory.getBeanNamesForType(RedisConnectionFactory.class, true, false).length == 0) {
                logger.error("jetcache cached auto-refresh is enabled, but no Spring Data RedisConnectionFactory bean exists. "
                        + "Auto-refresh leader election requires Spring Data Redis; auto-refresh manager will not be created.");
            }
        };
    }

    @Bean
    @ConditionalOnBean(RedisConnectionFactory.class)
    @ConditionalOnMissingBean(name = "cachedAutoRefreshRedisTemplate")
    public RedisTemplate<byte[], byte[]> cachedAutoRefreshRedisTemplate(RedisConnectionFactory connectionFactory) {
        RedisTemplate<byte[], byte[]> template = new RedisTemplate<>();
        template.setConnectionFactory(connectionFactory);
        template.setKeySerializer(RedisSerializer.byteArray());
        template.setValueSerializer(RedisSerializer.byteArray());
        template.setHashKeySerializer(RedisSerializer.byteArray());
        template.setHashValueSerializer(RedisSerializer.byteArray());
        template.afterPropertiesSet();
        return template;
    }

    @Bean
    @ConditionalOnBean(RedisConnectionFactory.class)
    @ConditionalOnMissingBean(name = "cachedAutoRefreshRedisLeaseService")
    public RedisLeaseService cachedAutoRefreshRedisLeaseService(
            @Qualifier("cachedAutoRefreshRedisTemplate") RedisTemplate<byte[], byte[]> cachedAutoRefreshRedisTemplate) {
        JetCacheEnhancerRedisService redisService =
                new SpringDataJetCacheEnhancerRedisService(cachedAutoRefreshRedisTemplate);
        return new DefaultRedisLeaseService(redisService);
    }

    @Bean
    @ConditionalOnBean(RedisConnectionFactory.class)
    @ConditionalOnMissingBean
    public CachedAutoRefreshManager cachedAutoRefreshManager(CachedAutoRefreshProperties properties,
                                                             RedisLeaseService cachedAutoRefreshRedisLeaseService,
                                                             PreAutoRefreshCache preAutoRefreshCache) {
        return new CachedAutoRefreshManager(properties, cachedAutoRefreshRedisLeaseService, preAutoRefreshCache);
    }

    @Bean
    @ConditionalOnMissingBean
    public PreAutoRefreshCache preAutoRefreshCache() {
        return new PreAutoRefreshCache();
    }

    @Bean
    @ConditionalOnBean({CachedAutoRefreshManager.class, SpringConfigProvider.class, CacheManager.class})
    @ConditionalOnMissingBean
    public CachedAutoRefreshScanner cachedAutoRefreshScanner(CachedAutoRefreshManager manager,
                                                             CachedAutoRefreshProperties properties,
                                                             SpringConfigProvider springConfigProvider,
                                                             CacheManager cacheManager) {
        return new CachedAutoRefreshScanner(manager, properties, springConfigProvider, cacheManager);
    }
}
