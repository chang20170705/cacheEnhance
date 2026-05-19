package com.qingteng.cacheenhance.jetcache.consistency.core;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VersionTtlResolverTest {

    @Test
    @DisplayName("场景：普通 cacheTTL；方式：传入 1 小时 TTL 和 30 分钟额外窗口，校验 versionTTL = cacheTTL + extra")
    void positiveCacheTtlAddsExtraWindow() {
        long ttl = VersionTtlResolver.resolveVersionTtlMillis(1, TimeUnit.HOURS, Duration.ofMinutes(30), false);

        assertEquals(TimeUnit.MINUTES.toMillis(90), ttl);
    }

    @Test
    @DisplayName("场景：永久 cacheTTL 默认允许；方式：传入 0 TTL 且 reject=false，校验 versionKey 也按永久 TTL 处理")
    void permanentCacheTtlKeepsVersionPermanentByDefault() {
        long ttl = VersionTtlResolver.resolveVersionTtlMillis(0, TimeUnit.MILLISECONDS, Duration.ofMinutes(30), false);

        assertEquals(VersionTtlResolver.PERMANENT_TTL_MILLIS, ttl);
    }

    @Test
    @DisplayName("场景：永久 cacheTTL 配置拒绝；方式：传入 0 TTL 且 reject=true，校验快速失败")
    void permanentCacheTtlCanBeRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> VersionTtlResolver.resolveVersionTtlMillis(0, TimeUnit.MILLISECONDS, Duration.ofMinutes(30), true));
    }
}
