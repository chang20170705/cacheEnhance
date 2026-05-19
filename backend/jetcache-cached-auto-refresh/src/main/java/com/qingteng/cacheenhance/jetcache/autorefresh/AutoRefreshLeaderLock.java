package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.qingteng.cacheenhance.jetcache.redis.RedisLeaseService;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

class AutoRefreshLeaderLock implements AutoRefreshLeadership {

    private final RedisLeaseService leaseService;
    private final byte[] lockKey;
    private final byte[] ownerToken;
    private final long ttlMillis;

    AutoRefreshLeaderLock(RedisLeaseService leaseService, String lockKey, String ownerToken, long ttlMillis) {
        this.leaseService = Objects.requireNonNull(leaseService, "leaseService");
        this.lockKey = bytes(Objects.requireNonNull(lockKey, "lockKey"));
        this.ownerToken = bytes(Objects.requireNonNull(ownerToken, "ownerToken"));
        this.ttlMillis = ttlMillis;
    }

    @Override
    public boolean acquireOrRenew() {
        return leaseService.acquireOrRenew(lockKey, ownerToken, ttlMillis);
    }

    @Override
    public boolean renew() {
        return leaseService.renew(lockKey, ownerToken, ttlMillis);
    }

    @Override
    public boolean release() {
        return leaseService.release(lockKey, ownerToken);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
