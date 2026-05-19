package com.qingteng.cacheenhance.jetcache.redis;

public interface RedisLeaseService {

    boolean acquireOrRenew(byte[] key, byte[] token, long ttlMillis);

    boolean renew(byte[] key, byte[] token, long ttlMillis);

    boolean release(byte[] key, byte[] token);
}
