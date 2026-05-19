package com.qingteng.cacheenhance.jetcache.redis;

public interface JetCacheEnhancerRedisService {

    byte[] get(byte[] key);

    boolean setNxPx(byte[] key, byte[] value, long ttlMillis);

    Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args);
}
