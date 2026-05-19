package com.qingteng.cacheenhance.jetcache.redis;

import java.nio.charset.StandardCharsets;

public class DefaultRedisLeaseService implements RedisLeaseService {

    private static final byte[] ACQUIRE_SCRIPT = (
            "local v = redis.call('get', KEYS[1]);" +
            "if not v then redis.call('psetex', KEYS[1], ARGV[2], ARGV[1]); return 1; end;" +
            "if v == ARGV[1] then redis.call('pexpire', KEYS[1], ARGV[2]); return 1; end;" +
            "return 0;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] RENEW_SCRIPT = (
            "if redis.call('get', KEYS[1]) == ARGV[1] then redis.call('pexpire', KEYS[1], ARGV[2]); return 1; end;" +
            "return 0;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] RELEASE_SCRIPT = (
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]); end;" +
            "return 0;"
    ).getBytes(StandardCharsets.UTF_8);

    private final JetCacheEnhancerRedisService redisService;

    public DefaultRedisLeaseService(JetCacheEnhancerRedisService redisService) {
        this.redisService = redisService;
    }

    @Override
    public boolean acquireOrRenew(byte[] key, byte[] token, long ttlMillis) {
        return evalOne(ACQUIRE_SCRIPT, key, token, ttlMillis);
    }

    @Override
    public boolean renew(byte[] key, byte[] token, long ttlMillis) {
        return evalOne(RENEW_SCRIPT, key, token, ttlMillis);
    }

    @Override
    public boolean release(byte[] key, byte[] token) {
        Object result = redisService.eval(RELEASE_SCRIPT, RedisScriptOutput.INTEGER, new byte[][]{key}, token);
        return toLong(result) == 1L;
    }

    private boolean evalOne(byte[] script, byte[] key, byte[] token, long ttlMillis) {
        Object result = redisService.eval(script, RedisScriptOutput.INTEGER,
                new byte[][]{key}, token, Long.toString(ttlMillis).getBytes(StandardCharsets.UTF_8));
        return toLong(result) == 1L;
    }

    private static long toLong(Object value) {
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        if (value instanceof byte[]) {
            return Long.parseLong(new String((byte[]) value, StandardCharsets.UTF_8));
        }
        return Long.parseLong(String.valueOf(value));
    }
}
