package com.qingteng.cacheenhance.jetcache.redis.springdata;

import com.qingteng.cacheenhance.jetcache.redis.JetCacheEnhancerRedisService;
import com.qingteng.cacheenhance.jetcache.redis.RedisScriptOutput;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;

public class SpringDataJetCacheEnhancerRedisService implements JetCacheEnhancerRedisService {

    private final RedisTemplate<byte[], byte[]> redisTemplate;

    public SpringDataJetCacheEnhancerRedisService(RedisTemplate<byte[], byte[]> redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @Override
    public byte[] get(byte[] key) {
        return redisTemplate.execute((RedisCallback<byte[]>) connection -> connection.get(key));
    }

    @Override
    public boolean setNxPx(byte[] key, byte[] value, long ttlMillis) {
        Boolean result = redisTemplate.execute((RedisCallback<Boolean>) connection -> {
            if (ttlMillis > 0) {
                return connection.set(key, value,
                        org.springframework.data.redis.core.types.Expiration.milliseconds(ttlMillis),
                        org.springframework.data.redis.connection.RedisStringCommands.SetOption.ifAbsent());
            }
            return connection.setNX(key, value);
        });
        return Boolean.TRUE.equals(result);
    }

    @Override
    public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
        return redisTemplate.execute((RedisCallback<Object>) connection ->
                connection.scriptingCommands().eval(script, returnType(output), keys.length, merge(keys, args)));
    }

    private static ReturnType returnType(RedisScriptOutput output) {
        switch (output) {
            case INTEGER:
                return ReturnType.INTEGER;
            case VALUE:
                return ReturnType.VALUE;
            case MULTI:
                return ReturnType.MULTI;
            default:
                throw new IllegalArgumentException("unsupported redis script output: " + output);
        }
    }

    private static byte[][] merge(byte[][] keys, byte[][] args) {
        byte[][] merged = new byte[keys.length + args.length][];
        System.arraycopy(keys, 0, merged, 0, keys.length);
        System.arraycopy(args, 0, merged, keys.length, args.length);
        return merged;
    }
}
