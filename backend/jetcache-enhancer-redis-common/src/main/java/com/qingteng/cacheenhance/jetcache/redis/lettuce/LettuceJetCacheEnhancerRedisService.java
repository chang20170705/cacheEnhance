package com.qingteng.cacheenhance.jetcache.redis.lettuce;

import com.qingteng.cacheenhance.jetcache.redis.JetCacheEnhancerRedisService;
import com.qingteng.cacheenhance.jetcache.redis.RedisScriptOutput;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.sync.RedisScriptingCommands;
import io.lettuce.core.api.sync.RedisStringCommands;

public class LettuceJetCacheEnhancerRedisService implements JetCacheEnhancerRedisService {

    private final Object commands;

    public LettuceJetCacheEnhancerRedisService(Object commands) {
        this.commands = commands;
    }

    @Override
    public byte[] get(byte[] key) {
        return stringCommands().get(key);
    }

    @Override
    public boolean setNxPx(byte[] key, byte[] value, long ttlMillis) {
        SetArgs args = SetArgs.Builder.nx();
        if (ttlMillis > 0) {
            args.px(ttlMillis);
        }
        return "OK".equals(stringCommands().set(key, value, args));
    }

    @Override
    public Object eval(byte[] script, RedisScriptOutput output, byte[][] keys, byte[]... args) {
        return scriptingCommands().eval(script, outputType(output), keys, args);
    }

    @SuppressWarnings("unchecked")
    private RedisStringCommands<byte[], byte[]> stringCommands() {
        return (RedisStringCommands<byte[], byte[]>) commands;
    }

    @SuppressWarnings("unchecked")
    private RedisScriptingCommands<byte[], byte[]> scriptingCommands() {
        return (RedisScriptingCommands<byte[], byte[]>) commands;
    }

    private static ScriptOutputType outputType(RedisScriptOutput output) {
        switch (output) {
            case INTEGER:
                return ScriptOutputType.INTEGER;
            case VALUE:
                return ScriptOutputType.VALUE;
            case MULTI:
                return ScriptOutputType.MULTI;
            default:
                throw new IllegalArgumentException("unsupported redis script output: " + output);
        }
    }
}
