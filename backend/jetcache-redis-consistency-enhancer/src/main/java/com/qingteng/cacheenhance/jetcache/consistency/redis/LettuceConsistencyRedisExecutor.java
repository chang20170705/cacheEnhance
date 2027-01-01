// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.redis;

import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics;
import com.qingteng.cacheenhance.jetcache.consistency.metrics.ConsistencyMetrics.Event;
import com.qingteng.cacheenhance.jetcache.redis.JetCacheEnhancerRedisService;
import com.qingteng.cacheenhance.jetcache.redis.RedisScriptOutput;
import com.qingteng.cacheenhance.jetcache.redis.lettuce.LettuceJetCacheEnhancerRedisService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;

public class LettuceConsistencyRedisExecutor implements ConsistencyRedisExecutor {

    private static final Logger logger = LoggerFactory.getLogger(LettuceConsistencyRedisExecutor.class);

    // A snapshot or cancelled write can leave a longer-lived value in place.
    // Read PTTL before SET/INCR to distinguish a missing version (-2) from a permanent one (-1).
    // Once a CAS replaces the value or invalidation deletes it, its own TTL applies instead.
    private static final String PREVIOUS_VERSION_TTL = "local ttl = redis.call('pttl', KEYS[1]);";
    private static final String EXTEND_VERSION_TTL =
            "if ARGV[1] == '-1' then redis.call('persist', KEYS[1]); " +
            "elseif ttl ~= -1 and ttl < tonumber(ARGV[1]) then redis.call('pexpire', KEYS[1], ARGV[1]); end;";

    private static final byte[] READ_VERSION_SCRIPT = (
            "redis.replicate_commands();" +
            PREVIOUS_VERSION_TTL +
            "local v = redis.call('get', KEYS[1]);" +
            "if not v then redis.call('set', KEYS[1], '0'); v = '0'; end;" +
            EXTEND_VERSION_TTL +
            "return v;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] INCR_VERSION_SCRIPT = (
            "redis.replicate_commands();" +
            PREVIOUS_VERSION_TTL +
            "local v = redis.call('incr', KEYS[1]);" +
            EXTEND_VERSION_TTL +
            "return v;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] HAS_ACTIVE_WRITE_SCRIPT = (
            "redis.replicate_commands();" +
            "local t = redis.call('time'); local now = t[1] * 1000 + math.floor(t[2] / 1000);" +
            "redis.call('zremrangebyscore', KEYS[1], 0, '(' .. tostring(now - ARGV[2]));" +
            "local c = redis.call('zcard', KEYS[1]);" +
            "if c == 0 then redis.call('del', KEYS[1]); else redis.call('pexpire', KEYS[1], ARGV[3]); end;" +
            "return c;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] READ_SNAPSHOT_SCRIPT = (
            "redis.replicate_commands();" +
            PREVIOUS_VERSION_TTL +
            "local t = redis.call('time'); local now = t[1] * 1000 + math.floor(t[2] / 1000);" +
            "local expired = redis.call('zremrangebyscore', KEYS[2], 0, '(' .. tostring(now - ARGV[3]));" +
            "local c = redis.call('zcard', KEYS[2]);" +
            "if c == 0 then redis.call('del', KEYS[2]); else redis.call('pexpire', KEYS[2], ARGV[4]); end;" +
            "local v = redis.call('get', KEYS[1]);" +
            "if not v then redis.call('set', KEYS[1], '0'); v = '0'; end;" +
            EXTEND_VERSION_TTL +
            "return {v, c, expired};"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] BEGIN_WRITE_SCRIPT = (
            "redis.replicate_commands();" +
            PREVIOUS_VERSION_TTL +
            "local t = redis.call('time'); local now = t[1] * 1000 + math.floor(t[2] / 1000);" +
            "local expired = redis.call('zremrangebyscore', KEYS[2], 0, '(' .. tostring(now - ARGV[4]));" +
            "local c = redis.call('zcard', KEYS[2]);" +
            // Redis does not roll back a script error. INCR must succeed before we create an owner.
            "redis.call('incr', KEYS[1]);" +
            EXTEND_VERSION_TTL +
            "redis.call('zadd', KEYS[2], now, ARGV[2]);" +
            "redis.call('pexpire', KEYS[2], ARGV[5]);" +
            "return {redis.call('get', KEYS[1]), c, expired};"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] INVALIDATE_SCRIPT = (
            "redis.replicate_commands();" +
            "local t = redis.call('time'); local now = t[1] * 1000 + math.floor(t[2] / 1000);" +
            "redis.call('zremrangebyscore', KEYS[3], 0, '(' .. tostring(now - ARGV[3]));" +
            "redis.call('del', KEYS[1]);" +
            "redis.call('incr', KEYS[2]);" +
            "if ARGV[1] == '-1' then redis.call('persist', KEYS[2]); else redis.call('pexpire', KEYS[2], ARGV[1]); end;" +
            "if ARGV[5] then redis.call('zrem', KEYS[3], ARGV[5]); end;" +
            "if redis.call('zcard', KEYS[3]) == 0 then redis.call('del', KEYS[3]); else redis.call('pexpire', KEYS[3], ARGV[4]); end;" +
            "return 1;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final String STORE_VALUE =
            "if ARGV[3] == '-1' then redis.call('set', KEYS[1], ARGV[2]); " +
            "else redis.call('psetex', KEYS[1], ARGV[3], ARGV[2]); end;";

    private static final String REFRESH_CAS_VERSION_TTL =
            "if ARGV[4] == '-1' then redis.call('persist', KEYS[2]); " +
            "else redis.call('pexpire', KEYS[2], ARGV[4]); end;";

    private static final byte[] READ_LOAD_CAS_PUT_SCRIPT = (
            "redis.replicate_commands();" +
            // A real snapshot always creates the version key. Its absence cannot match version zero.
            "if redis.call('get', KEYS[2]) ~= ARGV[1] then return 0; end;" +
            STORE_VALUE +
            REFRESH_CAS_VERSION_TTL +
            "return 1;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] WRITE_CAS_PUT_SCRIPT = (
            "redis.replicate_commands();" +
            "local t = redis.call('time'); local now = t[1] * 1000 + math.floor(t[2] / 1000);" +
            "redis.call('zremrangebyscore', KEYS[3], 0, '(' .. tostring(now - ARGV[7]));" +
            // ZREM consumes the writer's lease exactly once and tells us whether it was still live.
            "local owned = redis.call('zrem', KEYS[3], ARGV[5]);" +
            "if redis.call('zcard', KEYS[3]) > 0 then redis.call('pexpire', KEYS[3], ARGV[8]); end;" +
            "if owned == 1 and redis.call('get', KEYS[2]) == ARGV[1] then " +
            STORE_VALUE +
            REFRESH_CAS_VERSION_TTL +
            "return 1; end;" +
            // A DB update may have committed after its owner expired. Fence reads that started
            // during this gap. A failed direct put must leave the existing value untouched.
            "if ARGV[6] == 'WRITE_UPDATE' then " +
            "redis.call('del', KEYS[1]);" +
            "redis.call('incr', KEYS[2]);" +
            REFRESH_CAS_VERSION_TTL +
            "end; return 0;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] END_WRITE_SCRIPT = (
            "redis.replicate_commands();" +
            "local t = redis.call('time'); local now = t[1] * 1000 + math.floor(t[2] / 1000);" +
            "redis.call('zremrangebyscore', KEYS[1], 0, '(' .. tostring(now - ARGV[3]));" +
            "redis.call('zrem', KEYS[1], ARGV[1]);" +
            "if redis.call('zcard', KEYS[1]) == 0 then redis.call('del', KEYS[1]); else redis.call('pexpire', KEYS[1], ARGV[4]); end;" +
            "return 1;"
    ).getBytes(StandardCharsets.UTF_8);

    private static final byte[] DELETE_AND_END_WRITE_SCRIPT = (
            "redis.replicate_commands();" +
            "local t = redis.call('time'); local now = t[1] * 1000 + math.floor(t[2] / 1000);" +
            "redis.call('zremrangebyscore', KEYS[2], 0, '(' .. tostring(now - ARGV[3]));" +
            "redis.call('del', KEYS[1]);" +
            "redis.call('zrem', KEYS[2], ARGV[1]);" +
            "if redis.call('zcard', KEYS[2]) == 0 then redis.call('del', KEYS[2]); else redis.call('pexpire', KEYS[2], ARGV[4]); end;" +
            "return 1;"
    ).getBytes(StandardCharsets.UTF_8);

    private final JetCacheEnhancerRedisService redisService;
    private final ConsistencyMetrics metrics;

    public LettuceConsistencyRedisExecutor(Object commands) {
        this(new LettuceJetCacheEnhancerRedisService(commands));
    }

    public LettuceConsistencyRedisExecutor(JetCacheEnhancerRedisService redisService) {
        this(redisService, ConsistencyMetrics.NONE);
    }

    public LettuceConsistencyRedisExecutor(JetCacheEnhancerRedisService redisService, ConsistencyMetrics metrics) {
        this.redisService = redisService;
        this.metrics = metrics;
    }

    private void recordExpired(List<?> values) {
        // Older or custom transports can still return only the version and owner count.
        if (values.size() > 2 && values.get(2) instanceof Number) {
            ConsistencyMetrics.record(metrics, Event.MARKER_EXPIRED, ((Number) values.get(2)).longValue());
        }
    }

    @Override
    public byte[] get(byte[] cacheKey) {
        return redisService.get(cacheKey);
    }

    @Override
    public long readVersion(byte[] versionKey, long versionTtlMillis) {
        Object result = redisService.eval(READ_VERSION_SCRIPT, RedisScriptOutput.VALUE,
                new byte[][]{versionKey}, toBytes(versionTtlMillis));
        return parseLong(result);
    }

    @Override
    public ReadSnapshot readSnapshot(byte[] versionKey,
                                     byte[] writeMarkerKey,
                                     long versionTtlMillis,
                                     long nowMillis,
                                     long writeMarkerTimeoutMillis,
                                     long writeMarkerKeyTtlMillis) {
        Object result = redisService.eval(READ_SNAPSHOT_SCRIPT, RedisScriptOutput.MULTI,
                new byte[][]{versionKey, writeMarkerKey},
                toBytes(versionTtlMillis),
                toBytes(nowMillis),
                toBytes(writeMarkerTimeoutMillis),
                toBytes(writeMarkerKeyTtlMillis));
        if (!(result instanceof List) || ((List<?>) result).size() < 2) {
            throw new IllegalStateException("unexpected readSnapshot result: " + result);
        }
        List<?> values = (List<?>) result;
        recordExpired(values);
        return new ReadSnapshot(parseLong(values.get(0)), parseLong(values.get(1)) > 0L);
    }

    @Override
    public long incrVersion(byte[] versionKey, long versionTtlMillis) {
        Object result = redisService.eval(INCR_VERSION_SCRIPT, RedisScriptOutput.INTEGER,
                new byte[][]{versionKey}, toBytes(versionTtlMillis));
        return parseLong(result);
    }

    @Override
    public boolean hasActiveWrite(byte[] writeMarkerKey,
                                  long nowMillis,
                                  long writeMarkerTimeoutMillis,
                                  long writeMarkerKeyTtlMillis) {
        Object result = redisService.eval(HAS_ACTIVE_WRITE_SCRIPT, RedisScriptOutput.INTEGER,
                new byte[][]{writeMarkerKey},
                toBytes(nowMillis),
                toBytes(writeMarkerTimeoutMillis),
                toBytes(writeMarkerKeyTtlMillis));
        return parseLong(result) > 0L;
    }

    @Override
    public WriteSnapshot beginWrite(byte[] versionKey,
                                    byte[] writeMarkerKey,
                                    String ownerId,
                                    long nowMillis,
                                    long writeMarkerTimeoutMillis,
                                    long writeMarkerKeyTtlMillis,
                                    long versionTtlMillis) {
        try {
            Object result = redisService.eval(BEGIN_WRITE_SCRIPT, RedisScriptOutput.MULTI,
                    new byte[][]{versionKey, writeMarkerKey},
                    toBytes(versionTtlMillis),
                    ownerId.getBytes(StandardCharsets.UTF_8),
                    toBytes(nowMillis),
                    toBytes(writeMarkerTimeoutMillis),
                    toBytes(writeMarkerKeyTtlMillis));
            if (!(result instanceof List) || ((List<?>) result).size() < 2) {
                throw new IllegalStateException("unexpected beginWrite result: " + result);
            }
            List<?> values = (List<?>) result;
            recordExpired(values);
            return new WriteSnapshot(parseLong(values.get(0)), parseLong(values.get(1)) > 0L);
        } catch (RuntimeException failure) {
            // Redis may have installed our unique token before the response was lost.
            // There is no WriteSnapshot for the caller to clean up yet. Never replay BEGIN.
            try {
                endWrite(writeMarkerKey, ownerId, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis);
            } catch (RuntimeException cleanup) {
                if (cleanup != failure) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
    }

    @Override
    public CasPutOutcome casPut(byte[] cacheKey,
                                byte[] versionKey,
                                byte[] writeMarkerKey,
                                long expectedVersion,
                                String ownerId,
                                byte[] value,
                                long cacheTtlMillis,
                                long versionTtlMillis,
                                long nowMillis,
                                long writeMarkerTimeoutMillis,
                                long writeMarkerKeyTtlMillis,
                                CasPutMode mode) {
        Object result;
        if (mode == CasPutMode.READ_LOAD) {
            result = redisService.eval(READ_LOAD_CAS_PUT_SCRIPT, RedisScriptOutput.INTEGER,
                    new byte[][]{cacheKey, versionKey},
                    toBytes(expectedVersion),
                    value,
                    toBytes(cacheTtlMillis),
                    toBytes(versionTtlMillis));
        } else {
            result = redisService.eval(WRITE_CAS_PUT_SCRIPT, RedisScriptOutput.INTEGER,
                    new byte[][]{cacheKey, versionKey, writeMarkerKey},
                    toBytes(expectedVersion),
                    value,
                    toBytes(cacheTtlMillis),
                    toBytes(versionTtlMillis),
                    ownerId == null ? new byte[0] : ownerId.getBytes(StandardCharsets.UTF_8),
                    mode.name().getBytes(StandardCharsets.UTF_8),
                    toBytes(writeMarkerTimeoutMillis),
                    toBytes(writeMarkerKeyTtlMillis));
        }
        long code = parseLong(result);
        if (code == 1L) {
            return CasPutOutcome.SUCCESS;
        }
        return CasPutOutcome.VERSION_CONFLICT;
    }

    @Override
    public boolean endWrite(byte[] writeMarkerKey,
                            String ownerId,
                            long nowMillis,
                            long writeMarkerTimeoutMillis,
                            long writeMarkerKeyTtlMillis) {
        return evalCleanup(END_WRITE_SCRIPT,
                new byte[][]{writeMarkerKey},
                ownerId.getBytes(StandardCharsets.UTF_8),
                toBytes(nowMillis),
                toBytes(writeMarkerTimeoutMillis),
                toBytes(writeMarkerKeyTtlMillis));
    }

    @Override
    public boolean deleteAndEndWrite(byte[] cacheKey,
                                     byte[] writeMarkerKey,
                                     String ownerId,
                                     long nowMillis,
                                     long writeMarkerTimeoutMillis,
                                     long writeMarkerKeyTtlMillis) {
        Object result = redisService.eval(DELETE_AND_END_WRITE_SCRIPT, RedisScriptOutput.INTEGER,
                new byte[][]{cacheKey, writeMarkerKey},
                ownerId.getBytes(StandardCharsets.UTF_8),
                toBytes(nowMillis),
                toBytes(writeMarkerTimeoutMillis),
                toBytes(writeMarkerKeyTtlMillis));
        return parseLong(result) == 1L;
    }

    @Override
    public boolean invalidateAndEndWrite(byte[] cacheKey,
                                         byte[] versionKey,
                                         byte[] writeMarkerKey,
                                         String ownerId,
                                         long versionTtlMillis,
                                         long nowMillis,
                                         long writeMarkerTimeoutMillis,
                                         long writeMarkerKeyTtlMillis) {
        return evalCleanup(INVALIDATE_SCRIPT,
                new byte[][]{cacheKey, versionKey, writeMarkerKey},
                toBytes(versionTtlMillis),
                toBytes(nowMillis),
                toBytes(writeMarkerTimeoutMillis),
                toBytes(writeMarkerKeyTtlMillis),
                ownerId.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public boolean invalidate(byte[] cacheKey,
                              byte[] versionKey,
                              byte[] writeMarkerKey,
                              long versionTtlMillis,
                              long nowMillis,
                              long writeMarkerTimeoutMillis,
                              long writeMarkerKeyTtlMillis) {
        return evalCleanup(INVALIDATE_SCRIPT,
                new byte[][]{cacheKey, versionKey, writeMarkerKey},
                toBytes(versionTtlMillis),
                toBytes(nowMillis),
                toBytes(writeMarkerTimeoutMillis),
                toBytes(writeMarkerKeyTtlMillis));
    }

    @Override
    public boolean putIfAbsent(byte[] cacheKey, byte[] value, long cacheTtlMillis) {
        return redisService.setNxPx(cacheKey, value, cacheTtlMillis);
    }

    // Only retry operations that remove a token or invalidate a value. If Redis executed
    // the first invalidation, a second one can advance the version again and cost a miss.
    // A CAS, a business write or an unversioned DEL cannot safely use this retry.
    private boolean evalCleanup(byte[] script, byte[][] keys, byte[]... args) {
        try {
            return parseLong(redisService.eval(script, RedisScriptOutput.INTEGER, keys, args)) == 1L;
        } catch (RuntimeException first) {
            if (Thread.currentThread().isInterrupted()) {
                throw first;
            }
            if (script == INVALIDATE_SCRIPT) {
                ConsistencyMetrics.record(metrics, Event.INVALIDATE_RETRY, 1);
            }
            logger.warn("Retrying Redis {} once after {}", script == END_WRITE_SCRIPT ? "owner release" : "invalidation",
                    first.getClass().getSimpleName());
            try {
                return parseLong(redisService.eval(script, RedisScriptOutput.INTEGER, keys, args)) == 1L;
            } catch (RuntimeException retry) {
                if (retry != first) {
                    first.addSuppressed(retry);
                }
                throw first;
            }
        }
    }

    private static byte[] toBytes(long value) {
        return Long.toString(value).getBytes(StandardCharsets.UTF_8);
    }

    private static long parseLong(Object value) {
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        if (value instanceof byte[]) {
            return Long.parseLong(new String((byte[]) value, StandardCharsets.UTF_8));
        }
        return Long.parseLong(String.valueOf(value));
    }
}
