package com.qingteng.cacheenhance.jetcache.consistency.core;

import io.lettuce.core.cluster.SlotHash;

import java.nio.charset.StandardCharsets;

public final class VersionKeyGenerator {

    static final String REFRESH_LOCK_PREFIX = "__jc_refresh_lock__:";
    static final String REFRESH_TIMESTAMP_PREFIX = "__jc_refresh_ts__:";

    private static final byte LEFT_BRACE = '{';
    private static final byte RIGHT_BRACE = '}';

    private VersionKeyGenerator() {
    }

    /** Reject an alias even when the business key prefix is empty or supplied dynamically. */
    public static void validateCacheKey(byte[] key, ConsistencyRedisCacheConfig<?, ?> config) {
        for (byte[] prefix : config.metadataPrefixes()) {
            if (key.length < prefix.length) {
                continue;
            }
            int i = 0;
            while (i < prefix.length && key[i] == prefix[i]) {
                i++;
            }
            if (i == prefix.length) {
                throw new IllegalArgumentException("Redis business key uses reserved metadata prefix "
                        + new String(prefix, StandardCharsets.UTF_8));
            }
        }
    }

    public static byte[] versionKey(byte[] cacheKey, String prefix) {
        return derivedKey(cacheKey, prefix);
    }

    public static byte[] markerKey(byte[] cacheKey, String prefix) {
        return derivedKey(cacheKey, prefix);
    }

    static byte[] refreshTimestampKey(byte[] cacheKey) {
        return derivedKey(cacheKey, REFRESH_TIMESTAMP_PREFIX);
    }

    static byte[] refreshLockKey(byte[] cacheKey) {
        return derivedKey(cacheKey, REFRESH_LOCK_PREFIX + "owners:");
    }

    static byte[] refreshLockVersionKey(byte[] cacheKey) {
        return derivedKey(cacheKey, REFRESH_LOCK_PREFIX + "v:");
    }

    private static byte[] derivedKey(byte[] cacheKey, String prefix) {
        byte[] prefixBytes = prefix.getBytes(StandardCharsets.UTF_8);
        int start = indexOf(cacheKey, LEFT_BRACE, 0);
        int end = start < 0 ? -1 : indexOf(cacheKey, RIGHT_BRACE, start + 1);
        if (start >= 0 && end > start + 1) {
            // The old representation of "{x}" also represented the untagged key "x".
            // Escape the ambiguous form and the escape marker itself, preserving user:{x}.
            if ((start == 0 && end == cacheKey.length - 1) || cacheKey[0] == '~') {
                return concat(prefixBytes, new byte[]{'~', 't'}, cacheKey);
            }
            return concat(prefixBytes, cacheKey);
        }
        if (cacheKey.length > 0 && indexOf(cacheKey, RIGHT_BRACE, 0) < 0) {
            return concat(prefixBytes, new byte[]{LEFT_BRACE}, cacheKey, new byte[]{RIGHT_BRACE});
        }
        // A literal '}' would end the wrapper too early. Supply a separate tag in
        // the original slot, retaining the entire binary key as the identity.
        byte[] tag = SlotTags.TAGS[SlotHash.getSlot(cacheKey)];
        return concat(prefixBytes, new byte[]{'~', 's', LEFT_BRACE}, tag, new byte[]{RIGHT_BRACE, ':'}, cacheKey);
    }

    private static final class SlotTags {
        // Only keys that cannot be wrapped need this table. A decimal tag contains no braces.
        private static final byte[][] TAGS = build();

        private static byte[][] build() {
            byte[][] tags = new byte[SlotHash.SLOT_COUNT][];
            int missing = tags.length;
            for (int i = 0; missing > 0; i++) {
                byte[] token = Integer.toString(i).getBytes(StandardCharsets.US_ASCII);
                int slot = SlotHash.getSlot(token);
                if (tags[slot] == null) {
                    tags[slot] = token;
                    missing--;
                }
            }
            return tags;
        }
    }

    private static int indexOf(byte[] value, byte target, int from) {
        for (int i = from; i < value.length; i++) {
            if (value[i] == target) {
                return i;
            }
        }
        return -1;
    }

    private static byte[] concat(byte[]... parts) {
        int length = 0;
        for (byte[] part : parts) {
            length += part.length;
        }
        byte[] result = new byte[length];
        int offset = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, result, offset, part.length);
            offset += part.length;
        }
        return result;
    }
}
