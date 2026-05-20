package com.qingteng.cacheenhance.jetcache.consistency.core;

import java.nio.charset.StandardCharsets;

public final class VersionKeyGenerator {

    private static final byte LEFT_BRACE = '{';
    private static final byte RIGHT_BRACE = '}';

    private VersionKeyGenerator() {
    }

    public static byte[] versionKey(byte[] cacheKey, String prefix) {
        return derivedKey(cacheKey, prefix);
    }

    public static byte[] markerKey(byte[] cacheKey, String prefix) {
        return derivedKey(cacheKey, prefix);
    }

    private static byte[] derivedKey(byte[] cacheKey, String prefix) {
        byte[] prefixBytes = prefix.getBytes(StandardCharsets.UTF_8);
        if (hasValidHashTag(cacheKey)) {
            return concat(prefixBytes, cacheKey);
        }
        return concat(prefixBytes, new byte[]{LEFT_BRACE}, cacheKey, new byte[]{RIGHT_BRACE});
    }

    private static boolean hasValidHashTag(byte[] cacheKey) {
        int start = indexOf(cacheKey, LEFT_BRACE, 0);
        if (start < 0) {
            return false;
        }
        int end = indexOf(cacheKey, RIGHT_BRACE, start + 1);
        return end > start + 1;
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
