package com.qingteng.cacheenhance.jetcache.consistency.core;

import java.nio.charset.StandardCharsets;

public final class VersionKeyGenerator {

    private VersionKeyGenerator() {
    }

    public static byte[] versionKey(byte[] cacheKey, String prefix) {
        return derivedKey(cacheKey, prefix);
    }

    public static byte[] markerKey(byte[] cacheKey, String prefix) {
        return derivedKey(cacheKey, prefix);
    }

    private static byte[] derivedKey(byte[] cacheKey, String prefix) {
        String keyText = new String(cacheKey, StandardCharsets.UTF_8);
        if (hasValidHashTag(keyText)) {
            return (prefix + keyText).getBytes(StandardCharsets.UTF_8);
        }
        return (prefix + "{" + keyText + "}").getBytes(StandardCharsets.UTF_8);
    }

    private static boolean hasValidHashTag(String keyText) {
        int start = keyText.indexOf('{');
        if (start < 0) {
            return false;
        }
        int end = keyText.indexOf('}', start + 1);
        return end > start + 1;
    }
}
