package com.qingteng.cacheenhance.jetcache.consistency.core;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class VersionKeyGeneratorTest {

    @Test
    @DisplayName("场景：cacheKey 不含 hash tag；方式：生成 version/marker key，校验用完整 cacheKey 作为 Redis Cluster hash tag")
    void wrapsWholeCacheKeyWhenHashTagMissing() {
        byte[] cacheKey = bytes("user:1");

        assertEquals("__jc_ver__:{user:1}", text(VersionKeyGenerator.versionKey(cacheKey, "__jc_ver__:")));
        assertEquals("__jc_writing__:{user:1}", text(VersionKeyGenerator.markerKey(cacheKey, "__jc_writing__:")));
    }

    @Test
    @DisplayName("场景：cacheKey 已含有效 hash tag；方式：生成 version/marker key，校验只追加派生前缀且保留原 hash tag")
    void reusesExistingHashTagWhenCacheKeyAlreadyHasOne() {
        byte[] cacheKey = bytes("user:{1}");

        assertEquals("__jc_ver__:user:{1}", text(VersionKeyGenerator.versionKey(cacheKey, "__jc_ver__:")));
        assertEquals("__jc_writing__:user:{1}", text(VersionKeyGenerator.markerKey(cacheKey, "__jc_writing__:")));
    }

    @Test
    @DisplayName("场景：cacheKey 含空 hash tag；方式：按 Redis Cluster 规则视为无效 tag，校验回退到完整 cacheKey 包 tag")
    void wrapsWholeCacheKeyWhenHashTagIsEmpty() {
        byte[] cacheKey = bytes("user:{}");

        assertEquals("__jc_ver__:{user:{}}", text(VersionKeyGenerator.versionKey(cacheKey, "__jc_ver__:")));
    }

    @Test
    @DisplayName("场景：cacheKey hash tag 缺少右括号；方式：按无效 tag 处理，校验回退到完整 cacheKey 包 tag")
    void wrapsWholeCacheKeyWhenHashTagIsUnclosed() {
        byte[] cacheKey = bytes("user:{1");

        assertEquals("__jc_ver__:{user:{1}", text(VersionKeyGenerator.versionKey(cacheKey, "__jc_ver__:")));
    }

    @Test
    @DisplayName("场景：cacheKey 是非 UTF-8 二进制字节；方式：生成派生 key 后按字节校验原始 cacheKey 未被字符串转码破坏")
    void preservesBinaryCacheKeyBytes() {
        byte[] cacheKey = new byte[]{(byte) 0xFF, 'u', ':', 1};

        assertArrayEquals(new byte[]{'p', ':', '{', (byte) 0xFF, 'u', ':', 1, '}'},
                VersionKeyGenerator.versionKey(cacheKey, "p:"));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(byte[] value) {
        return new String(value, StandardCharsets.UTF_8);
    }
}
