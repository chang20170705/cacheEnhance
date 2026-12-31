package com.qingteng.cacheenhance.jetcache.consistency.core;

import io.lettuce.core.cluster.SlotHash;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
    @DisplayName("空标签、孤立右括号和二进制键的全部元数据与业务键同槽且相互独立")
    void metadataRetainsIdentityAndSlot() {
        Set<ByteBuffer> seen = new HashSet<>();
        for (String key : new String[]{"", "x", "{x}", "{x}:tail", "~t{x}", "~s{x}:key", "user:{}",
                "user:a}b", "a{}{b}", "a}b{c}", "{", "}", "{{", "{{}", "user:{1",
                "{user:{1}", "user:{1}", "user:{1}:a", "user:{1}:b"}) {
            checkKeys(bytes(key), seen);
        }
        checkKeys(new byte[]{(byte) 0xff, '}', 0}, seen);
        checkKeys(new byte[]{(byte) 0xfe, '}', 0}, seen);
    }

    private void checkKeys(byte[] key, Set<ByteBuffer> seen) {
        for (byte[] metadata : new byte[][]{VersionKeyGenerator.versionKey(key, "v:"),
                VersionKeyGenerator.markerKey(key, "m:"), VersionKeyGenerator.refreshTimestampKey(key),
                VersionKeyGenerator.refreshLockKey(key), VersionKeyGenerator.refreshLockVersionKey(key)}) {
            assertEquals(SlotHash.getSlot(key), SlotHash.getSlot(metadata), text(key));
            assertTrue(seen.add(ByteBuffer.wrap(metadata)), text(metadata));
        }
    }

    @Test
    void rejectsReservedPhysicalNamesAndAmbiguousMetadataPrefixes() {
        ConsistencyRedisCacheConfig<String, String> config = new ConsistencyRedisCacheConfig<>();
        for (String name : new String[]{"__jc_ver__:{u}", "__jc_writing__:{u}", "__jc_refresh_ts__:{u}",
                "__jc_refresh_lock__:owners:{u}"}) {
            assertThrows(IllegalArgumentException.class, () -> VersionKeyGenerator.validateCacheKey(bytes(name), config));
        }
        VersionKeyGenerator.validateCacheKey(bytes("user:__jc_ver__:{u}"), config);
        config.setVersionKeyPrefix("new:");
        assertThrows(IllegalArgumentException.class, () -> VersionKeyGenerator.validateCacheKey(bytes("new:{u}"), config));
        for (String bad : new String[]{"new:", "new:sub:", "__jc_refresh_", "bad:{tag}:"}) {
            config.setWriteMarkerKeyPrefix(bad);
            assertThrows(IllegalArgumentException.class, config::validateConsistencyConfig);
        }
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
