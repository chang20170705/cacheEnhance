// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.core;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * One frame per synchronous cache load. Only the innermost invocation can see its snapshots.
 * The cache is the unwrapped cache instance, so equal keys in different caches are independent.
 */
public final class ReadLoadContext {

    private static final ThreadLocal<ReadLoadContext> CURRENT = new ThreadLocal<>();
    private static final Object UNSET = new Object();

    private final ReadLoadContext parent;
    private final Object cache;
    private final Object key;
    private final Set<?> keys;
    private Object token;
    private boolean invokingLoader;
    private Object snapshot = UNSET;
    private Map<Object, Map<Object, Object>> snapshots;

    private ReadLoadContext(Object cache, Object key, Set<?> keys) {
        this.parent = CURRENT.get();
        this.cache = cache;
        this.key = key;
        this.keys = keys;
    }

    /** Compatibility entry point for callers without an explicit cache or key scope. */
    public static void enter() {
        CURRENT.set(new ReadLoadContext(null, null, null));
    }

    public static void enter(Object cache, Object key) {
        CURRENT.set(new ReadLoadContext(Objects.requireNonNull(cache, "cache"), key, null));
    }

    public static void enterAll(Object cache, Set<?> keys) {
        CURRENT.set(new ReadLoadContext(Objects.requireNonNull(cache, "cache"), null,
                keys == null ? Collections.emptySet() : new HashSet<>(keys)));
    }

    public static void exit() {
        ReadLoadContext frame = CURRENT.get();
        if (frame == null || frame.parent == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(frame.parent);
        }
    }

    public static boolean isActive() {
        return CURRENT.get() != null;
    }

    /** A PUT explicitly issued by loader code is a write, not its eventual read fill. */
    public static void setInvokingLoader(boolean invoking) {
        CURRENT.get().invokingLoader = invoking;
    }

    public static boolean isInvokingLoader() {
        ReadLoadContext frame = CURRENT.get();
        return frame != null && frame.invokingLoader;
    }

    /** Identity for comparing invocation nesting without retaining the frame or its snapshots. */
    public static Object currentFrame() {
        ReadLoadContext frame = CURRENT.get();
        if (frame == null) {
            return null;
        }
        if (frame.token == null) {
            frame.token = new Object();
        }
        return frame.token;
    }

    public static boolean isActive(Object cache, Object key) {
        ReadLoadContext frame = CURRENT.get();
        return frame != null && frame.matches(cache, key);
    }

    private boolean matches(Object target, Object candidate) {
        return cache == null || (cache == target
                && (keys == null ? Objects.equals(key, candidate) : keys.contains(candidate)));
    }

    /**
     * Pin the first observation until exit, including a null snapshot after a failed read.
     * Later GETs inside a loader cannot authorize an older value against a newer version.
     */
    public static void putIfAbsent(Object cache, Object key, Object snapshot) {
        ReadLoadContext frame = CURRENT.get();
        if (frame == null || !frame.matches(cache, key)) {
            return;
        }
        if (frame.cache != null && frame.keys == null) {
            if (frame.snapshot == UNSET) {
                frame.snapshot = snapshot;
            }
            return;
        }
        if (frame.snapshots == null) {
            frame.snapshots = new IdentityHashMap<>();
        }
        Map<Object, Object> byKey = frame.snapshots.computeIfAbsent(cache, ignored -> new HashMap<>());
        if (!byKey.containsKey(key)) {
            byKey.put(key, snapshot);
        }
    }

    /** Revoke the current snapshot without permitting a later GET to replace it. */
    public static void discard(Object cache, Object key) {
        ReadLoadContext frame = CURRENT.get();
        if (frame == null || (cache != null && frame.cache != null && frame.cache != cache)) {
            return;
        }
        if (frame.cache != null && frame.keys == null && Objects.equals(frame.key, key)) {
            frame.snapshot = null;
        } else if (frame.snapshots != null) {
            frame.snapshots.forEach((target, byKey) -> {
                if (cache == null || target == cache) {
                    byKey.replace(key, null);
                }
            });
        }
    }

    public static Object get(Object cache, Object key) {
        ReadLoadContext frame = CURRENT.get();
        if (frame == null || !frame.matches(cache, key)) {
            return null;
        }
        if (frame.cache != null && frame.keys == null) {
            return frame.snapshot == UNSET ? null : frame.snapshot;
        }
        Map<Object, Object> byKey = frame.snapshots == null ? null : frame.snapshots.get(cache);
        return byKey == null ? null : byKey.get(key);
    }
}
