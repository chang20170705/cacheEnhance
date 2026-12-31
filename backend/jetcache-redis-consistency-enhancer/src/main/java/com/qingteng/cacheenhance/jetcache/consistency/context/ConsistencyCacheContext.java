// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.consistency.context;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

public final class ConsistencyCacheContext {

    private static final ThreadLocal<Deque<VersionContext>> CONTEXT = new ThreadLocal<>();
    private static final ThreadLocal<Deque<CacheUpdateInvocation>> CACHE_UPDATE_INVOCATIONS =
            new ThreadLocal<>();

    private ConsistencyCacheContext() {
    }

    public static VersionContext push(Object key, long version, ConsistencyOperationType operationType) {
        VersionContext context = new VersionContext(key, version, operationType);
        return push(context);
    }

    public static VersionContext push(Object key, long version, ConsistencyOperationType operationType, String ownerId) {
        VersionContext context = new VersionContext(key, version, operationType, ownerId);
        return push(context);
    }

    public static VersionContext push(Object key,
                                      long version,
                                      ConsistencyOperationType operationType,
                                      String ownerId,
                                      boolean writeStartedWithActiveMarker) {
        VersionContext context = new VersionContext(key, version, operationType, ownerId,
                writeStartedWithActiveMarker);
        return push(context);
    }

    public static VersionContext push(VersionContext context) {
        Deque<VersionContext> stack = CONTEXT.get();
        if (stack == null) {
            stack = new ArrayDeque<>();
            CONTEXT.set(stack);
        }
        stack.push(context);
        return context;
    }

    public static VersionContext peek(Object key) {
        return peek(null, key);
    }

    public static VersionContext peek(Object cache, Object key) {
        Deque<VersionContext> stack = CONTEXT.get();
        if (stack != null) {
            for (VersionContext candidate : stack) {
                if (candidate.matches(cache, key)) {
                    return candidate;
                }
            }
        }
        return null;
    }

    public static void pop(VersionContext expected) {
        Objects.requireNonNull(expected, "expected");
        Deque<VersionContext> stack = CONTEXT.get();
        if (stack != null && stack.remove(expected) && stack.isEmpty()) {
            CONTEXT.remove();
        }
    }

    public static void clear() {
        CONTEXT.remove();
        CACHE_UPDATE_INVOCATIONS.remove();
    }

    public static boolean isEmpty() {
        return CONTEXT.get() == null && CACHE_UPDATE_INVOCATIONS.get() == null;
    }

    public static ExpectedUpdate expectedUpdate(Object cache, Object key) {
        return new ExpectedUpdate(cache, key);
    }

    public static CacheUpdateInvocation pushCacheUpdateInvocation(Collection<ExpectedUpdate> expectedUpdates) {
        return pushCacheUpdateInvocation(null, expectedUpdates);
    }

    public static CacheUpdateInvocation pushCacheUpdateInvocation(Object target, Collection<ExpectedUpdate> expectedUpdates) {
        CacheUpdateInvocation invocation = new CacheUpdateInvocation(target, expectedUpdates);
        Deque<CacheUpdateInvocation> stack = CACHE_UPDATE_INVOCATIONS.get();
        if (stack == null) {
            stack = new ArrayDeque<>();
            CACHE_UPDATE_INVOCATIONS.set(stack);
        }
        stack.push(invocation);
        return invocation;
    }

    public static void popCacheUpdateInvocation(CacheUpdateInvocation expected) {
        Objects.requireNonNull(expected, "expected");
        Deque<CacheUpdateInvocation> stack = CACHE_UPDATE_INVOCATIONS.get();
        if (stack != null && stack.remove(expected) && stack.isEmpty()) {
            CACHE_UPDATE_INVOCATIONS.remove();
        }
    }

    public static CacheUpdateInvocation currentCacheUpdateInvocation(Object cache) {
        Deque<CacheUpdateInvocation> stack = CACHE_UPDATE_INVOCATIONS.get();
        if (stack != null) {
            for (CacheUpdateInvocation invocation : stack) {
                if (invocation.containsCache(cache)) {
                    return invocation;
                }
            }
        }
        return null;
    }

    public static final class CacheUpdateInvocation {
        private final Object target;
        private final List<ExpectedUpdate> expectedUpdates;
        private Function<Object, Object> batchKeyCheck;

        private CacheUpdateInvocation(Object target, Collection<ExpectedUpdate> expectedUpdates) {
            this.target = target;
            if (expectedUpdates == null || expectedUpdates.isEmpty()) {
                this.expectedUpdates = Collections.emptyList();
            } else {
                this.expectedUpdates = Collections.unmodifiableList(new ArrayList<>(expectedUpdates));
            }
        }

        public boolean containsCache(Object cache) {
            if (target == cache && target != null) {
                return true;
            }
            for (ExpectedUpdate expectedUpdate : expectedUpdates) {
                if (expectedUpdate.cache == cache) {
                    return true;
                }
            }
            return false;
        }

        public void setBatchKeyCheck(Function<Object, Object> batchKeyCheck) {
            this.batchKeyCheck = batchKeyCheck;
        }

        public Object checkBatchKeys(Object keys) {
            return batchKeyCheck == null ? keys : batchKeyCheck.apply(keys);
        }

        public boolean contains(Object cache, Object key) {
            for (ExpectedUpdate expectedUpdate : expectedUpdates) {
                if (expectedUpdate.cache == cache && Objects.equals(expectedUpdate.key, key)) {
                    return true;
                }
            }
            return false;
        }

        /** Legacy, manually pushed scopes have no enclosing annotation cleanup. */
        public List<Object> unmanagedKeys(Object cache) {
            if (target != null) {
                return Collections.emptyList();
            }
            List<Object> keys = new ArrayList<>();
            for (ExpectedUpdate expected : expectedUpdates) {
                if (expected.cache == cache) {
                    keys.add(expected.key);
                }
            }
            return keys;
        }
    }

    public static final class ExpectedUpdate {
        private final Object cache;
        private final Object key;

        private ExpectedUpdate(Object cache, Object key) {
            this.cache = Objects.requireNonNull(cache, "cache");
            this.key = key;
        }
    }
}
