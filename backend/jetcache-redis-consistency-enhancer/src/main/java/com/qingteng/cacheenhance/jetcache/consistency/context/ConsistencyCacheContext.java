package com.qingteng.cacheenhance.jetcache.consistency.context;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class ConsistencyCacheContext {

    private static final ThreadLocal<Map<Object, Deque<VersionContext>>> CONTEXT =
            ThreadLocal.withInitial(HashMap::new);
    private static final ThreadLocal<Deque<CacheUpdateInvocation>> CACHE_UPDATE_INVOCATIONS =
            ThreadLocal.withInitial(ArrayDeque::new);

    private ConsistencyCacheContext() {
    }

    public static VersionContext push(Object key, long version, ConsistencyOperationType operationType) {
        VersionContext context = new VersionContext(key, version, operationType);
        CONTEXT.get().computeIfAbsent(key, ignored -> new ArrayDeque<>()).push(context);
        return context;
    }

    public static VersionContext push(Object key, long version, ConsistencyOperationType operationType, String ownerId) {
        VersionContext context = new VersionContext(key, version, operationType, ownerId);
        CONTEXT.get().computeIfAbsent(key, ignored -> new ArrayDeque<>()).push(context);
        return context;
    }

    public static VersionContext push(Object key,
                                      long version,
                                      ConsistencyOperationType operationType,
                                      String ownerId,
                                      boolean writeStartedWithActiveMarker) {
        VersionContext context = new VersionContext(key, version, operationType, ownerId,
                writeStartedWithActiveMarker);
        CONTEXT.get().computeIfAbsent(key, ignored -> new ArrayDeque<>()).push(context);
        return context;
    }

    public static VersionContext peek(Object key) {
        Deque<VersionContext> stack = CONTEXT.get().get(key);
        return stack == null || stack.isEmpty() ? null : stack.peek();
    }

    public static void pop(VersionContext expected) {
        Objects.requireNonNull(expected, "expected");
        Map<Object, Deque<VersionContext>> byKey = CONTEXT.get();
        Deque<VersionContext> stack = byKey.get(expected.getKey());
        if (stack == null || stack.isEmpty()) {
            cleanupIfEmpty(byKey);
            return;
        }
        VersionContext current = stack.peek();
        if (current == expected) {
            stack.pop();
        } else {
            stack.remove(expected);
        }
        if (stack.isEmpty()) {
            byKey.remove(expected.getKey());
        }
        cleanupIfEmpty(byKey);
    }

    public static void clear() {
        CONTEXT.remove();
        CACHE_UPDATE_INVOCATIONS.remove();
    }

    public static boolean isEmpty() {
        return CONTEXT.get().isEmpty() && CACHE_UPDATE_INVOCATIONS.get().isEmpty();
    }

    public static ExpectedUpdate expectedUpdate(Object cache, Object key) {
        return new ExpectedUpdate(cache, key);
    }

    public static CacheUpdateInvocation pushCacheUpdateInvocation(Collection<ExpectedUpdate> expectedUpdates) {
        CacheUpdateInvocation invocation = new CacheUpdateInvocation(expectedUpdates);
        CACHE_UPDATE_INVOCATIONS.get().push(invocation);
        return invocation;
    }

    public static void popCacheUpdateInvocation(CacheUpdateInvocation expected) {
        Objects.requireNonNull(expected, "expected");
        Deque<CacheUpdateInvocation> stack = CACHE_UPDATE_INVOCATIONS.get();
        if (stack.isEmpty()) {
            cleanupUpdateInvocationsIfEmpty(stack);
            return;
        }
        CacheUpdateInvocation current = stack.peek();
        if (current == expected) {
            stack.pop();
        } else {
            stack.remove(expected);
        }
        cleanupUpdateInvocationsIfEmpty(stack);
    }

    public static CacheUpdateInvocation currentCacheUpdateInvocation(Object cache) {
        for (CacheUpdateInvocation invocation : CACHE_UPDATE_INVOCATIONS.get()) {
            if (invocation.containsCache(cache)) {
                return invocation;
            }
        }
        return null;
    }

    private static void cleanupIfEmpty(Map<Object, Deque<VersionContext>> byKey) {
        if (byKey.isEmpty()) {
            CONTEXT.remove();
        }
    }

    private static void cleanupUpdateInvocationsIfEmpty(Deque<CacheUpdateInvocation> stack) {
        if (stack.isEmpty()) {
            CACHE_UPDATE_INVOCATIONS.remove();
        }
    }

    public static final class CacheUpdateInvocation {
        private final List<ExpectedUpdate> expectedUpdates;

        private CacheUpdateInvocation(Collection<ExpectedUpdate> expectedUpdates) {
            if (expectedUpdates == null || expectedUpdates.isEmpty()) {
                this.expectedUpdates = Collections.emptyList();
            } else {
                this.expectedUpdates = Collections.unmodifiableList(new ArrayList<>(expectedUpdates));
            }
        }

        public boolean containsCache(Object cache) {
            for (ExpectedUpdate expectedUpdate : expectedUpdates) {
                if (expectedUpdate.cache == cache) {
                    return true;
                }
            }
            return false;
        }

        public boolean contains(Object cache, Object key) {
            for (ExpectedUpdate expectedUpdate : expectedUpdates) {
                if (expectedUpdate.cache == cache && Objects.equals(expectedUpdate.key, key)) {
                    return true;
                }
            }
            return false;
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
