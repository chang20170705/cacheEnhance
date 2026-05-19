package com.qingteng.cacheenhance.jetcache.consistency.context;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsistencyCacheContextTest {

    @AfterEach
    void tearDown() {
        ConsistencyCacheContext.clear();
    }

    @Test
    @DisplayName("场景：ThreadLocal version 上下文嵌套与同 key 隔离；方式：同 key 压入 READ_LOAD/WRITE_UPDATE 两层，按栈顺序 pop 并校验清理")
    void contextIsKeyScopedAndStacked() {
        VersionContext first = ConsistencyCacheContext.push("k", 1, ConsistencyOperationType.READ_LOAD);
        VersionContext second = ConsistencyCacheContext.push("k", 2, ConsistencyOperationType.WRITE_UPDATE);

        assertSame(second, ConsistencyCacheContext.peek("k"));

        ConsistencyCacheContext.pop(second);
        assertSame(first, ConsistencyCacheContext.peek("k"));

        ConsistencyCacheContext.pop(first);
        assertNull(ConsistencyCacheContext.peek("k"));
        assertTrue(ConsistencyCacheContext.isEmpty());
    }

    @Test
    @DisplayName("场景：@CacheUpdate 调用链上下文清理；方式：压入 expected cache/key 后按 token pop，校验同 cache 可识别且清理后 ThreadLocal 为空")
    void cacheUpdateInvocationIsTokenScopedAndCleaned() {
        Object cache = new Object();
        ConsistencyCacheContext.CacheUpdateInvocation invocation =
                ConsistencyCacheContext.pushCacheUpdateInvocation(Collections.singleton(
                        ConsistencyCacheContext.expectedUpdate(cache, "k")));

        assertSame(invocation, ConsistencyCacheContext.currentCacheUpdateInvocation(cache));
        assertTrue(invocation.contains(cache, "k"));

        ConsistencyCacheContext.popCacheUpdateInvocation(invocation);

        assertNull(ConsistencyCacheContext.currentCacheUpdateInvocation(cache));
        assertTrue(ConsistencyCacheContext.isEmpty());
    }
}
