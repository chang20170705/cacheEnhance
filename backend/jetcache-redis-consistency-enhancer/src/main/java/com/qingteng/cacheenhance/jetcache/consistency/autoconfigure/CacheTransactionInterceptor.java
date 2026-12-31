package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.qingteng.cacheenhance.jetcache.consistency.context.CacheWriteTransaction;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.springframework.transaction.interceptor.TransactionInterceptor;

import java.lang.reflect.AccessibleObject;
import java.lang.reflect.Method;

/**
 * Keep Spring's transaction manager, propagation and rollback rules intact.
 * Its proceed callback is the first point inside the actual transaction, including
 * REQUIRES_NEW, regardless of the configured order of the transaction advisor.
 */
final class CacheTransactionInterceptor implements MethodInterceptor {
    private final TransactionInterceptor delegate;

    CacheTransactionInterceptor(TransactionInterceptor delegate) {
        this.delegate = delegate;
    }

    @Override
    public Object invoke(MethodInvocation invocation) throws Throwable {
        CacheWriteTransaction write = CacheWriteTransaction.forInvocation(invocation);
        if (write == null) {
            return delegate.invoke(invocation);
        }
        return delegate.invoke(new MethodInvocation() {
            @Override
            public Object proceed() throws Throwable {
                write.enlist();
                return invocation.proceed();
            }

            @Override
            public Method getMethod() {
                return invocation.getMethod();
            }

            @Override
            public Object[] getArguments() {
                return invocation.getArguments();
            }

            @Override
            public Object getThis() {
                return invocation.getThis();
            }

            @Override
            public AccessibleObject getStaticPart() {
                return invocation.getStaticPart();
            }
        });
    }
}
