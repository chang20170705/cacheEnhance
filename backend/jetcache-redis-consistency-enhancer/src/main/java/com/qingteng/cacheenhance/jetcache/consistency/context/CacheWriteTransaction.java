package com.qingteng.cacheenhance.jetcache.consistency.context;

import org.aopalliance.intercept.MethodInvocation;
import org.springframework.aop.ProxyMethodInvocation;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Cache advice can surround transaction advice. By the time JetCache receives a
 * result, Spring may have rolled back normally or resumed a different transaction.
 * Bind the outcome to the same proxy invocation, never to a nested service call.
 */
public final class CacheWriteTransaction implements TransactionSynchronization, AutoCloseable {
    private static final String ATTRIBUTE = CacheWriteTransaction.class.getName();
    private static final int NO_TRANSACTION = -1;
    private static final ThreadLocal<CacheWriteTransaction> CURRENT = new ThreadLocal<>();
    private final CacheWriteTransaction parent = CURRENT.get();
    private ProxyMethodInvocation invocation;
    private boolean resumed;
    private int outcome = NO_TRANSACTION;

    private CacheWriteTransaction(MethodInvocation invocation) {
        if (invocation instanceof ProxyMethodInvocation) {
            this.invocation = (ProxyMethodInvocation) invocation;
            this.invocation.setUserAttribute(ATTRIBUTE, this);
        }
    }

    public static CacheWriteTransaction observe() {
        return TransactionSynchronizationManager.isActualTransactionActive()
                && TransactionSynchronizationManager.isSynchronizationActive() ? observe(null) : null;
    }

    public static CacheWriteTransaction observe(MethodInvocation invocation) {
        CacheWriteTransaction scope = new CacheWriteTransaction(invocation);
        if (TransactionSynchronizationManager.isActualTransactionActive()
                && TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(scope);
        }
        CURRENT.set(scope);
        return scope;
    }

    public static CacheWriteTransaction forInvocation(MethodInvocation invocation) {
        CacheWriteTransaction scope = CURRENT.get();
        return scope != null && invocation instanceof ProxyMethodInvocation
                && ((ProxyMethodInvocation) invocation).getUserAttribute(ATTRIBUTE) == scope ? scope : null;
    }

    /** Called by the transaction interceptor's proceed callback, after propagation is resolved. */
    public void enlist() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            // SYNCHRONIZATION_NEVER can hide even a new physical transaction
            // from TransactionSynchronizationManager. Its outcome is unknowable.
            if (TransactionAspectSupport.currentTransactionStatus().isNewTransaction()) {
                outcome = STATUS_UNKNOWN;
            }
            return;
        }
        outcome = STATUS_UNKNOWN;
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCompletion(int status) {
                    outcome = status;
                }
            });
        }
    }

    public static boolean rolledBack() {
        CacheWriteTransaction scope = CURRENT.get();
        return scope != null && scope.outcome == STATUS_ROLLED_BACK;
    }

    public static boolean outcomeUnknown() {
        CacheWriteTransaction scope = CURRENT.get();
        return scope != null && scope.outcome == STATUS_UNKNOWN;
    }

    public boolean needsInvalidation(boolean returned) {
        return outcome != STATUS_ROLLED_BACK && (returned || outcome != NO_TRANSACTION
                || TransactionSynchronizationManager.isActualTransactionActive());
    }

    @Override
    public void resume() {
        resumed = true;
    }

    public static boolean resumedWithinCall() {
        CacheWriteTransaction scope = CURRENT.get();
        return scope != null && scope.resumed;
    }

    @Override
    public void close() {
        if (invocation != null) {
            invocation.setUserAttribute(ATTRIBUTE, null);
            invocation = null;
        }
        if (parent == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(parent);
        }
    }
}
