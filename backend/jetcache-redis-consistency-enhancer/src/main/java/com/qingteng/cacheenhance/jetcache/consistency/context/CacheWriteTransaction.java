package com.qingteng.cacheenhance.jetcache.consistency.context;

import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Cache advice can surround transaction advice. A REQUIRES_NEW call then returns to
 * JetCache after Spring has resumed the outer transaction. Track actual suspension
 * rather than guessing the order or propagation from method annotations.
 */
public final class CacheWriteTransaction implements TransactionSynchronization, AutoCloseable {
    private boolean resumed;
    private boolean closed;

    private CacheWriteTransaction() {
    }

    public static CacheWriteTransaction observe() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.isSynchronizationActive()) {
            return null;
        }
        CacheWriteTransaction scope = new CacheWriteTransaction();
        TransactionSynchronizationManager.registerSynchronization(scope);
        return scope;
    }

    @Override
    public void resume() {
        resumed = true;
    }

    public static boolean resumedWithinCall() {
        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            if (sync instanceof CacheWriteTransaction) {
                CacheWriteTransaction scope = (CacheWriteTransaction) sync;
                if (!scope.closed && scope.resumed) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public void close() {
        closed = true;
    }
}
