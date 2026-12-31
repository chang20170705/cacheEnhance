package com.qingteng.cacheenhance.jetcache.consistency.context;

import org.springframework.context.ApplicationEvent;
import org.springframework.transaction.event.TransactionalApplicationListener;

/**
 * Spring delivers AFTER_COMMIT events during afterCompletion, when transaction
 * resources are still bound but synchronizations have already been cleared.
 * A fallback listener call without a real commit does not run these callbacks.
 */
public final class CommittedEventScope implements TransactionalApplicationListener.SynchronizationCallback {
    private static final ThreadLocal<Integer> DEPTH = new ThreadLocal<>();

    @Override
    public void preProcessEvent(ApplicationEvent event) {
        Integer depth = DEPTH.get();
        DEPTH.set(depth == null ? 1 : depth + 1);
    }

    @Override
    public void postProcessEvent(ApplicationEvent event, Throwable failure) {
        int depth = DEPTH.get();
        if (depth == 1) {
            DEPTH.remove();
        } else {
            DEPTH.set(depth - 1);
        }
    }

    public static boolean isActive() {
        return DEPTH.get() != null;
    }
}
