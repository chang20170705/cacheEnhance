package com.qingteng.cacheenhance.jetcache.consistency.autoconfigure;

import com.qingteng.cacheenhance.jetcache.consistency.context.CommittedEventScope;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.EventListenerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalApplicationListener;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.event.TransactionalEventListenerFactory;

import java.lang.reflect.Method;

/** Decorate only Spring's AFTER_COMMIT listeners and keep the standard adapter. */
final class AfterCommitListenerFactory implements EventListenerFactory, Ordered {
    private final TransactionalEventListenerFactory delegate;

    AfterCommitListenerFactory(TransactionalEventListenerFactory delegate) {
        this.delegate = delegate;
    }

    @Override
    public int getOrder() {
        return delegate == null ? LOWEST_PRECEDENCE : delegate.getOrder() - 1;
    }

    @Override
    public boolean supportsMethod(Method method) {
        if (delegate == null || !delegate.supportsMethod(method)) {
            return false;
        }
        TransactionalEventListener listener =
                AnnotatedElementUtils.findMergedAnnotation(method, TransactionalEventListener.class);
        return listener != null && listener.phase() == TransactionPhase.AFTER_COMMIT;
    }

    @Override
    public ApplicationListener<?> createApplicationListener(String beanName, Class<?> type, Method method) {
        ApplicationListener<?> listener = delegate.createApplicationListener(beanName, type, method);
        if (listener instanceof TransactionalApplicationListener) {
            ((TransactionalApplicationListener<?>) listener).addCallback(new CommittedEventScope());
        }
        return listener;
    }
}
