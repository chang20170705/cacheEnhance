// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.autorefresh;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.concurrent.TimeUnit;

@Documented
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface CachedAutoRefresh {

    String args();

    long initialDelay() default 0L;

    long interval() default -1L;

    /** A non-positive value inherits the configured default interval ratio. */
    double intervalRatio() default -1D;

    /** Optional per-task minimum in timeUnit. The global minimum is always in milliseconds. */
    long minInterval() default -1L;

    long randomDelay() default 0L;

    boolean spread() default false;

    TimeUnit timeUnit() default TimeUnit.MILLISECONDS;
}
