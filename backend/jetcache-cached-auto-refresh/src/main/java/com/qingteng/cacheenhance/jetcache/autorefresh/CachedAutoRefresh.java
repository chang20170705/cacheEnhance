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

    double intervalRatio() default 0.8D;

    long minInterval() default 30_000L;

    long randomDelay() default 0L;

    boolean spread() default false;

    TimeUnit timeUnit() default TimeUnit.MILLISECONDS;
}
