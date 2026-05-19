package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.alicp.jetcache.Cache;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class AutoRefreshTaskDefinition {

    private final String taskId;
    private final String beanName;
    private final Object proxyBean;
    private final Method invocationMethod;
    private final Cache cache;
    private final List<AutoRefreshTaskEntry> entries;
    private final long initialDelayMillis;
    private final long intervalMillis;
    private final long randomDelayMillis;
    private final boolean spread;

    public AutoRefreshTaskDefinition(String taskId,
                                     String beanName,
                                     Object proxyBean,
                                     Method invocationMethod,
                                     Cache cache,
                                     List<AutoRefreshTaskEntry> entries,
                                     long initialDelayMillis,
                                     long intervalMillis,
                                     long randomDelayMillis,
                                     boolean spread) {
        this.taskId = taskId;
        this.beanName = beanName;
        this.proxyBean = proxyBean;
        this.invocationMethod = invocationMethod;
        this.cache = cache;
        this.entries = Collections.unmodifiableList(new ArrayList<>(entries));
        this.initialDelayMillis = initialDelayMillis;
        this.intervalMillis = intervalMillis;
        this.randomDelayMillis = randomDelayMillis;
        this.spread = spread;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getBeanName() {
        return beanName;
    }

    public Object getProxyBean() {
        return proxyBean;
    }

    public Method getInvocationMethod() {
        return invocationMethod;
    }

    public Cache getCache() {
        return cache;
    }

    public List<AutoRefreshTaskEntry> getEntries() {
        return entries;
    }

    public long getInitialDelayMillis() {
        return initialDelayMillis;
    }

    public long getIntervalMillis() {
        return intervalMillis;
    }

    public long getRandomDelayMillis() {
        return randomDelayMillis;
    }

    public boolean isSpread() {
        return spread;
    }
}
