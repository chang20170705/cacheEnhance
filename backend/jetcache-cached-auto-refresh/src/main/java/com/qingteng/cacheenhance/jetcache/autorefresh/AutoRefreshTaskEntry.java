package com.qingteng.cacheenhance.jetcache.autorefresh;

import java.util.Arrays;

public class AutoRefreshTaskEntry {

    private final Object[] args;
    private final Object cacheKey;

    public AutoRefreshTaskEntry(Object[] args, Object cacheKey) {
        this.args = args == null ? new Object[0] : Arrays.copyOf(args, args.length);
        this.cacheKey = cacheKey;
    }

    public Object[] getArgs() {
        return Arrays.copyOf(args, args.length);
    }

    public Object getCacheKey() {
        return cacheKey;
    }
}
