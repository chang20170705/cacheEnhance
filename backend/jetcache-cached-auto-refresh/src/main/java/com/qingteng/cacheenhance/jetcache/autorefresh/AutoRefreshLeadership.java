package com.qingteng.cacheenhance.jetcache.autorefresh;

interface AutoRefreshLeadership {

    boolean acquireOrRenew();

    boolean renew();

    boolean release();
}
