package com.qingteng.cacheenhance.jetcache.consistency.redis;

public enum CasPutOutcome {
    SUCCESS,
    VERSION_CONFLICT,
    FAIL
}
