package com.qingteng.cacheenhance.jetcache.autorefresh;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "jetcache.auto-refresh")
public class CachedAutoRefreshProperties {

    private boolean enabled = true;
    private String leaderKey = "jetcache:auto-refresh:leader";
    private long leaderTtlInMillis = 120_000L;
    private long leaderRenewIntervalInMillis = 30_000L;
    private long leaderAcquireIntervalInMillis = 10_000L;
    private long leaderAcquireJitterInMillis = 5_000L;
    private int poolSize = 2;
    private double defaultIntervalRatio = 0.8D;
    private long minIntervalInMillis = 30_000L;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getLeaderKey() {
        return leaderKey;
    }

    public void setLeaderKey(String leaderKey) {
        this.leaderKey = leaderKey;
    }

    public long getLeaderTtlInMillis() {
        return leaderTtlInMillis;
    }

    public void setLeaderTtlInMillis(long leaderTtlInMillis) {
        this.leaderTtlInMillis = leaderTtlInMillis;
    }

    public long getLeaderRenewIntervalInMillis() {
        return leaderRenewIntervalInMillis;
    }

    public void setLeaderRenewIntervalInMillis(long leaderRenewIntervalInMillis) {
        this.leaderRenewIntervalInMillis = leaderRenewIntervalInMillis;
    }

    public long getLeaderAcquireIntervalInMillis() {
        return leaderAcquireIntervalInMillis;
    }

    public void setLeaderAcquireIntervalInMillis(long leaderAcquireIntervalInMillis) {
        this.leaderAcquireIntervalInMillis = leaderAcquireIntervalInMillis;
    }

    public long getLeaderAcquireJitterInMillis() {
        return leaderAcquireJitterInMillis;
    }

    public void setLeaderAcquireJitterInMillis(long leaderAcquireJitterInMillis) {
        this.leaderAcquireJitterInMillis = leaderAcquireJitterInMillis;
    }

    public int getPoolSize() {
        return poolSize;
    }

    public void setPoolSize(int poolSize) {
        this.poolSize = poolSize;
    }

    public double getDefaultIntervalRatio() {
        return defaultIntervalRatio;
    }

    public void setDefaultIntervalRatio(double defaultIntervalRatio) {
        this.defaultIntervalRatio = defaultIntervalRatio;
    }

    public long getMinIntervalInMillis() {
        return minIntervalInMillis;
    }

    public void setMinIntervalInMillis(long minIntervalInMillis) {
        this.minIntervalInMillis = minIntervalInMillis;
    }
}
