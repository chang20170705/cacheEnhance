package com.qingteng.cacheenhance.jetcache.core;

import com.alicp.jetcache.template.QuickConfig;

import java.util.Objects;

public class CacheConvertContext {

    private final QuickConfig quickConfig;
    private boolean refreshHandled;
    private boolean loadingHandled;

    public CacheConvertContext(QuickConfig quickConfig) {
        this.quickConfig = Objects.requireNonNull(quickConfig, "quickConfig");
    }

    public QuickConfig getQuickConfig() {
        return quickConfig;
    }

    public String getArea() {
        return quickConfig.getArea();
    }

    public String getName() {
        return quickConfig.getName();
    }

    public boolean isRefreshHandled() {
        return refreshHandled;
    }

    public void markRefreshHandled() {
        this.refreshHandled = true;
    }

    public boolean isLoadingHandled() {
        return loadingHandled;
    }

    public void markLoadingHandled() {
        this.loadingHandled = true;
    }
}
