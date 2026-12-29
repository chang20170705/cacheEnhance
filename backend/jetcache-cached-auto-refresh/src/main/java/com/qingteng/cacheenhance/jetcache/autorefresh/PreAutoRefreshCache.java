// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheResult;
import com.alicp.jetcache.CacheResultCode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.InvocationTargetException;

public class PreAutoRefreshCache {

    private static final Logger logger = LoggerFactory.getLogger(PreAutoRefreshCache.class);

    public void refresh(AutoRefreshTaskDefinition definition, AutoRefreshTaskEntry entry) {
        Cache cache = definition.getCache();
        try {
            CacheResult removeResult = cache.REMOVE(entry.getCacheKey());
            // Native JetCache Redis returns NOT_EXISTS when the key has already expired.
            if (!removeResult.isSuccess() && removeResult.getResultCode() != CacheResultCode.NOT_EXISTS) {
                logger.warn("cached auto refresh remove failed, taskId={}, cacheKey={}, result={}",
                        definition.getTaskId(), entry.getCacheKey(), removeResult.getResultCode());
                return;
            }
        } catch (Exception e) {
            logger.warn("cached auto refresh remove failed, taskId={}, cacheKey={}",
                    definition.getTaskId(), entry.getCacheKey(), e);
            return;
        }
        try {
            ReflectionUtils.makeAccessible(definition.getInvocationMethod());
            definition.getInvocationMethod().invoke(definition.getProxyBean(), entry.getArgs());
        } catch (InvocationTargetException e) {
            Throwable target = e.getTargetException();
            logger.warn("cached auto refresh invoke failed, taskId={}, cacheKey={}, error={}",
                    definition.getTaskId(), entry.getCacheKey(), target.toString(), target);
        } catch (Exception e) {
            logger.warn("cached auto refresh invoke failed, taskId={}, cacheKey={}",
                    definition.getTaskId(), entry.getCacheKey(), e);
        }
    }
}
