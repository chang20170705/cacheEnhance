// Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE.
package com.qingteng.cacheenhance.jetcache.autorefresh;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.anno.CacheConsts;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.anno.method.CacheConfigUtil;
import com.alicp.jetcache.anno.method.CacheInvokeConfig;
import com.alicp.jetcache.anno.method.CacheInvokeContext;
import com.alicp.jetcache.anno.method.ClassUtil;
import com.alicp.jetcache.anno.method.ExpressionEvaluator;
import com.alicp.jetcache.anno.support.CacheContext;
import com.alicp.jetcache.anno.support.CachedAnnoConfig;
import com.alicp.jetcache.anno.support.ConfigMap;
import com.alicp.jetcache.anno.support.SpringConfigProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanExpressionContext;
import org.springframework.beans.factory.config.BeanExpressionResolver;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.expression.BeanFactoryResolver;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.expression.Expression;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.StandardEvaluationContext;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class CachedAutoRefreshScanner implements SmartInitializingSingleton, ApplicationContextAware {

    private static final Logger logger = LoggerFactory.getLogger(CachedAutoRefreshScanner.class);
    private static final String NULL_KEY = "_$JETCACHE_NULL_KEY$_";

    private final CachedAutoRefreshManager manager;
    private final CachedAutoRefreshProperties properties;
    private final SpringConfigProvider springConfigProvider;
    private final CacheManager cacheManager;
    private final SpelExpressionParser expressionParser = new SpelExpressionParser();

    private ApplicationContext applicationContext;

    public CachedAutoRefreshScanner(CachedAutoRefreshManager manager,
                                    CachedAutoRefreshProperties properties,
                                    SpringConfigProvider springConfigProvider,
                                    CacheManager cacheManager) {
        this.manager = manager;
        this.properties = properties;
        this.springConfigProvider = springConfigProvider;
        this.cacheManager = cacheManager;
    }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.applicationContext = applicationContext;
    }

    @Override
    public void afterSingletonsInstantiated() {
        reload();
    }

    public void reload() {
        manager.registerTaskSource(this::scan);
    }

    private List<AutoRefreshTaskDefinition> scan() {
        List<AutoRefreshTaskDefinition> definitions = new ArrayList<>();
        for (String beanName : applicationContext.getBeanDefinitionNames()) {
            Class<?> beanType = applicationContext.getType(beanName);
            if (beanType == null) {
                continue;
            }
            Set<Method> methods = findAutoRefreshMethods(ClassUtils.getUserClass(beanType));
            if (methods.isEmpty()) {
                continue;
            }
            Object bean;
            try {
                bean = applicationContext.getBean(beanName);
            } catch (Exception e) {
                logger.warn("cached auto refresh task scan skipped, bean={}, reason=bean create failed: {}",
                        beanName, e.toString());
                continue;
            }
            Class<?> targetClass = AopUtils.getTargetClass(bean);
            for (Method method : methods) {
                addDefinitionIfNecessary(definitions, beanName, bean, targetClass, method);
            }
        }
        return definitions;
    }

    public void setEnabled(boolean enabled) {
        manager.setEnabled(enabled);
    }

    private void addDefinitionIfNecessary(List<AutoRefreshTaskDefinition> definitions,
                                          String beanName,
                                          Object proxyBean,
                                          Class<?> targetClass,
                                          Method scannedMethod) {
        Method targetMethod = AopUtils.getMostSpecificMethod(scannedMethod, targetClass);
        CachedAutoRefresh autoRefresh = findMergedAnnotation(targetMethod, scannedMethod, CachedAutoRefresh.class);
        Cached cached = findMergedAnnotation(targetMethod, scannedMethod, Cached.class);
        if (cached == null) {
            logger.warn("cached auto refresh task create failed, bean={}, method={}, reason=@Cached missing",
                    beanName, targetMethod);
            return;
        }
        if (autoRefresh.spread() && autoRefresh.randomDelay() > 0) {
            logger.warn("cached auto refresh task create failed, bean={}, method={}, reason=spread and randomDelay are mutually exclusive",
                    beanName, targetMethod);
            return;
        }
        Method configMethod = AnnotatedElementUtils.findMergedAnnotation(targetMethod, Cached.class) == null
                ? scannedMethod : targetMethod;
        CacheInvokeConfig invokeConfig = new CacheInvokeConfig();
        if (!CacheConfigUtil.parse(invokeConfig, configMethod) || invokeConfig.getCachedAnnoConfig() == null) {
            logger.warn("cached auto refresh task create failed, bean={}, method={}, reason=JetCache cached config parse failed",
                    beanName, configMethod);
            return;
        }
        CachedAnnoConfig cachedConfig = invokeConfig.getCachedAnnoConfig();
        long intervalMillis = resolveInterval(autoRefresh, cached);
        if (intervalMillis <= 0) {
            logger.warn("cached auto refresh task create failed, bean={}, method={}, reason=interval is required for non-expiring cache",
                    beanName, targetMethod);
            return;
        }
        long minIntervalMillis = properties.getMinIntervalInMillis();
        if (autoRefresh.minInterval() > 0) {
            minIntervalMillis = Math.max(minIntervalMillis, autoRefresh.timeUnit().toMillis(autoRefresh.minInterval()));
        }
        if (intervalMillis < minIntervalMillis) {
            logger.warn("cached auto refresh task create failed, bean={}, method={}, reason=interval {}ms less than minInterval {}ms",
                    beanName, targetMethod, intervalMillis, minIntervalMillis);
            return;
        }

        List<List<Object>> argLists;
        try {
            argLists = resolveArgLists(autoRefresh.args(), beanName, configMethod);
        } catch (Exception e) {
            logger.warn("cached auto refresh task create failed, bean={}, method={}, reason=args expression failed: {}",
                    beanName, configMethod, e.toString(), e);
            return;
        }
        ConfigMap configMap = new ConfigMap();
        configMap.putByMethodInfo(ClassUtil.getMethodSig(configMethod), invokeConfig);
        CacheContext cacheContext = springConfigProvider.newContext(cacheManager);
        CacheInvokeContext sampleContext = cacheContext.createCacheInvokeContext(configMap);
        sampleContext.setMethod(configMethod);
        sampleContext.setTargetObject(proxyBean);
        sampleContext.setArgs(new Object[configMethod.getParameterCount()]);
        sampleContext.setCacheInvokeConfig(invokeConfig);
        Cache cache = sampleContext.getCacheFunction().apply(sampleContext, cachedConfig);
        if (cache == null) {
            logger.warn("cached auto refresh task create failed, bean={}, method={}, reason=cache create failed",
                    beanName, configMethod);
            return;
        }

        List<AutoRefreshTaskEntry> entries = new ArrayList<>();
        int rejected = 0;
        for (List<Object> argList : argLists) {
            if (argList == null || argList.size() != configMethod.getParameterCount()) {
                rejected++;
                logger.warn("cached auto refresh args rejected, bean={}, method={}, reason=argument count mismatch, args={}",
                        beanName, configMethod, argList);
                continue;
            }
            Object[] args = argList.toArray(new Object[0]);
            CacheInvokeContext context = cacheContext.createCacheInvokeContext(configMap);
            context.setMethod(configMethod);
            context.setTargetObject(proxyBean);
            context.setArgs(args);
            context.setCacheInvokeConfig(invokeConfig);
            if (!evalCondition(context, cachedConfig)) {
                rejected++;
                logger.warn("cached auto refresh args rejected, bean={}, method={}, reason=condition false, args={}",
                        beanName, configMethod, argList);
                continue;
            }
            Object cacheKey = evalKey(context, cachedConfig);
            if (cacheKey == null) {
                rejected++;
                logger.warn("cached auto refresh args rejected, bean={}, method={}, reason=key eval failed, args={}",
                        beanName, configMethod, argList);
                continue;
            }
            entries.add(new AutoRefreshTaskEntry(args, cacheKey));
        }
        if (entries.isEmpty()) {
            logger.warn("cached auto refresh task create failed, bean={}, method={}, reason=no valid args, rejected={}",
                    beanName, configMethod, rejected);
            return;
        }
        Method invocationMethod = AopUtils.selectInvocableMethod(configMethod, proxyBean.getClass());
        String taskId = beanName + "#" + ClassUtil.getMethodSig(configMethod);
        AutoRefreshTaskDefinition definition = new AutoRefreshTaskDefinition(
                taskId,
                beanName,
                proxyBean,
                invocationMethod,
                cache,
                entries,
                autoRefresh.timeUnit().toMillis(autoRefresh.initialDelay()),
                intervalMillis,
                autoRefresh.timeUnit().toMillis(autoRefresh.randomDelay()),
                autoRefresh.spread());
        definitions.add(definition);
        logger.info("cached auto refresh task created, bean={}, method={}, cache={}/{}, validArgs={}, rejectedArgs={}, interval={}ms, initialDelay={}ms, spread={}, randomDelay={}ms",
                beanName, configMethod, cachedConfig.getArea(), cachedConfig.getName(), entries.size(), rejected,
                intervalMillis, definition.getInitialDelayMillis(), definition.isSpread(), definition.getRandomDelayMillis());
    }

    private Set<Method> findAutoRefreshMethods(Class<?> beanType) {
        Set<Method> methods = new LinkedHashSet<>();
        collectAutoRefreshMethods(beanType, methods, new LinkedHashSet<>());
        return methods;
    }

    private void collectAutoRefreshMethods(Class<?> type, Set<Method> methods, Set<Class<?>> visited) {
        if (type == null || type == Object.class || !visited.add(type)) {
            return;
        }
        ReflectionUtils.doWithMethods(type, methods::add,
                method -> AnnotatedElementUtils.hasAnnotation(method, CachedAutoRefresh.class));
        for (Class<?> interfaceType : type.getInterfaces()) {
            collectAutoRefreshMethods(interfaceType, methods, visited);
        }
        collectAutoRefreshMethods(type.getSuperclass(), methods, visited);
    }

    private <A extends java.lang.annotation.Annotation> A findMergedAnnotation(Method primary,
                                                                              Method fallback,
                                                                              Class<A> annotationType) {
        A annotation = AnnotatedElementUtils.findMergedAnnotation(primary, annotationType);
        return annotation != null ? annotation : AnnotatedElementUtils.findMergedAnnotation(fallback, annotationType);
    }

    @SuppressWarnings("unchecked")
    private List<List<Object>> resolveArgLists(String script, String beanName, Method method) {
        Object value = evaluateSpringExpression(script, beanName, method);
        if (!(value instanceof List)) {
            throw new IllegalArgumentException("args expression must return List<List<Object>>");
        }
        List<?> outer = (List<?>) value;
        List<List<Object>> result = new ArrayList<>(outer.size());
        for (Object item : outer) {
            if (!(item instanceof List)) {
                throw new IllegalArgumentException("args expression must return List<List<Object>>");
            }
            result.add((List<Object>) item);
        }
        return result;
    }

    private Object evaluateSpringExpression(String script, String beanName, Method method) {
        ConfigurableBeanFactory beanFactory = configurableBeanFactory();
        if (beanFactory != null) {
            BeanExpressionResolver resolver = beanFactory.getBeanExpressionResolver();
            if (resolver != null) {
                Object evaluated = resolver.evaluate(script, new BeanExpressionContext(beanFactory, null));
                if (evaluated != null && evaluated != script) {
                    return evaluated;
                }
            }
        }
        Expression expression = expressionParser.parseExpression(script);
        StandardEvaluationContext context = new StandardEvaluationContext();
        if (beanFactory != null) {
            context.setBeanResolver(new BeanFactoryResolver(beanFactory));
        }
        context.setVariable("beanName", beanName);
        context.setVariable("method", method);
        return expression.getValue(context);
    }

    private ConfigurableBeanFactory configurableBeanFactory() {
        if (applicationContext instanceof ConfigurableApplicationContext) {
            return ((ConfigurableApplicationContext) applicationContext).getBeanFactory();
        }
        return null;
    }

    private long resolveInterval(CachedAutoRefresh autoRefresh, Cached cached) {
        if (autoRefresh.interval() > 0) {
            return autoRefresh.timeUnit().toMillis(autoRefresh.interval());
        }
        if (cached.expire() <= 0) {
            return -1L;
        }
        double ratio = autoRefresh.intervalRatio() > 0 ? autoRefresh.intervalRatio() : properties.getDefaultIntervalRatio();
        return (long) (cached.timeUnit().toMillis(cached.expire()) * ratio);
    }

    private boolean evalCondition(CacheInvokeContext context, CachedAnnoConfig cachedConfig) {
        String condition = cachedConfig.getCondition();
        if (CacheConsts.isUndefined(condition)) {
            return true;
        }
        try {
            return Boolean.TRUE.equals(new ExpressionEvaluator(condition, cachedConfig.getDefineMethod()).apply(context));
        } catch (Exception e) {
            logger.warn("cached auto refresh condition eval failed, method={}, args={}",
                    context.getMethod(), Arrays.toString(context.getArgs()), e);
            return false;
        }
    }

    private Object evalKey(CacheInvokeContext context, CachedAnnoConfig cachedConfig) {
        String keyScript = cachedConfig.getKey();
        if (CacheConsts.isUndefined(keyScript)) {
            Object[] args = context.getArgs();
            return args == null || args.length == 0 ? NULL_KEY : args;
        }
        try {
            return new ExpressionEvaluator(keyScript, cachedConfig.getDefineMethod()).apply(context);
        } catch (Exception e) {
            logger.warn("cached auto refresh key eval failed, method={}, args={}",
                    context.getMethod(), Arrays.toString(context.getArgs()), e);
            return null;
        }
    }
}
