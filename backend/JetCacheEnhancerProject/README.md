# JetCacheEnhancerProject

JetCacheEnhancerProject 是 JetCache 增强能力的 Maven 聚合项目，只负责模块聚合和统一依赖版本管理，不包含业务代码。

## 模块

- `jetcache-enhancer-core`：JetCache 增强模块共用的 cache converter SPI 和 CacheManager 包装扩展。
- `jetcache-enhancer-redis-common`：Redis Lua 执行抽象、Lettuce/Spring Data Redis 适配、Redis 分布式租约工具。
- `jetcache-redis-consistency-enhancer`：JetCache Redis remote 写后一致性增强，新增 `redis.consistency` cache 类型。
- `jetcache-cached-auto-refresh`：面向 `@Cached` 固定入参列表的后台自动刷新能力。

## 构建

在父项目目录执行：

```bash
mvn test
```

真实 Redis 集成测试示例：

```bash
env \
  JETCACHE_REDIS_INTEGRATION=true \
  JETCACHE_REDIS_URI=redis://:password@127.0.0.1:6379/0 \
  JETCACHE_REDIS_KEY_PREFIX=it:consistency: \
  mvn test
```

模块也可以单独构建。若单独构建依赖其他本地模块，请先在父项目执行 `mvn install`，或使用 Maven reactor 从父项目指定 `-pl`。
