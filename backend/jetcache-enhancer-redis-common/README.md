# jetcache-enhancer-redis-common

本模块提供 JetCache 增强功能共用的 Redis 基础能力，不直接提供新的 JetCache cache 类型。

## 功能

- `JetCacheEnhancerRedisService`：统一 Redis 操作抽象，屏蔽底层客户端差异。
- `RedisLeaseService`：基于 Redis Lua 的 owner token 租约能力，用于自动刷新 leader 锁等场景。
- Lettuce service 适配：供一致性缓存复用 JetCache Lettuce 已创建的 commands 执行 Lua。
- Spring Data Redis service 适配：供固定入参自动刷新使用业务已有的 `RedisConnectionFactory` 执行 leader 租约 Lua。

## 自动装配边界

本模块是底层依赖包，不通过 `spring.factories` 或 `AutoConfiguration.imports` 主动注册自动配置，也不再负责创建 Jedis、Redisson、Lettuce 或 Spring Data Redis 客户端。

一致性缓存按 JetCache Lettuce remote cache 的 area 配置创建/复用 Lettuce 连接；固定入参自动刷新强制依赖业务已有的 Spring Data Redis `RedisConnectionFactory`。common 只提供统一 Lua 调用和租约工具。

连接信息统一来自业务已经使用的 JetCache 配置路径或 Spring Boot Redis 配置路径。

## 配置示例

```yaml
jetcache:
  remote:
    default:
      type: redis.consistency
      uri: redis://:password@127.0.0.1:6379/0
```

## 使用方式

通常不需要业务直接依赖本模块 API；一致性缓存和自动刷新模块会自动依赖它。只有在需要接入新的 Redis 客户端或复用租约能力时，才需要直接实现或注入相关接口。
