# JetCache Enhancer Project

JetCache Enhancer Project 是一组面向 JetCache 2.7.7 的增强模块，主要解决 Redis remote cache 在并发读写下的写后一致性问题，并提供固定入参的缓存自动刷新能力。

当前项目包含两个面向业务使用的能力：

- **Redis 写后一致性增强**：新增 JetCache remote cache 类型 `redis.consistency`，通过 Redis Lua、versionKey、writeMarkerKey 和 CAS 写入，降低并发读写留下脏缓存的风险。
- **固定入参 `@Cached` 自动刷新**：新增 `@CachedAutoRefresh` 注解，在后台周期性删除指定 key 的缓存，并调用 Spring 代理方法触发 `@Cached` 重新加载。

## 仓库结构

```text
backend/
  JetCacheEnhancerProject/                 Maven 聚合项目和统一依赖管理
  jetcache-enhancer-core/                  通用 JetCache cache converter SPI 和 manager 扩展
  jetcache-enhancer-redis-common/          通用 Redis 脚本和租约抽象
  jetcache-redis-consistency-enhancer/     redis.consistency remote cache 实现
  jetcache-cached-auto-refresh/            固定入参 @Cached 自动刷新模块
frontend/                                  预留给后续 UI/管理能力
```

## 模块说明

### `jetcache-redis-consistency-enhancer`

该模块新增 JetCache remote cache 类型 `redis.consistency`。

核心行为：

- `@Cached miss` 回源前读取 Redis version/write marker 快照，回源后仅在快照仍安全时写入缓存。
- `@CacheUpdate` 在业务方法执行前打开写作用域，业务方法和事务成功后执行 CAS put。
- 检测到并发写时采用保守策略：删除缓存，而不是冒险写入一个无法证明正确的值。
- `@CacheInvalidate` 在业务方法和事务成功后删除缓存并推进 version。
- 直接 `put` 也会进入 version/write-marker 协议。
- `putIfAbsent` 保留 JetCache 语义，不纳入一致性协议，只打印 warning，由调用方保证正确性。
- JetCache 原生 `RefreshCache` 会被包装，使后台 refresh 写入也走一致性协议。

参考文档：

- [一致性模块 README](backend/jetcache-redis-consistency-enhancer/README.md)
- [一致性流程与并发时序证明](backend/jetcache-redis-consistency-enhancer/docs/缓存一致性流程与并发时序证明.md)
- [原始一致性需求文档](backend/jetcache-redis-consistency-enhancer/docs/2026-05-08远程写后缓存一致性增强需求文档.md)

### `jetcache-cached-auto-refresh`

该模块为已标注 JetCache `@Cached` 的方法提供 `@CachedAutoRefresh` 能力。

核心行为：

- 通过 Spring SpEL 解析固定入参列表，表达式返回值为 `List<List<Object>>`，每个内部列表代表目标方法的一套入参。
- 每套有效入参会生成一个刷新 entry。
- 刷新执行时先 `remove` 目标缓存；只有 remove 成功后才调用 Spring 代理方法，让正常 `@Cached` 流程重新加载缓存。
- 多实例部署时，通过 Spring Data Redis 的 Redis 租约选举单个 leader，由 leader 负责调度刷新。
- 该模块与一致性缓存解耦；但当目标 cache 是 `redis.consistency` 时，会自然复用增强后的 remove 和 read-load 流程。

参考文档：

- [自动刷新模块 README](backend/jetcache-cached-auto-refresh/README.md)
- [自动刷新需求文档](backend/jetcache-cached-auto-refresh/docs/Cached固定入参自动刷新需求.md)

### `jetcache-enhancer-core`

增强模块共用基础设施。

- `JetCacheEnhancerCacheManager`：复用 JetCache cache 创建逻辑，同时开放 converter 阶段。
- `JetCacheEnhancerCacheConverter`：各增强模块通过 Spring Bean 注册自己的 cache 包装器，避免模块之间硬编码。
- `ReadLoadContext`：为 `computeIfAbsent` / `LoadingCache` 的读加载入口提供 ThreadLocal 标记，避免通过调用栈判断 JetCache 内部路径。

### `jetcache-enhancer-redis-common`

Redis 通用基础能力。

- Redis 脚本执行抽象。
- 基于 owner token 的 Redis 租约工具。
- Lettuce 和 Spring Data Redis 适配，由上层增强模块复用。

## 快速开始

### Maven 依赖

按需引入模块。写后一致性增强：

```xml
<dependency>
    <groupId>com.qingteng.cacheenhance</groupId>
    <artifactId>jetcache-redis-consistency-enhancer</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

固定入参自动刷新：

```xml
<dependency>
    <groupId>com.qingteng.cacheenhance</groupId>
    <artifactId>jetcache-cached-auto-refresh</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

如果当前还未发布制品，可以先在本地安装：

```bash
cd backend/JetCacheEnhancerProject
mvn install
```

### 启用 `redis.consistency`

```yaml
jetcache:
  remote:
    default:
      type: redis.consistency
      uri: redis://:password@127.0.0.1:6379/0
      keyPrefix: demo:
      valueEncoder: JAVA
      valueDecoder: JAVA
      keyConvertor: FASTJSON2
      expireAfterWriteInMillis: 60000
      versionTtlExtraInMillis: 1800000
      writeMarkerTimeoutInMillis: 60000
      writeMarkerKeyTtlInMillis: 90000
```

示例：

```java
@Service
public class UserService {

    @Cached(name = "user:", key = "#id", expire = 60, timeUnit = TimeUnit.SECONDS)
    public User getUser(Long id) {
        return userRepository.findById(id);
    }

    @CacheUpdate(name = "user:", key = "#user.id", value = "#result")
    @Transactional
    public User updateUser(User user) {
        userRepository.update(user);
        return userRepository.findById(user.getId());
    }

    @CacheInvalidate(name = "user:", key = "#id")
    @Transactional
    public void deleteUser(Long id) {
        userRepository.deleteById(id);
    }
}
```

### 启用固定入参自动刷新

```yaml
jetcache:
  auto-refresh:
    enabled: true
    pool-size: 2
    default-interval-ratio: 0.8
    min-interval-in-millis: 30000
    leader-key: demo:jetcache:auto-refresh:leader

spring:
  redis:
    host: 127.0.0.1
    port: 6379
    password: password
    database: 0
```

Redis Cluster 场景下，按 Spring Boot/Spring Data Redis 的标准结构配置：

```yaml
spring:
  redis:
    password: password
    cluster:
      nodes:
        - 127.0.0.1:6379
        - 127.0.0.1:6380
        - 127.0.0.1:6381
      max-redirects: 3
```

`jetcache-cached-auto-refresh` 本身不解析 Redis 地址，而是直接使用 Spring Data Redis 已创建好的 `RedisConnectionFactory`。因此 standalone、sentinel、cluster 是否可用，取决于业务项目是否按 Spring Data Redis 规范正确配置。Spring Boot 3.x 项目请使用对应的 `spring.data.redis.*` 配置前缀。

示例：

```java
@Service
public class UserQueryService {

    @Cached(name = "user:", key = "#id", expire = 300, timeUnit = TimeUnit.SECONDS)
    @CachedAutoRefresh(args = "@userRefreshArgs.hotUserArgs()", intervalRatio = 0.8)
    public User getUser(Long id) {
        return userRepository.findById(id);
    }
}

@Component
public class UserRefreshArgs {
    public List<List<Object>> hotUserArgs() {
        return Arrays.asList(
                Collections.singletonList(1L),
                Collections.singletonList(2L)
        );
    }
}
```

## 构建和测试

执行全部模块测试：

```bash
cd backend/JetCacheEnhancerProject
mvn test
```

使用真实 Redis 执行集成测试：

```bash
cd backend/JetCacheEnhancerProject
env \
  JETCACHE_REDIS_INTEGRATION=true \
  JETCACHE_REDIS_URI=redis://:password@127.0.0.1:6379/0 \
  JETCACHE_REDIS_KEY_PREFIX=it:consistency: \
  mvn test
```

集成测试覆盖内容包括：

- Redis Lua 的 version、marker、CAS、invalidate、TTL 和冲突分支。
- `@Cached`、`@CacheUpdate`、`@CacheInvalidate`、直接 `put`、JetCache refresh 之间的注解时序组合。
- Spring Boot 自动配置和真实 JetCache 使用路径。
- 固定入参自动刷新的扫描、leader 租约、remove 后加载、condition 过滤。

## 一致性边界

一致性增强用于提升缓存协议下的正确性，但它不是分布式事务。

一致性承诺依赖以下前提：

- 业务正确配置事务和缓存 AOP 顺序。
- Redis Lua 执行成功。
- 业务不绕过增强 cache 直接写 Redis。
- 当前只覆盖 Redis remote cache，不覆盖 local/both cache 的一致性。
- `@CacheUpdate` 返回值能代表业务真实状态；如果不能保证，应使用 `@CacheInvalidate`。
- 数据库主从延迟由业务自行处理，例如读取主库或可信数据源。

重要校验：

- `@CacheUpdate` 的 key 和 condition 不能依赖 `#result`，因为 write marker 必须在业务方法执行前创建。
- `putIfAbsent` 保留 JetCache 语义，不参与 version/write-marker 协议。

## 当前状态

当前项目是面向 JetCache `2.7.7`、Java 8、Spring Boot 2.x 自动配置风格的源码实现。正式稳定发布前，API 和配置项仍可能调整。

## License

Apache License 2.0。详见 [LICENSE](LICENSE)。
