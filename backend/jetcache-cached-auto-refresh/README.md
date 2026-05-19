# jetcache-cached-auto-refresh

本模块提供 `@CachedAutoRefresh` 注解，用于给已标注 `@Cached` 的方法配置固定入参列表，并在后台周期性删除缓存后调用 Spring 代理方法触发重新加载。

## 功能

- 通过 Spring SpEL 解析固定入参列表，返回值类型为 `List<List<Object>>`。
- 每套入参会生成一个刷新 entry，可按周期、随机延迟或均匀分散策略调度。
- 刷新流程由 `PreAutoRefreshCache` 执行：`cache.REMOVE(key)` 成功后调用原 `@Cached` 代理方法。
- 多实例部署时通过 Spring Data Redis 的 `RedisConnectionFactory` 创建内部租约锁，选举单 leader，只有 leader 调度刷新。
- 全局开关可控制自动刷新是否启用。
- 如果没有 Spring Data Redis 的 `RedisConnectionFactory`，模块会记录 error 日志，自动刷新管理器不会创建，刷新功能不生效。

## 配置示例

```yaml
jetcache:
  auto-refresh:
    enabled: true
    pool-size: 2
    default-interval-ratio: 0.8
    min-interval-in-millis: 30000
    leader-key: demo:jetcache:auto-refresh:leader
    leader-ttl-in-millis: 120000
    leader-renew-interval-in-millis: 30000
    leader-acquire-interval-in-millis: 10000
    leader-acquire-jitter-in-millis: 5000

spring:
  redis:
    host: 127.0.0.1
    port: 6379
    password: password
    database: 0
```

Redis Cluster 示例：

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

本模块不自行解析 Redis 地址，而是使用业务项目中 Spring Data Redis 已创建的 `RedisConnectionFactory`。因此 standalone、sentinel、cluster 都可以支持，前提是业务项目按 Spring Data Redis 规范完成配置。Spring Boot 3.x 项目请使用对应的 `spring.data.redis.*` 配置前缀。

## 使用示例

```java
@Service
public class UserQueryService {

    @Cached(name = "user:", key = "#id", expire = 300, timeUnit = TimeUnit.SECONDS)
    @CachedAutoRefresh(
            args = "@userRefreshArgs.hotUserArgs()",
            intervalRatio = 0.8,
            randomDelay = 30,
            timeUnit = TimeUnit.SECONDS
    )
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

## 规则

- `@CachedAutoRefresh` 只能标注在同时标注了 `@Cached` 的方法上。
- 入参不满足 `@Cached condition` 时，只剔除该套入参并记录日志，不影响其他入参创建任务。
- `remove` 失败时本轮跳过，不调用业务方法。
- 业务方法调用失败时本轮跳过。
- `randomDelay` 和 `spread` 互斥；`randomDelay` 最大不超过刷新周期。
- 如果目标 cache 使用 `redis.consistency`，刷新时会自然复用一致性缓存的 remove 和 miss load 流程。

详细需求见 `docs/Cached固定入参自动刷新需求.md`。
