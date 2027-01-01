# jetcache-cached-auto-refresh
<!-- Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE. -->

本模块提供 `@CachedAutoRefresh` 注解，用于给已标注 `@Cached` 的方法配置固定入参列表，并在后台周期性删除缓存后调用 Spring 代理方法触发重新加载。

## 功能

- 通过 Spring SpEL 解析固定入参列表，返回值类型为 `List<List<Object>>`。
- 每套入参会生成一个刷新 entry，可按周期、随机延迟或均匀分散策略调度。
- `PreAutoRefreshCache` 在 `cache.REMOVE(key)` 成功或确认键已不存在后，调用原 `@Cached` 代理方法。
- 多实例部署时通过 Spring Data Redis 的 `RedisConnectionFactory` 创建内部租约锁，选举单 leader，只有 leader 调度刷新。
- 关闭自动刷新时不申请租约，也不执行参数表达式。重新启用后，取得租约的实例重新扫描并解析入参。
- 首次申请租约时 Redis 暂不可用，管理器记录异常并在后台继续重试。
- 取得租约后，如果扫描没有生成任务或扫描抛出异常，当前实例会按自己的令牌尝试释放租约，并在后台重新竞选。共用 Redis 的不同应用应分别配置 `leader-key`。
- 重新注册、关闭刷新、失去租约或手动执行 `refreshNow()` 时，旧轮次尚未开始的刷新会失效。已经进入业务方法的调用允许执行完毕。
- 在管理器启用且领导权稳定期间，同一管理器上的外部 `refreshNow()` 请求按轮次串行执行，各自等待本轮完成。刷新线程在手动刷新过程中再次调用时直接返回，避免回调等待自身。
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
- 显式设置的 `interval`、`minInterval`、`initialDelay` 和 `randomDelay` 都使用注解中的 `timeUnit`。全局 `min-interval-in-millis` 始终以毫秒为单位，默认 30000。设置单个任务的最小间隔时，两者取较大值。
- 未指定 `interval` 时，使用 `@Cached` 的过期时间乘以 `intervalRatio`。省略比率时采用全局 `default-interval-ratio`，默认 0.8。示例中的刷新周期为 240 秒。
- Redis 返回 `NOT_EXISTS` 表示键已经不存在，仍会执行回源。删除异常或返回失败时跳过本轮。
- 业务方法调用失败时本轮跳过。
- `randomDelay` 和 `spread` 互斥；`randomDelay` 最大不超过刷新周期。
- 如果目标 cache 使用 `redis.consistency`，刷新时会自然复用一致性缓存的 remove 和 miss load 流程。

详细需求见 `docs/Cached固定入参自动刷新需求.md`。
