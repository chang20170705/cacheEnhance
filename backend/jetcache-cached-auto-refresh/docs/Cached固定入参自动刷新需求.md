# Cached 固定入参自动刷新需求

## 1. 背景与目标

新增一个独立于一致性缓存增强的自动刷新能力，用于在标注了 JetCache `@Cached` 的方法上声明一组固定入参集合，并在后台周期性刷新这些入参对应的缓存。

该能力不是新的 cache 类型，也不是 `redis.consistency` 的组成部分。它只负责调度、删除旧缓存、调用 Spring 代理方法触发 `@Cached` 重新加载，不改变 `@Cached`、`@CacheUpdate`、`@CacheInvalidate` 或一致性缓存的原有执行语义。

当目标 cache 是普通 JetCache cache 时，刷新流程走普通 `remove -> @Cached miss -> load -> put`。

当目标 cache 是 `redis.consistency` 时，刷新流程走 `REMOVE` 推进 version，再由 `@Cached miss` 的 READ_LOAD/CAS put 完成写入，从而复用已有一致性协议。

## 2. 注解定义

建议注解名为 `@CachedAutoRefresh`，只能标注在同时标注了 `@Cached` 的方法上。

核心属性：

- `args`：Spring SpEL 表达式，返回 `List<List<Object>>`。外层列表表示多套入参，内层列表表示当前 `@Cached` 方法的一套完整入参。
- `initialDelay`：首次启动刷新前的延迟。
- `interval`：刷新间隔，显式配置时优先使用。
- `intervalRatio`：`interval` 未配置时，使用 `@Cached` 过期时间乘以该系数，默认建议 `0.8`。
- `minInterval`：允许启动的最小刷新间隔。计算得到的 interval 小于该值时，不创建任务并记录失败日志。
- `randomDelay`：每个 key 每轮刷新前的随机延迟；实际随机上限为 `min(randomDelay, interval)`。
- `spread`：是否将 key 均匀分散到整个刷新间隔周期中。

`randomDelay` 和 `spread` 互斥，同时配置时任务创建失败。

## 3. 入参集合契约

`args` 表达式必须返回 `List<List<Object>>`。

示例：

```java
@Cached(name = "user:", key = "#userId", expire = 300, timeUnit = TimeUnit.SECONDS)
@CachedAutoRefresh(args = "@userRefreshArgs.activeUserIds()")
public User getUser(Long userId) {
    return userService.loadUser(userId);
}
```

其中：

```java
public List<List<Object>> activeUserIds() {
    return Arrays.asList(
            Collections.singletonList(1L),
            Collections.singletonList(2L)
    );
}
```

每个 inner list 的元素数量必须与目标方法参数数量一致。参数数量不匹配的入参会被剔除并记录失败原因。

## 4. 任务创建规则

应用启动或全局开关从关闭切换为开启时，重新解析所有 `@CachedAutoRefresh` 任务。

解析流程：

1. 扫描 Spring 容器中带 `@CachedAutoRefresh` 的方法。
2. 校验该方法必须同时存在 `@Cached`。
3. 执行 `args` SpEL，获取 `List<List<Object>>`。
4. 逐套入参校验参数数量。
5. 逐套入参计算 `@Cached condition`。
6. `condition=false` 的入参只剔除当前这一套，不影响其他入参。
7. 全部入参被剔除时，不创建该刷新任务并记录失败日志。
8. 至少存在一套有效入参时，创建刷新任务并记录成功日志。

`postCondition`/`unless` 类后置条件不参与任务创建校验。刷新时由 `@Cached` 原生逻辑处理。

## 5. 刷新执行流程

每套入参对应一个独立刷新单元。

流程：

1. 当前实例必须是自动刷新 leader，否则不创建、不执行刷新任务。
2. 根据入参和 `@Cached` key 表达式计算目标 cache key。
3. 当前 JVM 内同一 `task + cacheKey` 正在刷新时，跳过当前轮刷新。
4. 调用目标 cache 的 `REMOVE(key)`。
5. `REMOVE` 失败则跳过本轮，不调用 `@Cached` 方法。
6. `REMOVE` 成功后，通过 Spring 代理 bean 调用原 `@Cached` 方法。
7. 方法调用成功后，由 `@Cached` 自己完成 miss 回源和写缓存。
8. 方法调用失败时，本次刷新跳过并记录日志。

该流程要求必须调用 Spring 代理 bean，不能直接反射调用 target 对象，否则不会触发 `@Cached`。

## 6. 集群 leader 与分布式锁

v1 采用集群单 leader 刷新模型：同一应用集群内，只有持有全局 leader lease 的实例会扫描并调度自动刷新任务，其他实例不创建刷新任务。

leader key 建议：

```text
jetcache:auto-refresh:leader
```

leader 行为：

- 启动或重新加载任务时，实例尝试获取 leader lease。
- 获取成功后，本实例注册所有 `@CachedAutoRefresh` 解析出的刷新任务。
- 获取失败时，本实例不注册刷新任务，并按 `leaderAcquireInterval` 周期重试。
- leader 按 `leaderRenewInterval` 周期续租。
- 续租失败时，立即取消本机所有刷新调度，等待后续重新竞选。
- 刷新任务执行前检查当前实例仍是 leader，避免旧任务在 leader 丢失后继续执行。
- 实例关闭或全局开关关闭时，尝试释放 leader；释放失败也依赖 TTL 兜底。
- leader 续租使用独立单线程调度器，不能被业务刷新任务阻塞。

leader 的抢占、续租、释放必须通过 Redis Lua 校验 owner token，不能简单 `EXPIRE` 或 `DEL`，避免旧实例误续租或误删除新 leader 的锁。

默认建议：

- `leaderTtlInMillis = 120000`
- `leaderRenewIntervalInMillis = 30000`
- `leaderAcquireIntervalInMillis = 10000`
- `leaderAcquireJitterInMillis = 5000`

该模型可以保证正常运行期间最多一个实例执行刷新任务。实例异常宕机时，会存在不超过 leader TTL 的接管空窗；TTL 过期后，其他实例可以竞选成为新 leader 并恢复刷新。

## 7. 调度与线程池

自动刷新模块使用独立线程池，不复用 JetCache 内部线程池，避免影响 JetCache 原生刷新、重 IO 和缓存操作。

建议全局配置：

```yaml
jetcache.auto-refresh.enabled: true
jetcache.auto-refresh.pool.core-size: 2
jetcache.auto-refresh.pool.max-size: 8
jetcache.auto-refresh.pool.queue-capacity: 1000
jetcache.auto-refresh.pool.thread-name-prefix: jetcache-auto-refresh-
jetcache.auto-refresh.default-interval-ratio: 0.8
jetcache.auto-refresh.min-interval: 30s
jetcache.auto-refresh.leader-key: jetcache:auto-refresh:leader
jetcache.auto-refresh.leader-ttl-in-millis: 120000
jetcache.auto-refresh.leader-renew-interval-in-millis: 30000
jetcache.auto-refresh.leader-acquire-interval-in-millis: 10000
jetcache.auto-refresh.leader-acquire-jitter-in-millis: 5000
```

`spread=true` 时，将有效入参均匀分布到整个 `interval` 周期中。

`randomDelay>0` 时，每个 key 每轮执行前增加随机延迟，随机范围为 `[0, min(randomDelay, interval)]`。当 `randomDelay >= interval` 时，等价于把 key 随机分散到整个刷新周期内。

`spread` 和 `randomDelay` 互斥。

同 JVM 内同一 `task + key` 正在刷新时，下一轮刷新直接跳过，避免本地重入和队列堆积。

## 8. 动态开关

v1 只定义全局动态开关。

- 关闭时：不再提交新的刷新任务，已排队未开始任务尽量取消，正在执行的任务允许完成。
- 开启时：重新扫描注解、重新执行 `args` SpEL、重建刷新任务。

手动 `refreshNow()` 的语义：

- 只有当前 leader 可以执行。
- 执行前先取消当前 leader JVM 上已注册的周期任务和已排队的延迟刷新任务。
- 重新提交一批即时刷新任务到自动刷新线程池，并等待本轮任务完成后返回。
- 本轮完成后重新注册后续周期任务，下一轮从当前刷新完成后的 `interval` 后开始，避免立刻重复刷新。

## 9. 日志要求

任务创建成功时记录：

- bean 名称
- 方法签名
- cache area/name
- 有效入参数量
- 被剔除入参数量
- interval
- initialDelay
- spread/randomDelay

任务创建失败时记录：

- bean 名称
- 方法签名
- 失败原因

单 key 刷新失败时记录：

- taskId
- 入参
- cache key
- 失败阶段：remove/invoke
- 异常摘要

## 10. 非目标

- v1 不提供监控界面。
- v1 不提供单任务动态开关。
- v1 不提供单 key 熔断。
- v1 不改变 JetCache 原生注解语义。
- v1 不将该功能绑定到 `redis.consistency`，但会通过 `REMOVE + @Cached` 自然复用一致性缓存已有协议。
