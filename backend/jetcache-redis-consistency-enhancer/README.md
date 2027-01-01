# jetcache-redis-consistency-enhancer
<!-- Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE. -->

本模块为 JetCache 2.7.7 新增 Redis remote cache 类型 `redis.consistency`，用于增强并发读写下的写后一致性。

[从一次旧读追到 Java、Redis 和事务提交的时序，含双 JVM 实验](../../docs/consistency-postmortem-zh.md)

## 功能

- 为每个缓存 value key 维护 `versionKey` 和 `writeMarkerKey`。
- `@Cached miss` 回源前读取 version/write marker，回源后仅在安全时写缓存。
- `@CacheUpdate` 在业务方法前推进 version 并写入 marker，事务成功后 CAS 写缓存；并发写时保守删除缓存。
- `@CacheInvalidate` 在事务结束后删除缓存并推进版本，异常退出也会尝试失效。
- 直接 `put` 会进入 version/write marker 协议；`putIfAbsent` 只打印 warning，由调用方保证正确性。
- 通过 `jetcache-enhancer-core` 的 converter 对一致性 remote cache 增加 `computeIfAbsent` 读加载标记包装，并接管 JetCache 原生 `RefreshCache`，使后台 refresh 也走写侧 version/writeMarker 协议。

## 依赖

本模块依赖 `jetcache-enhancer-core` 和 `jetcache-enhancer-redis-common`。`redis.consistency` 按 JetCache Lettuce remote cache 的方式读取 `jetcache.remote.<area>` 配置，并创建/复用 Lettuce 连接执行 Redis Lua。业务也可以提供自己的 `JetCacheEnhancerRedisService` Bean 接管 Lua 执行。

## 配置示例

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
      rejectPermanentCacheTtl: false
      versionKeyPrefix: __jc_ver__:
      writeMarkerKeyPrefix: __jc_writing__:
      writeMarkerTimeoutInMillis: 60000
      writeMarkerKeyTtlInMillis: 90000
```

## 使用示例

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

## 同键防击穿

在 `@Cached` 方法上加 `@CachePenetrationProtect` 即可开启。通过增强 CacheManager 或 `ConsistencyRedisCacheBuilder.buildCache()` 创建的缓存支持相同的保护。请保留最外层读代理。直接构造或解包底层 `ConsistentRedisCache` 只适合实现 SPI 和测试底层操作。

1. 先读 Redis，命中直接返回。未命中时，同一个缓存实例按物理键选出一个加载线程。
2. 加载线程重新查缓存。仍未命中才获取版本和写标记快照、调用 loader 并尝试回填。无论成功、异常或跳过回填，结束时都会通知等待者。
3. 等待线程只收到完成信号，醒来后重读 Redis。若仍未命中，则重新竞争加载资格。每个新加载线程重新取得快照。不同 JVM 各自协调本地加载，共用 Redis 中的版本和标记。

已经开始的读可能返回写入前的结果。保护的是后来的请求不会从旧任务直接取得这个结果。未缓存空值、回填被拒绝或 Redis 不可用时，等待者可能依次回源。可配置 `@CachePenetrationProtect(timeout = 2, timeUnit = TimeUnit.SECONDS)` 限制等待时长。超时后最后一次重读仍未命中会抛出 `CacheException`，原因是 `TimeoutException`。中断会保留中断标记并抛出 `CacheException`，两者都不会启动第二个并发 loader。

## 事务、并发与失败处理

### 写方法的事务约定

让读写调用经过 Spring 代理。建议配置 `@EnableMethodCache(order = 0)` 和 `@EnableTransactionManagement(order = 100)`。当写方法自己开启事务时，缓存切面先进入、最后退出，事务切面在中间完成提交或回滚。这里只讨论同线程、开启事务同步的 Spring 命令式事务。

**`@CacheInvalidate` 在异常退出时也尝试删除缓存并推进版本。** 例如，插入一行后抛出 `IOException`，按 [Spring 默认规则](https://docs.spring.io/spring-framework/docs/5.3.23/javadoc-api/org/springframework/transaction/annotation/Transactional.html) 数据库会提交。此时保留旧缓存会读错。若事务实际回滚，删除正确的缓存会增加一次或多次回源，热点键需评估数据库负载。

- 异常传到缓存切面时，事务已结束或没有事务就立即失效。仍有外层事务则等其完成，提交、回滚或结果未知都执行失效。若检测到事务挂起又恢复，还会立即失效一次，覆盖独立提交。
- 只处理 `redis.consistency`。支持重复注解和 `multi` 批量键。用稳定入参确定键和条件。条件不成立、键为空、表达式求值失败，或 `key`、`condition` 依赖 `#result` 时跳过对应失效。正常返回仍按 JetCache 原规则处理。
- 失效失败时记录错误，原异常继续传给调用方。失效不改变事务结果。若业务需要受检异常触发回滚，请配置 `@Transactional(rollbackFor = Exception.class)` 或指定异常类型，并让异常传出事务代理。[`afterCommit()`](https://docs.spring.io/spring-framework/docs/5.3.23/javadoc-api/org/springframework/transaction/support/TransactionSynchronization.html#afterCommit--) 抛错时数据库已经提交。

**异常失效的额外成本。** 删除会占用当前线程，批量键逐个处理。即使没有缓存值，也要创建或更新版本键，才能拦住在途旧读。请将参数校验放在带失效注解的方法之外，避免无效请求不断淘汰热点值或制造大量版本键。

**`@CacheUpdate` 只发布可确认的结果。** 在标准 Spring 声明式事务中，组件跟踪事务完成状态。即使方法在 `setRollbackOnly()` 后正常返回，确认回滚后也不会发布返回值。已提交却因异常、键变化或结果表达式失败而缺少最终写入时，组件按调用前记录的物理键做失效处理。请保持键和批量键的顺序稳定。对自行在方法体内开启并结束的 `TransactionTemplate`，外层切面无法判断其静默回滚，业务代码应传播失败或改用失效操作。

在 Spring `@TransactionalEventListener(phase = AFTER_COMMIT)` 监听器内可以显式删除缓存。其他仍有事务却关闭同步的场景不会被视为已提交。

### Redis 超时或脚本报错

默认 Lettuce 执行器在 `beginWrite` 报错时尝试清除本次调用的唯一写标记，然后抛出原异常。若清理请求抛出运行时异常且线程没有中断，释放标记和带版本的失效脚本各允许再试一次。组件不会重放业务方法、开始写入的脚本或 CAS。这个上限按一次底层清理调用计算，外层刷新逻辑可能另有重试。

第一次失效已成功但响应丢失时，补试可能再推进一次版本、移除期间写入的新值，或使其他在途更新发生冲突。其他有效写标记仍会保留。代价包括额外回源和事务完成回调等待。持续故障可能留下旧值或写标记，数据库提交无法撤回。请监控清理失败，恢复后对受影响的键执行带版本的失效。需要跨进程崩溃恢复时，业务方应持久化待补偿事件。详见[故障验证](../../docs/verification-zh.md)。

### 空值与同一键的频繁失效

**空值策略由业务决定。** JetCache 2.7.7 的 `@Cached` 默认不缓存 `null`。如果查询返回 `null`，后续请求可能反复回源。业务方应根据“数据不存在”的含义决定是否启用 `cacheNullValue = true`。若缓存空值，新增数据时也要更新或失效同一个键，避免继续命中旧的空结果。

**关注单个热点键在一次回源期间被更新或失效的次数。** 本组件适合读多写少、同一键失效较少的场景。即使 Redis 中没有业务值，`@CacheInvalidate` 仍会推进版本。若回源期间同一键开始更新或发生失效，旧快照的 CAS 回填会被拒绝。若取得快照时已有活跃写标记，本次读会直接跳过回填。

例如，某键一次回源耗时 50 毫秒，期间每隔 20 毫秒就被失效一次。每次读回填前版本都已变化，缓存可能一直为空。单次读取不会为同一份旧结果循环重试 CAS，但后续请求会继续回源。排查时请按键对照更新和失效频率、回源耗时、命中率与数据库查询量，异常退出触发的失效也要计入。

### 外层事务与并发处理

- 进入增强加载代理时已有事务，`computeIfAbsent` 及带 loader 的 `LoadingCache.get/getAll` 直接执行 loader。包括只读事务在内，均跳过缓存命中、回填和防击穿的同键结果共享。底层 `GET` 仍查询 Redis。
- 正常返回且事务已完成时，更新按版本和 owner 执行 CAS。正常返回后的最终 `PUT` 或 `REMOVE` 时若仍有事务，先注册完成回调。此时成功表示已安排失效。提交或状态未知时删除缓存并推进版本，回滚时仅清理本次写标记。检测到调用期间事务挂起又恢复时，还会立即失效一次，避免独立事务提交后旧值继续命中。
- 嵌套加载按缓存、键和调用层级隔离。命中与失败不能覆盖外层快照。快照或版本丢失时拒绝回填。写入冲突、写标记超时或更新编码异常时，尝试推进版本并删除缓存。
- 版本键的生存期应超过最长读写时间。淘汰并重建同号版本会使旧快照无法区分新旧状态。写标记超时应覆盖最长写事务。数据库提交后 Redis 故障或进程退出仍需可靠的补偿机制。

## 监控与验收

可选的 Micrometer 适配器通过唯一的 `MeterRegistry` 输出七个计数器。没有注册表时默认关闭。Spring 可注入自定义 `ConsistencyMetrics`，编程式构造可在构建前调用 `builder.getConfig().setMetrics(...)`。自行提供脚本执行器时，由执行器负责上报清理重试及快照清除的超时令牌数。参阅[指标口径和看板](../../monitoring/README.md)、[一致性保障规范](../../docs/consistency-contract-zh.md)和[性能对照](../../docs/benchmark-zh.md)。

## 约束

- `@CacheUpdate` 的 `key` 和 `condition` 不能依赖 `#result`，因为写标记必须在业务方法执行前完成。
- 事务 AOP 顺序由业务保证，写入缓存的业务值必须已经提交。
- `@CacheUpdate` 返回对象必须代表业务真实状态；不能保证时应使用 `@CacheInvalidate`。
- Redis Lua 失败、数据库主从延迟、绕过增强缓存直接写 Redis 不在一致性承诺内。
- 暂不支持 both/local cache 的一致性增强。

## 升级注意事项

- 业务物理键不能使用版本和写标记前缀（默认 `__jc_ver__:` 和 `__jc_writing__:`），也不能使用 `__jc_refresh_lock__:`、`__jc_refresh_ts__:`。四个元数据前缀必须互不重叠，且不能含 `{`。
- 常规物理键和 `user:{42}` 保留旧格式。整键为 `{x}`、以 `~` 开头且带有效标签、空物理键、带 `}` 且没有有效标签的键改用独立的同槽元数据。业务值键不变。涉及这些键时，先暂停旧版读写和刷新并排空在途操作，统一升级后再恢复，避免新旧节点使用不同版本键。
- 刷新锁和时间戳改用独立命名空间。混用旧版时可能重复刷新。清理旧键前逐项确认没有业务重名，不要按后缀批量删除。

详细流程和并发时序证明见 `docs/缓存一致性流程与并发时序证明.md`。
