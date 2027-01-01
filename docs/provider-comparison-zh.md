# 写入成功后，慢读还能把旧值写回去吗？

2027-01-01，我们让各组执行相同的 MySQL 读写操作，对比 5 个 Java 开源项目的 14 种接入配置和 CacheEnhance。测试用真实的方法代理、InnoDB 主库和单节点 Redis，**只评价实测的调用路径**。没有测到的原生 API、其他部署拓扑、用户自行加锁或接入补偿后的行为，不能由这份对照表推断。

## 先看两次查询

一条商品标题查询 R1 拿到了 A，暂时没完成。运营把标题改为 B，提交并失效缓存。现在发起 R2，再让 R1 完成，最后发起 R3。下表来自 `LATE_READER`，只列几条有代表性的记录。R3 对应原始数据里的 `next`。

| 接入配置 | R2 返回 | R1 和 R2 结束后的缓存 | R3 返回 |
| --- | --- | --- | --- |
| JetCache 原生 Redis | B | A | A |
| JetCache 原生 Redis 加防击穿 | A | A | A |
| Spring Data Redis 2.7.5，`sync=true` | A | A | A |
| Spring Data Redis 3.5.13，`sync=true` | B | A | A |
| CacheEnhance，开启防击穿 | B | B | B |

R1 返回 A 符合它查询时的事实。值得追查的是 **R2 已经拿到了 B，R3 怎么又拿到了 A**。如果只统计 R2，第一行和最后一行看起来完全一样。如果只在 R1 结束以后查缓存，又无法得知第二行中的 R2 也读到了 A。

CSV 还记录了 R2 是否在放行 R1 前的 500 毫秒观察窗口内返回。以第一行的普通 JetCache 为例，`r2_window=returned`，R2 在 R1 放行前就拿到了 B。开启防击穿后，原生组和增强组在 500 毫秒的观察窗口内都没有返回，随后一组收到 A，另一组收到 B。仅凭等待时间无法推断内部如何传递结果。

## 怎样理解等级

[分级规范](capabilities-zh.md)用逐步增加的并发和故障条件定义五级。0 级要求顺序命中、更新与失效正确。1 级加入慢读和等待者。2 级加入事务结果与方法返回不一致的情况。3 级再加入多个 JVM 与重叠写操作。4 级要求进程崩溃后有自动恢复机制。等级连续计算，后面的单项通过不能补上前面的反例。

一次旧值反例可以否定一个保障。一种调度通过，不能单独证明整级能力。因此本文分开列出已确认的等级和单项表现。0 级表示测试到了顺序读写的保证。它不评价命中性能、内存效率、生态、锁服务或产品的整体质量。

## 两套运行环境

| 实际加载版本 | Spring 5 环境 | Spring 6 环境 |
| --- | --- | --- |
| Spring Framework / Boot | 5.3.23 / 2.7.5 | 6.2.19 / 3.5.16 |
| Spring Data Redis / Lettuce | 2.7.5 / 6.1.10.RELEASE | 3.5.13 / 6.6.0.RELEASE |
| Redisson | 3.18.0 | 4.9.0 |
| JetCache | 2.7.7 | 2.7.9 |
| Caffeine | 2.9.3 | 3.2.4 |
| Ehcache | 3.10.8 | 3.10.9 |

我们选了三种可以接入共享 Redis 的 Java 方法缓存方案，以及两种常用的进程内缓存。这样可以观察同步加载在本地与共享缓存上的区别。Spring 5 对应项目基线。Spring 6 使用单独的构建参数，便于检查版本组合改变后的结果。两份运行清单记录了从测试进程类路径和服务获取的版本，见 [Spring 5](results/comparison/spring5/status.json) 和 [Spring 6](results/comparison/spring6/status.json)。

每套环境分别运行 READ COMMITTED 和 REPEATABLE READ，每种隔离级别各跑三轮。11 个共享配置各有 8 条时序，4 个本地配置各有 7 条。每套共 (11 × 8 + 4 × 7) × 2 × 3 = 696 条，两套合计 **1,392 条记录**。同一配置、环境和时序的六次观测在表中所列指标上一致。另有两批独立的[1 级补验](level-one-zh.md)，各 1,920 条，单独存档。

### 这两次刷新在 180 条记录里分别读到了什么

下表只统计 `LATE_READER`。同一个项目可能有多组配置，所以这些次数不能换算成产品的失败率。

| 范围 | R2 → R3 | 记录数 | 等待和读取结果 |
| --- | --- | ---: | --- |
| 第三方配置 | B → A | 90 | R2 已返回 B，R1 结束后缓存为 A |
| 第三方配置 | A → A | 42 | R2 在观察窗口内没有返回，最终拿到 A |
| 第三方配置 | 未插入 → B | 36 | 写方仍未完成。其中 24 次在等 R1 持有的锁，12 次在等待 Redis 锁 |
| CacheEnhance | B → B | 12 | R2 在观察窗口内没有返回，最终拿到 B |

只在保存后刷新一次，会漏掉第一行的 90 次旧值。第二行里连首次刷新也读错了。测试要同时保留**每次请求的返回值和直接查缓存的结果**，才能判断影响从哪个请求开始。

## 每种配置测到了哪一级

所有配置的顺序更新和顺序失效都通过了。表中的两个环境列分别给出**连续等级的证据范围**，后三列是单独运行的事务与双写场景。主库最终值确定后，取第一次新请求实际返回的值。列头括号里是正确答案。

| 被测入口及 CSV 标识 | Spring 5 | Spring 6 | 回滚 (A) | 提交后报错 (B) | 双写 (C) |
| --- | --- | --- | --- | --- | --- |
| Spring Data Redis，普通加载<br>`spring-redis` | 0 | 0 | B | A | B |
| Spring Data Redis，`sync=true`<br>`spring-redis-sync` | 0 | 0 | B | A | B |
| Spring Data Redis，事务感知，缓存切面在外<br>`spring-redis-tx` | 0 | 0 | B | A | B |
| Spring Data Redis，事务感知，缓存切面在内<br>`spring-redis-tx-inner` | 0 | 0 | A | A | B |
| Spring Data Redis，加锁写入器并开启同步加载<br>`spring-redis-locking-sync` | 0 | 1（串行化） | B | A | B |
| Spring Data Redis，加锁、同步加载、事务感知，缓存切面在内<br>`spring-redis-tx-inner-locking-sync` | 0 | 1（串行化） | A | A | B |
| Redisson Spring Cache，普通加载<br>`redisson` | 0 | 0 | B | A | B |
| Redisson Spring Cache，`sync=true`<br>`redisson-sync` | 0 | 0 | B | A | B |
| JetCache，`redis.lettuce`<br>`jetcache` | 0 | 0 | B | A | B |
| JetCache，`redis.lettuce` 加防击穿<br>`jetcache-protected` | 0 | 0 | B | A | B |
| Caffeine，普通加载<br>`caffeine` | 0 | 0 | B | A | 不适用 |
| Caffeine，`sync=true`<br>`caffeine-sync` | 1（串行化） | 1（串行化） | B | A | 不适用 |
| Ehcache，普通加载<br>`ehcache` | 0 | 0 | B | A | 不适用 |
| Ehcache，`sync=true`<br>`ehcache-sync` | 1（串行化） | 1（串行化） | B | A | 不适用 |
| CacheEnhance，`redis.consistency` 加防击穿<br>`cacheenhance` | 3（完整验收） | 3（完整验收） | A | B | C |

- **0** 表示顺序用例通过，慢读场景已观察到反例。具体来说，`SLOW_PUT` 中写方更新后的 B 被改回 A，`SLOW_EVICT` 中已空的键又被填入 A。两种实验结束后连续两次读都命中 A，回源次数为零。
- **1（串行化）** 表示原始对照中写方等待慢读的配置已经通过[专项补验](level-one-zh.md)。我们核对了被测版本的加载、更新和失效路径，并用真实线程锁归属或 Redis 锁键及等待栈确认顺序。两个独立批次各有 640 条待证同键记录，写方完成后的两次读取全部为 B。这几组仍有提交后回调异常的 2 级反例。Caffeine 对原本不存在且正在加载的键没有失效行为的接口保证，这里只给实测实现定级。
- **3（完整验收）** 来自 CacheEnhance 在 [Spring 5](results/capabilities.json) 和 [Spring 6](results/capabilities-spring6.json) 的独立完整验收。横评的 8 条时序只覆盖其中一部分。两次完整验收各有 271 次执行，18 个定向变异均被检出。保障依赖可信主库、统一键协议、版本元数据有效且写方完成缓存处理，详见[接入条件](consistency-contract-zh.md)。

### 不要把两种 A 当成同一件事

| 实验 | 方法表现 | 主库最终值 | 什么情况下才算读对 |
| --- | --- | --- | --- |
| `ROLLBACK` | 更新方法返回 B，事务被标记为仅回滚 | A | B 不能发布，后续读 A |
| `COMMIT_ERROR` | 更新主库并申请失效，`afterCommit` 回调抛出异常 | B | 旧 A 不能再命中，后续读 B |

这两行里同样的缓存 A，在第一行是正确的，在第二行却是旧值。测试预热 A，第二行让业务方法在事务内先登记会抛错的回调。调用者必须收到原来的异常对象，测试线程还必须在原事务结束后另行查主库，读到已提交的 B，才会记录数据。把缓存操作延迟到提交后，仍要考虑排在它前面的回调中止执行的情况。这里特意安排了回调顺序，不能据此推断每次业务异常都会留下旧值。

## 为什么相同的注解开关会有不同结果

**事务感知需要在事务里面调用。** 当缓存切面在外层时，方法设置 rollback-only 并正常返回 B，内层数据库事务已经回滚，外层才执行缓存写入。只给 Spring Redis 加 `transactionAware()`，到调用缓存时已经没有可供跟踪的事务。调换顺序后，缓存装饰器能在事务进行中登记操作，事务回滚后原值 A 仍可用。我们在求键时检查了实际事务状态，在提交回调中检查了缓存同步是否登记。[Spring 事务感知装饰器](https://docs.spring.io/spring-framework/docs/6.2.14/javadoc-api/org/springframework/cache/transaction/TransactionAwareCacheDecorator.html)说明了这些操作的提交时机。正确跟随事务结局，仍不保证其他查询稍后不能写回 A。

**同步加载要看锁覆盖的范围。** [Spring 的 sync 约定](https://docs.spring.io/spring-framework/docs/6.2.16/javadoc-api/org/springframework/cache/annotation/Cacheable.html)把具体同步行为交给提供者。我们对运行时 JAR 用 `javap -p -c` 核对了 `RedisCache.get(key, Callable)`。在 2.7.5，未命中进入同一对象的 `getSynchronized`。在 3.5.13，[加载委托给 RedisCacheWriter](https://github.com/spring-projects/spring-data-redis/blob/3.5.13/src/main/java/org/springframework/data/redis/cache/RedisCache.java)，锁策略随 [writer 配置](https://docs.spring.io/spring-data/redis/reference/redis/redis-cache.html) 变化。两套环境同时变更了多项依赖，不能把全部差异归因于一个版本号。

两组都加上 `lockingRedisCacheWriter` 和 `sync=true`，结果仍不同。2.7.5 所在组的写方先退出，R2 和 R3 都得到 A。3.5.13 所在组的写线程停在 Redis 锁等待函数中，放行 R1 后结果正确。初测中 R2 没有插入窗口。补验把等待者提前到主库提交后、写方退出前发起，并检查共享锁键的生命周期和两个进程的读写结果。同一缓存名下的不同键也会相互等待。

**同键串行化也能保护结果。** Caffeine 和 Ehcache 的同步配置在放行 R1 后，更新留下 B，失效留下空键，后续读取正确。JVM 线程信息显示写线程等待 R1 持有的锁。代价是本轮写方法的完成时间也受慢读影响。人为停顿的 1.5 秒是实验观察窗口，不能当成线上耗时。对于只需要同进程缓存的业务，这种实现值得先测。比较对象分别是 [Caffeine](https://github.com/ben-manes/caffeine/wiki/Population) 的 Spring Cache 适配器和 [Ehcache 的 JCache 入口](https://www.ehcache.org/documentation/3.10/107.html)，没有启用集群或跨实例同步。

**两个事务都提交了，最后一次缓存更新仍可能选错值。** 双 JVM 测试先由一个进程预热 A，再验证另一个进程无需回源就能命中它。让 B 提交后暂停在事务回调，C 从另一 JVM 提交并先处理缓存，再让 B 继续。10 种第三方共享配置合计 120 条记录，主库为 C，缓存先为 C，后来变为 B。增强版的 12 条记录中，此时都留下空键，后续两次读取只加载一次 C。本轮双写只验证这一个提交顺序。完整验收中的反向提交、行锁等待和写标记清理有[独立证据](results/capabilities.json)。

## 如何用这张表做选择

假如业务只要求两个并发未命中尽量少查一次主库，先测同键加载次数，这张表无法给出吞吐结论。假如用户保存资料后会马上回看，先复现 `LATE_READER`，再看写请求是否可以等待慢查询。多实例共享 Redis 时还要把两个正确提交的写请求故意倒过来做缓存处理。跨实例只查询一次数据库和跨实例不回填旧值是两个独立目标。

这些实验采用本项目自己提出的验收标准。第三方组件可能只承诺某个操作或 API 的行为。这里的“反例”说明该接入方式无法满足相应的业务条件，不能直接认定第三方违反自身规范。欢迎用其他接入方式复跑，提供版本、配置和完整观测。

## 复现与边界

- 两组都使用 JDK 17、MySQL 8.4.11、Redis 7.4.9、Connector/J 8.0.33。每条时序使用独立业务键和非空值，TTL 180 秒。业务方法通过代理调用，另验两种容易混淆的事务结局，即正常返回却回滚和已经提交却报错。未加业务侧分布式锁、消息队列、双删或补偿。
- 远程方案包括 [Spring Data Redis](https://docs.spring.io/spring-data/redis/reference/redis/redis-cache.html)、[Redisson 的 Spring Cache 适配器](https://redisson.pro/docs/integration-with-spring/) 和 [JetCache 方法缓存](https://github.com/alibaba/jetcache/blob/master/docs/EN/MethodCache.md)。Spring 路径使用 `@Cacheable`、`@CachePut`、`@CacheEvict`。JetCache 路径使用 `@Cached`、`@CacheUpdate`、`@CacheInvalidate`。CacheEnhance 开启同 JVM 防击穿。对照组各有独立应用上下文，JetCache 原生组还检查了管理器没有被增强。
- 读请求与更新、失效、回滚和回调异常场景在同一 JVM 的不同业务调用中执行。初次横评只有反序双写使用两个 JVM。1 级专项补验还对 Redis 的慢读与更新、失效执行了双 JVM 版本。本地缓存的该项记为不适用。没有在第三方组件上运行进程崩溃后的持久恢复验收。我们自己的[崩溃实验](benchmark-zh.md)也明确需要外部补偿，未达到 4 级。
- 原生接口、不同的事务传播与异常策略、自行封装的版本检查均可能改变结果。回源次数只统计竞争结束后两次新的业务查询。试验次数反映重复性，不能当作生产故障率。

```sh
python3 scripts/compare.py --stack spring5 --rounds 3
python3 scripts/compare.py --stack spring6 --rounds 3
```

[实验代码及字段解释](../labs/provider-comparison/README.md) · [Spring 5 全量 CSV](results/comparison/spring5/compare.csv) · [Spring 6 全量 CSV](results/comparison/spring6/compare.csv) · [项目自身的完整验收方法](verification-zh.md)
