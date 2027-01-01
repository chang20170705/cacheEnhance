# 写方等着慢读结束，能算通过 1 级吗？

**在这次验证的版本、入口和冷键条件下，可以。** 初测发现写方在等，但仅靠超时无法下结论。这次沿着真实调用路径检查锁，再分别让同一个 JVM 和不同 JVM 里的写入者发起更新或失效。我们在每轮写入完成后检查缓存原值，连续读两次并数实际加载次数。

## 哪些配置从待证改为 1 级

以下表格使用第一批 1,920 条记录。我们另用全新容器做了[第二批复验](#第二批复验)，两批合计 3,840 条。两批各有 640 条待证同键记录、640 条同键反例对照和 640 条异键记录。

| 被测路径 | 版本 | 同键记录 | 其中双 JVM | 写方完成后连续两读均为 B |
| --- | --- | ---: | ---: | ---: |
| Caffeine，同一实例，`sync=true` | 2.9.3、3.2.4 | 160 | 不适用 | 160 |
| Ehcache，本地 JCache，`sync=true` | 3.10.8、3.10.9 | 160 | 不适用 | 160 |
| Spring Data Redis，加锁写入器和同步加载 | 3.5.13 | 160 | 80 | 160 |
| 同一 Redis 配置，开启事务感知，缓存切面在事务内 | 3.5.13 | 160 | 80 | 160 |

[初次横评](provider-comparison-zh.md)已经确认顺序更新、失效和命中通过。这四条路径原本缺少 1 级的互斥证据。补验后仍有明确的 2 级反例。业务写 B，先登记的提交后回调抛出异常，主库已经是 B，后续却仍然命中 A。只有最后一行通过了另一个静默回滚用例。Spring Data Redis 2.7.5 组即使打开相同开关也已出现旧回填，仍为 0 级。

## 一条看上去读错了的记录

```mermaid
sequenceDiagram
    participant R1 as 慢读 R1
    participant W as 写方 W
    participant R2 as 提交后到达的 R2
    participant C as 缓存
    participant R3 as 保存完成后新请求
    R1->>C: 冷键开始同步加载
    Note over R1: 查主库得到 A，暂停回填
    Note over W: 主库提交 B（T1）
    W->>C: 尝试更新或失效，等待
    R2->>C: 同键查询，等待
    R1->>C: 回填 A，结束计算
    C-->>R2: 本次允许先拿到 A
    W->>C: 更新为 B 或删除
    Note over W: 写方法完成（T2）
    R3->>C: T2 后重新发起读取
    C-->>R3: 命中 B 或回源一次查到 B
```

上图画的是等待者先拿到 A 的一种顺序。640 条同键记录中有 320 条加入了 R2。这些 R2 都在主库提交后、写方完成缓存处理前进入。实测 **183 次返回 A，137 次返回 B**。写方与等待者谁先继续有差别，这个比例不表示线上概率。

[分级规范](capabilities-zh.md)把承诺起点放在 T2。上图中的 R2 在保存操作尚未返回时已经发起，允许拿到 A。若业务要求 T1 后立刻读到 B，这几种配置都有反例。不能用“写方法已返回、旧回填仍被暂停”的说法描述这些行。写方法当时还在等，真正的写后新读是表里的最后两次读取。

| 动作 | 记录数 | 所有参与者结束后直接查缓存 | 随后两次业务查询 |
| --- | ---: | --- | --- |
| 更新，不插入等待者 | 160 | 160 次 B | 都命中 B |
| 失效，不插入等待者 | 160 | 160 次空键 | 各回源一次，第二次命中 B |
| 更新，插入等待者 | 160 | 160 次 B | 都命中 B |
| 失效，插入等待者 | 160 | 93 次空键，67 次 B | 仅空键各回源一次，读到的都是 B |

失效后查到 B 也可能正确。排队中的 R2 若在删除之后重新加载了 B，等它完成再检查，缓存里自然已经有 B。无等待者的 160 条失效对照专门验证删除确实发生。

## 什么证据能说明写方在等

[测试程序](../labs/provider-comparison/src/test/java/com/qingteng/cacheenhance/compare/LevelOneTest.java)使用真实 Spring 方法代理。每次使用新的业务键，先确认缓存为空。R1 在 SQL 取得 A 后发信号并等待放行。写线程登记提交回调，测试线程还要在事务外查到 B。然后才判断写方是已经完成，还是有锁等待证据。超时、无法识别锁或错误返回都会中止验收。

- **Caffeine。** 本轮配置了写后过期。Spring 同步加载进入原生 `Cache.get(key, Function)`。[2.9.3](https://github.com/ben-manes/caffeine/blob/v2.9.3/caffeine/src/main/java/com/github/benmanes/caffeine/cache/BoundedLocalCache.java) 和 [3.2.4](https://github.com/ben-manes/caffeine/blob/v3.2.4/caffeine/src/main/java/com/github/benmanes/caffeine/cache/BoundedLocalCache.java) 的 `doComputeIfAbsent` 在底层映射的 `compute` 中执行加载。冷键更新经 `putIfAbsent`，失效经 `computeIfPresent`。JDK 17 的同桶计算会阻挡这些操作。实测写线程等待的监视器归 R1 所有。特别注意，[2.9.3](https://github.com/ben-manes/caffeine/blob/v2.9.3/caffeine/src/main/java/com/github/benmanes/caffeine/cache/Cache.java#L157-L163) 和 [3.2.4](https://github.com/ben-manes/caffeine/blob/v3.2.4/caffeine/src/main/java/com/github/benmanes/caffeine/cache/Cache.java#L145-L151) 的接口说明都没有保证加载期间对原先不存在条目的失效行为。这里给具体实现定级，升级后应复跑。
- **Ehcache。** Spring 的 JCache 适配器用 `invoke` 执行条目处理器，经 [Eh107Cache](https://github.com/ehcache/ehcache3/blob/v3.10.8/ehcache-107/src/main/java/org/ehcache/jsr107/Eh107Cache.java) 进入堆内存储的 `OnHeapStore.computeAndGet`。读取、写入和删除进入同一映射的 `compute` 或 `computeIfPresent`。两个版本都通过 JVM 线程信息核实了锁归属。本次只测同一堆内缓存实例，不涉及磁盘、分层或集群。
- **Spring Data Redis。** [3.5.13 写入器](https://github.com/spring-projects/spring-data-redis/blob/3.5.13/src/main/java/org/springframework/data/redis/cache/DefaultRedisCacheWriter.java)在取得加载锁后再次查缓存，未命中才查主库并回填。测试用独立 Redis 命令确认启动前锁键不存在、R1 停住时存在 `compare-items~lock`、结束后消失。写方及插入的等待者都要在 `checkAndPotentiallyWaitUntilUnlocked` 中等待。在双 JVM 场景，子进程先零回源命中父进程预热的键，再更新它，父进程必须看见更新。正式写入的线程栈由子进程自己读取。

Redis 写方检查锁后才写入或删除，检查与写入是两条操作。为什么本例足够？R1 必须先持有加载锁才会查得 A。W 提交 B 后才查锁，如果 R1 尚未发布，W 就得等。如果 W 查锁时 R1 已释放，A 的发布已经结束。若某个读请求到 W 查锁之后才开始加载，首次查可信主库时已经能读到 B。这个推理依赖锁未丢失、同一 Redis 主节点和逻辑库、相同缓存区域，以及没有从外部事务带入旧数据库快照。它不能推导出并发双写也有相同顺序保证。

## 锁会影响另一个商品吗？

另取一个已预热的业务键执行更新或失效，慢查询和写操作使用同一缓存区域。这 640 条附加对照单独统计，不给一致性加分。

| 路径 | 不同键写入次数 | 观测到写方等待 |
| --- | ---: | ---: |
| Caffeine 同步加载 | 80 | 1 |
| Ehcache 同步加载 | 80 | 1 |
| Redis 加锁写入器，两种配置合计 | 160 | 160 |
| 普通本地加载和默认 Redis 写入器对照 | 320 | 0 |

Redis 的[锁粒度是缓存区域](https://docs.spring.io/spring-data/redis/reference/redis/redis-cache.html)。商品 X 的慢查询可能让商品 Y 的更新也等待。两个本地实现同样不能保证异键永不互相影响，底层映射可能有桶竞争。样本中的等待次数与键选择、调度有关，不能用来估算生产延迟。

## 第二批复验

统一 Spring 6 编译参数并收紧反例检查后，按相同测试顺序另起全新容器。两个批次的测试进程实际加载的组件版本相同。两批都使用收紧后的检查器重新核对。作为反例的 640 条同键记录，每条都要求 W 完成时缓存已更新为 B 或确实为空，放行 R1 后又变成 A，后续两次命中 A 并且零回源。这样能排除写入根本没生效的假反例。

| 观察点 | 第一批 | 第二批 |
| --- | ---: | ---: |
| 待证同键，T2 后两次新读都返回 B | 640 / 640 | 640 / 640 |
| 插入的 T2 前等待者得到 A | 183 / 320 | 194 / 320 |
| 插入的 T2 前等待者得到 B | 137 / 320 | 126 / 320 |
| Redis 加锁组异键写入出现等待 | 160 / 160 | 160 / 160 |
| Caffeine 同步组异键写入出现等待 | 1 / 80 | 2 / 80 |
| Ehcache 同步组异键写入出现等待 | 1 / 80 | 0 / 80 |

第二批的 160 条有等待者的失效记录里，92 次在竞争结束时为空键，68 次已重新缓存 B。两批均未观察到 A 留在待证配置的缓存里。能稳定复现的是写方完成后的读写结果。等待者与写方的竞争顺序、不同本地键之间是否发生等待，每轮都可能不同。

[第二批 Spring 5 记录](results/level-one/repeat/spring5/level-one.csv) · [版本与运行编号](results/level-one/repeat/spring5/status.json) · [第二批 Spring 6 记录](results/level-one/repeat/spring6/level-one.csv) · [版本与运行编号](results/level-one/repeat/spring6/status.json)

## 如何复现

JDK 17、Maven、Python 3.8 以上和 Docker 环境下，在仓库根目录依次运行以下命令。

```sh
python3 scripts/level_one.py --stack spring5 --rounds 10
python3 scripts/level_one.py --stack spring6 --rounds 10
```

每个配置和部署方式分别用 READ COMMITTED 与 REPEATABLE READ 各跑 10 轮。每轮两种写操作，每种各跑同键无等待者、同键有等待者、异键无等待者三条时序。Spring 5 的 6 组得到 720 条，Spring 6 的 10 组得到 1,200 条。每批合计 **1,920 条**，与原始 1,392 条横评独立。

除上面的 640 条待证同键记录和 640 条异键记录，还包含 640 条同键反例对照。把 Caffeine、Ehcache 改为普通加载，或在 Spring Redis 保留同步加载但换成默认写入器，同一测试都能让 W 先完成，再让 R1 回填 A，下一次读到 A。如果没有复现这些反例，脚本同样会失败。

[第一批 Spring 5 记录](results/level-one/spring5/level-one.csv) · [版本清单](results/level-one/spring5/status.json) · [第一批 Spring 6 记录](results/level-one/spring6/level-one.csv) · [版本清单](results/level-one/spring6/status.json) · [字段与复核方法](../labs/provider-comparison/README.md)
