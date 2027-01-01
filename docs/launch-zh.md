# MySQL 和 Redis 都变成了 B，为什么下一个请求又读到了 A？

一条商品详情查询在缓存未命中后查到了旧标题 A。这时运营把标题改成 B，事务提交，Redis 也更新成了 B。等那条旧查询完成回填，新访客看到的却又是 A。

![慢查询最后完成回填，覆盖已提交的新值](https://raw.githubusercontent.com/chang20170705/cacheEnhance/main/docs/images/stale-fill.png)

我们在两个 Spring Boot 进程里复现了这件事。用原生 JetCache，下一次请求命中 A。换成 CacheEnhance 的 `redis.consistency`，旧请求仍然返回自己查到的 A，下一次请求命中 B。如果写方选择删除缓存，下一次请求会回源一次得到 B。[查看两种隔离级别的完整记录](https://github.com/chang20170705/cacheEnhance/blob/main/docs/results/mysql.csv)

**只查版本号，为什么还不够？** 假设写入者已经把版本从 10 推到 11，MySQL 事务还没提交。此时读请求拿着版本 11 查到了 A。等事务提交，版本仍可能是 11。我们在读快照里多记录一件事，取快照时有没有正在写的请求。有就放弃这次回填。否则，回填时由 Redis Lua 原子检查版本仍存在且相等，再写入结果。同 JVM 的等待者醒来后也会重新读 Redis，避免直接复用旧查询。

## 这层保护要花多少钱？

8 线程、256 字节载荷，三轮本机缓存基准取中位数。下表从原生 JetCache 到增强版，耗时不含 SQL 和 HTTP。

| 场景 | 操作数/秒 | P99 |
| --- | ---: | ---: |
| 128 个键，1% 写 | 6,011 → 5,736 | 3.85 → 4.96 ms |
| 单个热点键，10% 写 | 4,060 → 2,693 | 5.34 → 10.77 ms |

100 万个业务键、键长 24 字节时，版本键让 Redis 静态占用增加了约 107.6 MiB。双 JVM 的 210 分钟[独立测试](https://github.com/chang20170705/cacheEnhance/blob/main/docs/results/soak-210m.csv)已通过，完成 38,205 轮。尚无完整的 24 小时结果。[复现条件与原始数据](https://github.com/chang20170705/cacheEnhance/blob/main/docs/benchmark-zh.md)

建议先选更新后会立刻回看的用户资料、读多写少的商品描述。各实例从可信主库回源，共享 Redis 单键协议，所有写入口都要参与，让 Spring 缓存切面包围事务切面。上线前可用 [Grafana 看板](https://github.com/chang20170705/cacheEnhance/blob/main/monitoring/README.md)对照回填拒绝、失效失败和业务侧的实际 SQL 次数。

还有一个重要边界。我们在 MySQL 提交 B 后、失效前终止写进程，下一次请求仍然命中 A。进程来不及发送命令，重试也无从发生。这段窗口需要业务侧可靠补偿。核价、扣库存等关键决策应直接走权威事务路径。

## 怎么判断一套缓存能保证到哪一步？

每升一级，我们都拿掉一个容易误判的假设。0 级先数回源次数，防止一套每次都查主库的代码也拿到“全对”。1 级让最先查到旧值的请求最后回填。2 级再把业务方法的返回和事务结果拆开看。比如回滚时留下 A 是对的，提交 B 之后回调才报错，继续命中 A 就错了。

3 级要解决两个实例都提交成功的问题。让 B 先提交、C 后提交，再故意让 B 最晚更新缓存。CacheEnhance 此时让 Redis 留空，下一次查询从主库读到 C。少一次命中，避免把先提交的 B 当作最新值。4 级还要覆盖写进程根本没机会做缓存处理的情况，当前组件尚不能自动恢复。

执行 `python3 scripts/verify.py --capabilities`，或追加 `--stack spring6` 切换版本，可以验证这套项目分级的 0 到 3 级，并看到第 4 级的崩溃反例。[验收规约和判定表](https://github.com/chang20170705/cacheEnhance/blob/main/docs/capabilities-zh.md)列出了每一步该检查什么。

## 同样一次保存，为什么刷新两次看到的标题不同？

我们用 Spring Data Redis、Redisson Spring Cache、JetCache、Caffeine 和 Ehcache 的 14 种接入配置，加上 CacheEnhance，在 Spring 5 和 Spring 6 环境各跑一次完整对照。每种时序都在两种 MySQL 隔离级别下各重复三轮，共 1,392 条记录。

让 R1 先查到 A，暂缓回填。写方提交 B 并完成失效后，用户第一次刷新得到 B。等 R1 结束，第二次刷新却命中了 A。五个项目的普通加载配置都复现了这个顺序。如果只验收“保存后立刻读到了 B”，就会漏掉这类问题。

| 测试配置 | 依照项目分级能确认什么 |
| --- | --- |
| 五个项目的普通加载 | 0 级。顺序读写正确，慢读可将旧值填回来 |
| 原生 JetCache 加防击穿、Redisson 开同步加载 | 0 级。上述两次刷新甚至都读到 A |
| Spring Data Redis 同步加载并启用加锁写入器 | 2.7.5 组为 0 级。3.5.13 组通过 1 级，同 JVM 与双 JVM 均观测到写方等锁 |
| Caffeine、Ehcache 本地同步加载 | 本次实测版本在同一 JVM、同一缓存实例下达到 1 级 |
| CacheEnhance 加防击穿 | 两次都读到 B。Spring 5、Spring 6 均通过 3 级完整验收，尚未支持 4 级 |

**等一等也能保护保存后的读取。** 我们用[补验](https://github.com/chang20170705/cacheEnhance/blob/main/docs/level-one-zh.md)确认了锁的范围。写方等旧回填完成，再更新或删除。同一组实验里，主库已提交、写方法还没返回时进入的请求仍可能读到 A。写方完成后才发起的两次读取都得到了 B。Redis 加锁组还有一个成本，同一缓存区域里改另一个商品也可能要等。

这几组在提交后回调抛错的 2 级用例里仍留下了旧值。等级只评价被测版本和入口。Caffeine 对加载中空键的失效语义没有给出接口保证，升级时需要复测。

[查看逐配置结果、原始 CSV 和复跑命令](https://github.com/chang20170705/cacheEnhance/blob/main/docs/provider-comparison-zh.md)

[Spring Boot 示例](https://github.com/chang20170705/cacheEnhance/blob/main/examples/spring-boot-demo/README_zh.md) · [算法与反例图解](https://github.com/chang20170705/cacheEnhance/blob/main/docs/stale-fill-zh.md) · [一致性保障规范](https://github.com/chang20170705/cacheEnhance/blob/main/docs/consistency-contract-zh.md)

[CacheEnhance 项目仓库](https://github.com/chang20170705/cacheEnhance)采用[源码可见许可](https://github.com/chang20170705/cacheEnhance/blob/main/LICENSE)，限制将受许可约束的内容交给 Claude 解析。
