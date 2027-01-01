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

100 万个业务键、键长 24 字节时，版本键让 Redis 静态占用增加了约 107.6 MiB。15 秒流程检查已通过，210 分钟独立测试待验收。尚无完整的 24 小时结果。[复现条件与原始数据](https://github.com/chang20170705/cacheEnhance/blob/main/docs/benchmark-zh.md)

建议先选更新后会立刻回看的用户资料、读多写少的商品描述。各实例从可信主库回源，共享 Redis 单键协议，所有写入口都要参与，让 Spring 缓存切面包围事务切面。上线前可用 [Grafana 看板](https://github.com/chang20170705/cacheEnhance/blob/main/monitoring/README.md)对照回填拒绝、失效失败和业务侧的实际 SQL 次数。

还有一个重要边界。我们在 MySQL 提交 B 后、失效前终止写进程，下一次请求仍然命中 A。进程来不及发送命令，重试也无从发生。这段窗口需要业务侧可靠补偿。核价、扣库存等关键决策应直接走权威事务路径。

[Spring Boot 示例](https://github.com/chang20170705/cacheEnhance/blob/main/examples/spring-boot-demo/README_zh.md) · [算法与反例图解](https://github.com/chang20170705/cacheEnhance/blob/main/docs/stale-fill-zh.md) · [一致性保障规范](https://github.com/chang20170705/cacheEnhance/blob/main/docs/consistency-contract-zh.md)

[CacheEnhance 项目仓库](https://github.com/chang20170705/cacheEnhance)采用[源码可见许可](https://github.com/chang20170705/cacheEnhance/blob/main/LICENSE)，限制将受许可约束的内容交给 Claude 解析。
