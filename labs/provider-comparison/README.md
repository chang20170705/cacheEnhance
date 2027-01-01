# 单键缓存对照实验

用同一组数据库操作和并发顺序，比较真实 Spring 方法代理。对照的是指定缓存配置在该业务入口的可观察行为。不会给第三方组件装上 CacheEnhance，也不会要求其他实现公开版本键或写标记。具体结果见[对比报告](../../docs/provider-comparison-zh.md)，分级原则见[单键能力规范](../../docs/capabilities-zh.md)。

## 复跑

在仓库根目录准备 Docker、JDK 17、Maven 和 Python 3.8 或更高版本。脚本使用本机回环地址和临时容器。运行期间不要在同一目录启动其他 Maven 构建。两个命令分别执行一次干净构建，第二个命令用本次 Maven 调用的参数覆盖依赖版本，生产模块的默认依赖不变。

```sh
python3 scripts/compare.py --stack spring5 --rounds 3 --out labs/results/compare-spring5
python3 scripts/compare.py --stack spring6 --rounds 3 --out labs/results/compare-spring6
```

每次必须使用空闲的输出路径。缩小范围时可指定 `--providers jetcache jetcache-protected cacheenhance`。如果只需要复核已有资料，可执行以下命令。

```sh
python3 scripts/compare.py --check docs/results/comparison/spring5
python3 scripts/compare.py --check docs/results/comparison/spring6
python3 -m unittest discover -s scripts -p 'test_compare*.py'
```

[调度程序](src/test/java/com/qingteng/cacheenhance/compare/ComparisonTest.java)通过 [SpringAdapter](src/test/java/com/qingteng/cacheenhance/compare/SpringAdapter.java) 或 [JetAdapter](src/test/java/com/qingteng/cacheenhance/compare/JetAdapter.java) 调用业务方法。每条时序使用独立随机键，主库初值 A，值为非空字符串，缓存有效期 180 秒。每个进程使用自己的连接池。事务隔离级别通过 MySQL 会话查询核对。读写业务使用 JDBC 访问 InnoDB 主库，检查主库真值的查询另走测试线程的连接。

## 怎么读 CSV

| 列 | 含义 |
| --- | --- |
| `provider, isolation, round, scenario` | 一行的唯一标识。两种隔离级别为读已提交和可重复读 |
| `ordering` | 实际建立的顺序。慢读场景中，`writer_first` 表示写方法已正常退出且旧读尚未释放 |
| `db` | 独立查询断言通过的主库值 |
| `after_writer` | 写方完成后直接读取缓存的结果。反序双写时取 C 已经处理缓存、B 尚未放行的时点。写方尚未完成则为 `PENDING` |
| `after_race` | 所有参与者完成后、最终两次业务读取之前，不触发加载的缓存查询结果。`MISS` 表示空键 |
| `next, reloads, second, after_reads` | 两次后续读取的返回值、这两次新增的业务查询次数及最终缓存值。命中时新增 0 次，未命中时应新增 1 次 |
| `r1, r2` | 慢请求和插入的第二个请求各自拿到的值。`-` 表示该角色未执行。最终两次读取独立计数，不含 R1 与 R2 |
| `r2_window` | `returned` 表示放行 R1 之前，R2 已返回。`pending` 表示等了 500 毫秒仍未返回。`-` 表示本次没有 R2 |

## 调度与失败信号

1. `SEQUENTIAL_PUT`、`SEQUENTIAL_EVICT` 用新键连续读取两次，验证只回源一次。之后更新或失效并核对后续两次读取。
2. `SLOW_PUT`、`SLOW_EVICT` 让 R1 在 SELECT 取得 A 后停住。W 提交 B。独立确认主库为 B，等待缓存方法退出，先查缓存，再释放 R1，随后直接检查缓存并调用两次业务读取。
3. `LATE_READER` 复用慢读与失效时序，另在 W 完成后、放行 R1 前启动 R2。R2 进入调用前发信号，最多先等 500 ms，避免它在等 R1 时互相卡住。最后检查 R2 实际结果。时间窗口本身不能证明 R2 进入了某种锁或复用了哪个对象。
4. `ROLLBACK` 先缓存 A。业务在事务中写 B、设置 rollback-only 并正常返回 B。事务结束后另行查库必须仍为 A。测试只覆盖这一种回滚路径。
5. `COMMIT_ERROR` 先缓存 A。在失效方法内写入 B，登记一个会抛异常的 `afterCommit` 回调。调用者必须收到同一个异常对象，同时要求原事务结束后另行查主库，确认 B 确实已提交。此时检查缓存和后续读取，不能因异常而假定数据库回滚。
6. `REVERSE` 仅用于共享缓存。第二个 JVM 必须先命中第一个 JVM 预热的 A，且没有回源。B 先在主库提交，暂停在提交回调。第二个 JVM 再提交 C 并完成缓存处理。两个 JVM 直接查缓存的结果必须相同。恢复 B 后最终值应为 C 或空，业务读取应为 C。这一项不制造数据库行锁等待。

同键同步可能让慢读和写入互相等待。W 发出提交信号后，测试线程核实主库为 B，再等 W 最多 1.5 秒。若未结束，只有 JVM 线程信息确认 W 在等待 R1 持有的锁，才记为 `blocked_on_reader`。如果线程栈正处于 Spring Redis 的 `DefaultRedisCacheWriter.checkAndPotentiallyWaitUntilUnlocked`，记为 `redis_lock_wait`。它只证明当时正在等待 Redis 锁，无法用它判断锁的持有者。未取得以上证据时记录 `writer_pending`。这些情况都释放 R1、等待 W 并检查最终结果。没有写方已结束且 R1 仍暂停的窗口时，不启动插入的 R2。

## 单独验证同步加载的 1 级能力

[LevelOneTest](src/test/java/com/qingteng/cacheenhance/compare/LevelOneTest.java) 复用 Spring 适配器，另起独立数据库与 Redis。两种隔离级别各跑 10 轮的命令如下。

```sh
python3 scripts/level_one.py --stack spring5 --rounds 10
python3 scripts/level_one.py --stack spring6 --rounds 10
python3 scripts/level_one.py --check docs/results/level-one/spring5
python3 scripts/level_one.py --check docs/results/level-one/spring6
python3 scripts/level_one.py --check docs/results/level-one/repeat/spring5
python3 scripts/level_one.py --check docs/results/level-one/repeat/spring6
```

`level-one.csv` 的前七列唯一标识一条记录。除组件、隔离级别、轮次外，`topology` 标明同 JVM 或双 JVM，`operation` 区分更新与失效，`key_scope` 区分同键与同缓存区域不同键，`waiter` 表示是否插入 R2。异键实验先预热被写的键，另用冷键慢读。

- `ordering` 必须有写方完成、等待 R1 持有的 JVM 锁、或等待真实 Redis 锁的证据。等待超时直接失败。
- `r2_phase` 记录发起时间。写方已完成时为 `after_t2`，此时必须读到 B 才能判为一致。写方仍在等时为 `before_t2`，允许 A 或 B。`r2_evidence` 记录放行 R1 前 R2 已返回或观测到的等待原因。无 R2 时两列及 `r2` 均为 `-`。
- 写方先完成时，`after_writer` 在放行 R1 之前读取。写方等待时，先放行 R1，等 R1 与写方都返回后直接查缓存，此时 R2 可能已经重新加载。随后等全部参与者结束，检查 `after_race`、两次全新查询及回源数。

[补验脚本](../../scripts/level_one.py)要求本轮锁证据、结果和正反对照都满足预期才会成功。CI 在两套环境各跑 2 轮。复核历史记录、重新实测、给实现定级是三个不同步骤。具体范围见[锁验证报告](../../docs/level-one-zh.md)。

## 证据与退出码

[脚本](../../scripts/compare.py)核对本轮 Surefire 标识、无跳过、实际 JAR 和服务版本、场景全集及重复记录。共用的判定函数不读取组件名称。命令成功且 `state=completed` 表示采集完成，允许观测到旧值。进程启动失败、证据缺失、未完成或基础设施异常都不能给出等级。

- `ok` 表示本项条件满足。单项通过不能替代整级验收。
- `counterexample` 表示观测到错误的缓存、返回值或回源次数。
- `serialized` 表示确认写方等待旧读，放行后的结果符合要求。它和写方先完成的时序分别统计。
- `redis_lock_wait` 表示在写方线程栈观察到 Redis 锁等待，放行后结果正确。
- `inconclusive` 表示观察窗口内未确定顺序或互斥原因。`n/a` 用于未配置跨实例同步的本地缓存。

[存档核对测试](../../scripts/test_compare_archive.py)只核对发布时的数据。它用两套各 696 条观测复核对比报告的 15 行配置、等级说明、两次刷新统计、事务结果与双写结果。实时实验使用自己刚产生的数据，允许新版组件有不同表现。

[对照工作流](../../.github/workflows/compare.yml)在对比工具修改后或手动触发时，在两个独立任务中各运行一轮并上传实际观测。发布材料使用本地三轮数据。项目自身的[完整分级验收](../../docs/capabilities-zh.md)另行运行。
