# CacheEnhance 性能与一致性实验

从仓库根目录运行 [scripts/lab.py](../../scripts/lab.py)。建议先用小规模配置跑通，再固定硬件、Docker 配额和线程数做多轮对照。本文说明如何重跑和判断结果，[实测报告](../../docs/benchmark-zh.md)记录具体环境和数据。日常回归和变异测试见[验证指南](../../docs/verification-zh.md)。

## 运行前准备

- 使用本地 Docker、JDK 17、Maven 和 Python 3.8 或以上版本。脚本使用 POSIX 进程组，适合 macOS 或 Linux。先确认 `mvn -version` 使用 JDK 17。首次运行需要能下载 Maven 依赖和 Docker 镜像。
- 每次调用都在回环地址上用随机端口启动专属 `redis:7-alpine`，关闭 Redis 持久化。`mysql`、`soak` 另启 `mysql:8.4`，生成一次性账户和密码。数据源只有这台主库。`mysql` 还会给实验账户授予三个锁等待相关性能视图的只读权限。
- 用脚本启动，勿把故障实验指向业务实例。正常退出或捕获到中断后，脚本会清理本次容器与匿名卷。如果主机断电或脚本被强制终止，可用 `docker ps -a --filter label=cacheenhance=lab` 排查遗留容器。
- 一次只在同一工作目录中运行一项实验。每项都会用 Maven 的 `lab` 配置执行 `clean test`，重建相关模块的 `target`，也会影响同时进行的常规构建。长测期间如果要改代码或运行另一套构建，请使用独立工作目录。

## 选择实验

下面的命令各自独立。最后一条是 60 秒的流程检查。

```sh
python3 scripts/lab.py benchmark
python3 scripts/lab.py memory
python3 scripts/lab.py multi
python3 scripts/lab.py mysql
python3 scripts/lab.py transport
python3 scripts/lab.py soak --seconds 60
```

| 参数 | 默认值 | 用途 |
| --- | --- | --- |
| `--ops` | 5,000 | `benchmark`、`multi` 每个计时组的总请求数，至少等于线程数，最多 5,000,000。`benchmark` 至少 100 次，冷启动波次另有限制 |
| `--threads` | 8 | 两种基准的总并发线程数，可选 2 至 128 |
| `--rounds` | 3 | 两种基准的计时轮数，可选 1 至 100。三轮能让每个后端各占一次首位 |
| `--keys` | 10,000 | 仅用于 `memory`，业务键数量可选 1 至 1,000,000 |
| `--seconds` | 86,400 | 仅用于 `soak`，按秒指定持续时间，必须大于 0 |
| `--out` | `labs/results/<UTC日期-时间>-<模式>` | 指定一个尚不存在的结果目录。每次重跑换一个新目录，避免覆盖前一轮 |

脚本打印结果路径，并写入 `status.json` 和同名模式的 CSV 文件，例如 `benchmark.csv`。脚本会检查本轮构建标识、Surefire 报告、失败与跳过计数，以及各模式的 CSV 行数。长测另查最后一条记录是否达到指定时长。JUnit 中的一个 `LabTest` 负责编排一组实验。判断完成时应同时确认进程退出码为 0、状态为 `passed`、对应 CSV 行数与参数匹配。`running` 或 `failed` 目录中的部分结果不能作为完整报告。

## 单 JVM 基准

[Benchmark.java](src/test/java/com/qingteng/cacheenhance/lab/Benchmark.java) 比较手写 Lettuce Cache Aside（`aside`）、原生 JetCache（`lettuce`）和增强版（`consistency`）。三组使用同一个 Redis 连接、相同业务键、Java 序列化的 `CacheValueHolder<byte[]>` 和 1 小时 TTL。两组 JetCache 均开启防击穿，读请求调用 `computeIfAbsent`。`aside` 直接读取，未命中就加载并回填。

数据源为进程内原子数组。一次写请求先更新数组，再失效对应缓存。这里测的是读取和失效路径，不包含 SQL、Spring 代理或 `@CacheUpdate` 的运行成本。同一轮的三组按相同种子（20270101 加轮号）预生成键和读写序列，实际线程交错由运行时决定。每种负载先预热，随后按轮次轮换后端顺序。每个计时轮有 6 种负载 × 3 个后端，共 18 行。

| 场景 | 请求分布 | 重点核对 |
| --- | --- | --- |
| `hit`、`hit_large` | 128 个热键，全读，业务值分别为 256 字节和 4 KiB | 每个请求恰好一次缓存命中，回源为 0 |
| `read99`、`read90` | 128 个热键，写比例分别为 1% 和 10%，向下取整 | 回源、回填冲突和尾延迟 |
| `hot90` | 单热点键，90% 读、10% 写 | 高频失效对重读、回源和吞吐量的影响 |
| `cold_wave` | 每波用一个新键，线程同时发起读取，加载时额外等待 3 ms | 两组 JetCache 每波都只能回源一次。波数取 48 和 `floor(ops / threads)` 的较小值 |

**如何读 CSV**

- `ops_s` 为实际完成操作数除以该组墙钟耗时。线程完成一个请求再发下一个。冷启动的波次同步计入总耗时，单请求延迟从屏障放行后开始计算。`p50_us`、`p95_us`、`p99_us` 是组内请求延迟的最近秩分位数，单位为微秒。比较同负载的多轮中位数时，也应保留逐轮结果以检查波动。
- `cache_hits`、`cache_misses` 统计缓存层实际 GET，包含二次检查和等待者重读。两者之和可能超过业务读取次数。比较数据库负担时可先看 `loaders / reads`，这里的 `loaders` 是实际调用内存加载器的次数。
- `rejected_fills` 记录因版本冲突被拒的回填。Redis 错误回复数增量记入 `errors`。遇到报错、淘汰、异常缓存结果或工作线程失败，实验会中止。只看到已完成行里的零错误，不能推断整次运行成功。
- `redis_cpu_s` 是 Redis 进程消耗的用户态和内核态 CPU 秒数增量。`redis_commands` 剔除一次采样命令，包含 Lua 执行的内部命令，不能直接换算为网络往返次数。`redis_hits`、`redis_misses` 也覆盖版本等辅助键。`used_memory_bytes` 是采样时的 Redis 总内存，用下文的 `memory` 单独评估每键成本。
- 工作线程结束后，先检查 Redis 原值，再验证空键可恢复回填。`stale_keys` 为此时与权威值不一致的键数。增强版出现旧值会失败。对照组如有旧值会先记录再失效。这个终态检查没有观察每次并发读取的瞬时值。

## 内存与多 JVM

[ScaleProbe.java](src/test/java/com/qingteng/cacheenhance/lab/ScaleProbe.java) 提供两种互补测量。

**`memory`** 先通过真实 PUT 取得各组的序列化值、TTL 和编码，再通过 Lua 批量复制相同布局，抽样验证内容、TTL 和可读性。三组依次使用同一批业务键，最后为增强组增加版本键。每行的 `delta_bytes` 都相对共同的空载基线，`bytes_per_key` 按业务键数计算。结果包含 Redis 字典等开销，受版本和内存分配器影响。这里测量静态占用，不能据此估计真实 PUT 吞吐或并发写标记的峰值。

放大前可先用默认规模估算每键成本，再运行 `python3 scripts/lab.py memory --keys 1000000`。峰值时有 100 万个业务键和 100 万个版本键，还需给字典扩容、内存碎片、JVM 与 Docker 留出余量。脚本不会自动为主机预留这些资源。

**`multi`** 由父进程协调两个独立工作 JVM，分别用一个和两个 JVM 读同一组预热键。总线程数和请求数保持不变，双进程时拆分给两边。此处直接 GET，工作线程先预热，再统一放行。计时包含开始及完成信号，排除启动、预热和延迟明细回传。每轮 6 行，要求 Redis 命中数恰好等于请求数且无未命中。这个实验只比较本机多进程读吞吐，不验证跨 JVM 加载互斥或多节点扩容。

## 事务和故障验证

[MySQL 实验](src/test/java/com/qingteng/cacheenhance/lab/MysqlProbe.java) 在两个 Spring Boot JVM 中使用 MyBatis 和真实 InnoDB 事务，分别运行读已提交和可重复读。慢读在同一连接内执行两次非锁定查询。另一个进程提交 B 后，读已提交应在第二次查询看见 B，可重复读仍看见 A。方法始终返回第一次结果，让两个隔离级别都面临旧值回填风险。同步文件只用于调度和传递连接编号。每个隔离级别有以下 6 条记录。

| 场景 | 通过条件 |
| --- | --- |
| `PLAIN` | 原生对照能复现慢读将 A 写回，数据库已是 B |
| `UPDATE`、`INVALIDATE` | 慢读保留原始结果，增强缓存分别为 B 或空，下一次读取为 B |
| `ROLLBACK` | 更新回滚，原值保留，写标记清零 |
| `LOCK_WAIT` | 从性能视图确认两条数据库连接之间真实存在记录锁等待，重叠写结束后缓存为空，回源得到最后提交值 |
| `CRASH` | 数据库提交后、缓存失效前强制停止实验写进程，观察旧值仍可命中，显式补偿失效后重新加载正确值 |

重点比较 `db`、`cache_before_read`、`next_read` 和 `reloads`。崩溃场景的这些字段保留补偿之前的状态，`compensated` 表示额外补偿已执行并验证。该场景通过意味着已复现风险，生产系统仍需可靠的补偿机制。

[连接故障实验](src/test/java/com/qingteng/cacheenhance/lab/TransportProbe.java) 先核对本轮临时 Redis 的运行标识，再暂停服务端处理，使第一次失效超时。要求只补试一次、版本推进且旧快照无法回填。随后断开实验客户端的连接，验证 Lettuce 重连后客户端编号变化，并能用新版本回填。它没有覆盖网络分区、长时间离线或 Redis 主从切换。

## 限时与 24 小时稳定性验证

根据可用窗口选择一组命令。为启动容器、编译和检查结果预留时间。每次重跑使用新的输出目录。

```sh
# 3 小时 30 分钟
python3 scripts/lab.py soak --seconds 12600 --out labs/results/soak-210m
python3 scripts/check_soak.py labs/results/soak-210m --seconds 12600

# 独立的 24 小时测试
python3 scripts/lab.py soak --seconds 86400 --out labs/results/soak-24h
python3 scripts/check_soak.py labs/results/soak-24h --seconds 86400
```

[验收脚本](../../scripts/check_soak.py)要求目标时长与本次运行配置一致、状态为 `passed`、起止时间完整。它逐行核对轮数、三类计数、采样进度和最大间隔。首条记录在第一轮成功后才写入，最后一条记录写完后还要等写进程正常退出并通过 Surefire 检查。单看 CSV 首尾时间差或最后一行都可能误判。CI 用 15 秒样本验证流程，并用缺行、计数错误、时长不足等反例检查验收逻辑。

[SoakProbe.java](src/test/java/com/qingteng/cacheenhance/lab/SoakProbe.java) 在两个长驻 JVM 中运行。读侧使用可重复读，写侧使用读已提交。每轮让一次慢读跨过另一个进程的事务，依次轮换提交更新、回滚更新、提交失效。每轮都检查已提交值、下一次读取前的缓存状态、残留写标记和后续恢复。轮间等待约 200 ms，适合检测长期反复交错下的异常，不能充当饱和压测。

保持主机唤醒和 Docker 在线。`soak.csv` 在首轮、运行中约每分钟及结束时写入累计进度。`commits` 计提交更新，提交失效另计入 `invalidations`。连续成功轮次的最大间隔 `max_cycle_gap_ms` 达到 120,000 时会失败。确认最终 `elapsed_s` 达到 86,400 且状态为 `passed`，才可以报告完成 24 小时长测。短测或中断的记录不可拼接替代。
