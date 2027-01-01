# 一致性保护的代价与边界

在这台开发机上，256 字节载荷纯命中的吞吐变化为 **+4.5%**。将流量集中到同一个键并把写比例提高到 10% 时，吞吐变化为 **-33.7%**，P99 为 **5.34 → 10.77 ms**。对照顺序为原生 JetCache → CacheEnhance。同一台机器的短测有波动，建议先看热点写入频率，再用自己的流量复测。

## 环境和方法

2027-01-01，macOS x86_64，Docker 分配 2 个 CPU、约 11.7 GiB 内存。使用本地回环端口、Redis 7、MySQL 8.4、JDK 17、JetCache 2.7.7、Spring Boot 2.7.5。对照使用相同的键、载荷、Java 序列化和 1 小时 TTL。Redis 关闭持久化。使用下列命令可复现实验设置，容器镜像标签可能随时间更新。详见[实验说明](../labs/cache-lab/README.md)。

```sh
python3 scripts/lab.py benchmark --threads 8 --ops 10000 --rounds 3
python3 scripts/lab.py multi --threads 8 --ops 8000 --rounds 3
python3 scripts/lab.py memory --keys 1000000
python3 scripts/lab.py mysql
python3 scripts/lab.py transport
python3 scripts/lab.py soak --seconds 15
```

## 哪种访问方式更费时

`aside` 用 Lettuce 实现普通 Cache Aside，`lettuce` 用 JetCache 的原生 Redis 实现，`consistency` 使用增强版。两种 JetCache 都启用同 JVM 防击穿。所有实现按相同的固定种子生成请求，线程完成一个请求后再发下一个。混合组把新值写到内存数据源再失效。此处隔离缓存开销，SQL、事务、HTTP 和线上网络延迟不计入耗时。

每组先预热，三轮轮换后端顺序，共计 453,456 次计时操作。下表按列取各轮中位数，延迟为每轮分位数的中位数。每一行的原始样本、回源、Redis CPU 秒数、命令数和被拒回填数见[完整 CSV](results/benchmark.csv)。可用 `python3 scripts/summarize-lab.py docs/results/benchmark.csv` 重建表格。

| 进程数或场景 | 实现 | ops/s | P50 ms | P95 ms | P99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| hit | aside | 6,414 | 1.13 | 1.97 | 3.78 |
| hit | lettuce | 5,566 | 1.32 | 2.36 | 3.11 |
| hit | consistency | 5,815 | 1.23 | 2.24 | 3.50 |
| hit_large | aside | 5,053 | 1.47 | 2.49 | 3.77 |
| hit_large | lettuce | 4,864 | 1.43 | 2.80 | 4.15 |
| hit_large | consistency | 4,769 | 1.55 | 2.67 | 4.05 |
| read99 | aside | 6,168 | 1.17 | 2.20 | 3.20 |
| read99 | lettuce | 6,011 | 1.17 | 2.20 | 3.85 |
| read99 | consistency | 5,736 | 1.25 | 2.20 | 4.96 |
| read90 | aside | 5,491 | 1.25 | 2.73 | 4.13 |
| read90 | lettuce | 4,775 | 1.31 | 3.91 | 5.97 |
| read90 | consistency | 4,204 | 1.38 | 5.52 | 7.33 |
| hot90 | aside | 4,260 | 1.60 | 3.51 | 4.71 |
| hot90 | lettuce | 4,060 | 1.64 | 3.98 | 5.34 |
| hot90 | consistency | 2,693 | 1.68 | 7.19 | 10.77 |
| cold_wave | aside | 1,298 | 5.74 | 6.67 | 7.51 |
| cold_wave | lettuce | 1,330 | 5.83 | 7.29 | 7.39 |
| cold_wave | consistency | 939 | 8.16 | 10.88 | 15.18 |

- **纯命中**。hit 的载荷为 256 字节，hit_large 为 4 KiB。两组均预热后验证所有请求命中。单次命中走 GET，无须先读版本号。几次短测的差异不足以证明某个实现总是更快。
- **分散写入**。read99 和 read90 在 128 个键上分别执行 1% 和 10% 写入。相对原生 JetCache，增强版吞吐变化为 -4.6% 和 -12.0%。
- **热点写入**。hot90 把 10% 写入和 90% 读请求都集中到同一个键。Redis 服务端命令数中位数为 11,145 → 27,674，包含 Lua 内部命令，不能按网络往返次数解读。等待者醒来要重读 Redis，冲突时还要获取新快照。
- **冷启动**。cold_wave 使用 48 个不同空键，每个键 8 个并发请求，加载器延迟 3 ms。三组回源次数中位数分别为 384、48、48。防击穿的直接收益是减少回源。原生和增强版对等待者的处理不同，等待者重读带来的代价也计入耗时。

## 固定总并发，拆成两个进程

保持总线程数 8、每组 8,000 请求不变。各进程只执行预热后的 GET，父进程统一计时，排除进程启动。以下数据不能用来推断多实例冷启动只查一次库。[原始多进程数据](results/multi.csv)

| 进程数或场景 | 实现 | ops/s | P50 ms | P95 ms | P99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | aside | 5,779 | 1.25 | 2.23 | 3.04 |
| 1 | lettuce | 5,827 | 1.25 | 2.22 | 3.23 |
| 1 | consistency | 5,734 | 1.27 | 2.27 | 3.64 |
| 2 | aside | 6,477 | 1.11 | 2.05 | 3.46 |
| 2 | lettuce | 5,693 | 1.29 | 2.28 | 3.34 |
| 2 | consistency | 6,643 | 1.09 | 2.01 | 2.77 |

## 一百万个业务键占多少内存

先用各自的 PUT 获得实际序列化字节、编码和 TTL，再按同一布局批量装载。业务键长度 24 字节，原始载荷 256 字节，编码后 410 字节。每组使用同一批业务键，按空载基线计算 Redis 的 `used_memory` 增量。[原始内存数据](results/memory.csv)

| 实现 | Redis 物理键数 | 每业务键字节 |
| --- | ---: | ---: |
| Cache Aside | 1,000,000 | 560.90 |
| 原生 JetCache | 1,000,000 | 560.89 |
| 增强版 | 2,000,000 | 673.71 |

增强版多存一个版本键。样本比原生多 112,818,768 字节，约 **107.6 MiB，增幅 20.1%**。这里没有活跃写标记。键长、载荷、元数据生命周期、Redis 字典扩容和内存分配器都会影响实际占用。批量装载只用于测静态内存。

## MySQL 提交后，下一次读取能看到什么

两个独立的 Spring Boot 进程使用 MyBatis 访问同一个 InnoDB 主库。下表每行在读已提交和可重复读下各执行一次。慢读先查出 A，写进程提交 B，再让旧请求继续。测试在第二次业务读取前直接检查 Redis。它还在原读事务中再次查询，读已提交可见 B，可重复读仍见 A。[12 条完整记录](results/mysql.csv)

| 场景 | 主库 | 下一次查询前的缓存 | 下一次查询 | 回源次数 |
| --- | --- | --- | --- | ---: |
| 原生 JetCache 慢读对照 | B | A | A | 0 |
| 增强版更新 | B | B | B | 0 |
| 增强版失效 | B | 空 | B | 1 |
| 明确回滚 | A | A | A | 0 |
| 两个事务竞争同一行 | C | 空 | C | 1 |
| 提交后、失效前终止写进程 | B | A | A | 0 |

行锁实验查询 MySQL 的 `performance_schema.data_lock_waits`、`threads` 与 `data_locks`，确认两个连接正在同一表上竞争行锁。进程崩溃的对照则证明了数据库与 Redis 之间仍有空窗。测试执行显式失效后回源 B，生产环境需用可靠的补偿事件覆盖这段时间。

## 超时、重连与稳定性

[连接实验](results/transport.csv)将 Redis 命令处理暂停 900 ms，客户端超时为 700 ms。失效调用实际耗时 943 ms，第一次发生超时，补试后版本从 1 前进到 3，旧快照被拒。主动断开专属客户端后，观察到连接编号变化并成功回填 B，重连观测耗时 39 ms。这里模拟的是服务处理延迟和真实 TCP 断连，未覆盖多节点切换。

[15 秒流程检查](results/soak-smoke.csv)完成 62 轮。稳定性按单次运行的实际时长分别报告。每轮都检查主库、Redis、写标记和下一次读取。最大成功间隔必须小于 120 秒，状态必须为 `passed`，且每个采样点都要符合计数规则。详见[运行与验收步骤](../labs/cache-lab/README.md)。

- **24 小时计划已中断。** 2027-01-01，P0 快照 `865f736` 因时间预算提前停止。[最后一次采样](results/soak-p0-interrupted.csv)为 5,415 秒、16,577 轮，最大间隔 934 ms。[运行状态](results/soak-p0-interrupted.json)为 `failed`。该记录只用于追溯，不计入通过结果。
- **210 分钟独立验证通过。** `45223c5` 在全新容器里以双 JVM 连续运行 12,600 秒，完成 38,205 轮，提交、回滚和失效各 12,735 轮。最大轮次间隔为 1,239 ms。[全部采样](results/soak-210m.csv)和[运行状态](results/soak-210m.json)可分别保存为同一目录下的 `soak.csv` 和 `status.json`，用 `python3 scripts/check_soak.py 目录 --seconds 12600` 重验。两次数据不拼接，尚无完整的 24 小时结果。
