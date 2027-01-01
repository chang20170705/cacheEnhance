# 怎么验证 CacheEnhance 的一致性保护

一个只断言“最后读到了 B”的测试很容易漏掉两种相反的错误。第一次回填可能已经写入 A，后续业务读取又把它修好了。也可能所有回填都被拒绝，每次请求都要查库。所以测试要先查 Redis 原值、版本和写标记，再放行下一次业务读取，并核对实际回源次数。

## 用同一组时序对比不同组件

在仓库根目录分别执行 `python3 scripts/compare.py --stack spring5 --rounds 3` 和 `python3 scripts/compare.py --stack spring6 --rounds 3`。每次启动独立的 MySQL 与 Redis。此命令成功表示证据收集完成，发现旧值会标记为 `counterexample`。请对照[对比报告](provider-comparison-zh.md)和[实验说明](../labs/provider-comparison/README.md)查看每种配置的结果。本项目的完整等级验收另行运行。

补验 1 级的串行化分支时，依次运行 `python3 scripts/level_one.py --stack spring5` 和 `python3 scripts/level_one.py --stack spring6`。除等待和读写结果外，脚本还要求普通对照配置确实出现旧回填。无法证明锁等待、漏掉时序或对照失效都会失败。[判定与结果](level-one-zh.md)

## 按能力等级验收

运行 `python3 scripts/verify.py --capabilities` 可一并执行双 JVM MySQL 实验、Redis 断连和超时实验、下方全部测试及变异验证。成功时输出带本次运行编号的 JSON，记录必测方法、提交次序、两种事务隔离级别及崩溃边界。详见[五级定义与通过条件](capabilities-zh.md)。加 `--stack spring6` 可在 Spring 6 / Boot 3.5 下跑同一套验收。CI 在每次 main 推送和拉取请求中分别运行两套，独立构建并上传结果。[Spring 6 完整样本](results/capabilities-spring6.json)和[变异明细](results/mutations-spring6.csv)可供对照。

## 单独运行 Redis 与变异测试

在仓库根目录准备 JDK 17、Maven、Python 3.8 以上版本和本地 Docker。首次运行需要能下载 Maven 依赖和 `redis:7-alpine`。

```sh
python3 scripts/verify.py --mutations
```

1. [验证脚本](../scripts/verify.py)在临时 Redis 上做 `clean verify`，按 Java 8 API 编译。每次运行使用独立标识。每个 `*Test.java` 都要有本次构建的 Surefire 报告，不能有错误、失败、空报告或跳过。关键测试类还有最低执行次数检查。
2. [Python 模型](experiments/cache_fill_model.py)核对 Java 输出的每条时序。随后运行[跨进程实验](experiments/run-cross-jvm.py)。它使用另一个开启集群模式的单节点 Redis，所有进程检查同一 Redis 运行标识。
3. 正常版本通过后，[变异脚本](../scripts/mutations.py)为每个变异单独复制源码、启动临时 Redis，离线编译并运行指定测试。最多同时运行两组。省略 `--mutations` 可仅运行前两步。

报告保存在 `backend/JetCacheEnhancerProject/target/mutations.csv`。每行包含变异编号、测试方法、判定、实际执行次数、断言失败次数和失败摘要。下次干净构建会删除旧报告。

## 三组高风险场景

### Redis 已执行，但调用方无法确认结果

[故障注入测试](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/transaction/RedisScriptFailureTransactionTest.java)使用真实 Spring 代理、H2 事务和 Redis。测试在 Lettuce 的 EVAL 调用边界模拟两种故障。发送前失败时脚本没有执行，丢响应时先在真实 Redis 上执行，再抛超时。这里没有断开真实网络。

| 出错点 | 应当观察到的结果 |
| --- | --- |
| 读快照或读回填 | 仍可返回数据库查询结果。缺少快照不能回填，结果未知的 CAS 不重放 |
| 登记写入者 | 业务方法未执行，已经登记的本次令牌被清除，并发写入者的令牌仍在 |
| 数据库提交后更新 CAS 超时 | 数据库已是 B，缓存失效。再次读取才回填 B |
| 普通失效、异常退出、提交后回调失败、加入外层事务 | 按事务结果清理。一次瞬时失效故障恢复后，旧值不能命中 |
| 回滚时释放令牌 | 保留原值 A，清理自己的令牌，原业务异常仍可识别 |
| 持续超时或直接 PUT 连续失败 | 单次清理调用最多尝试两次，返回失败，清理错误不能覆盖原始写入错误 |

[Lua 集成测试](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/integration/RedisLuaIntegrationTest.java)还在测试副本的失效脚本里插入 `error()`，位置恰好在 `DEL` 之后、`INCR` 之前。它先确认 Redis 已经删值而版本仍是 1，再确认补试推进到 2，最后用版本 1 回填，要求得到 `VERSION_CONFLICT`。这条用例验证了脚本中途报错可能留下部分操作的效果。

失效补试会带来成本。若第一次已经执行，第二次可能又推进版本、删除刚写入的新值，或者让期间开始的另一次更新发生冲突。测试也检查了这时其他写入者的令牌仍在。持续离线时，H2 的提交无法撤回，旧缓存可能仍在。故障用例明确执行补偿失效后再验证恢复。

### 四个 JVM 操作同一个键

[跨进程测试](experiments/CrossProcessProbe.java)让读进程先取到 A，再让 B、C 两个写进程依次登记。第四个进程在两次提交之间读取。两组实验的写进程都按提交的反序结束缓存操作。

| 提交顺序 | 完成缓存操作的顺序 | 中间读 | 旧读放行后 | 下一次回源及后续命中 |
| --- | --- | --- | --- | --- |
| B → C | C → B | B | 空 | C |
| C → B | B → C | C | 空 | B |

两个写入者重叠时，测试检查被拒原因和令牌身份，令牌总数必须沿 `0 → 1 → 2 → 1 → 0` 变化。它还要求最后恰好回源一次，下一次直接命中。提交通过原子替换文件模拟，SQL 事务由下面的测试验证。这个实验没有测试多节点故障转移，也不要求跨 JVM 只回源一次。

### 打乱真实事务的执行顺序

[随机时序测试](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/transaction/SeededConcurrencyTest.java)在同一 JVM 中安排三个读、两个提交更新、一个回滚更新和一个提交失效。每条时序拆成 18 步，线程在查询返回、执行 SQL、事务完成和缓存操作之间用闩锁交接。预期结果从输入区间推导，每步独立读取 Redis 值和写标记。测试同时核对 H2 状态、版本和最后一次健康读取。

默认种子为 `20260101`，跑 96 条随机时序和两个固定对照。用例失败时输出种子、编号、完整时序和已执行前缀。重放第 41 号时序可执行下面的命令。编号从 0 开始，两个固定对照仍会运行。

```sh
./scripts/test-with-redis.sh -Dtest=SeededConcurrencyTest \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dcache.seed=8675309 -Dcache.case=41 test
```

这组随机测试与 1,700 条枚举互补。后者完整枚举的是初始为空、一个读和一至两个成功写的简化模型。随机时序增加了真实事务、回滚和热缓存，但不能覆盖任意线程调度。

## 变异如何判定

| 编号 | 故意注入的错误 |
| --- | --- |
| C1、C2、C5 | 跳过读版本或写标记检查，或者把所有读回填都拒绝 |
| C3、C4、C6、C7 | 接受过期令牌、让显式 PUT 复用读快照、允许重叠更新发布、漏掉写冲突后的版本推进 |
| T1 至 T4 | 回滚误删、回滚遗留标记、错认事务事件阶段、异常退出漏做失效 |
| L1 | 等待者直接复用旧查询结果，跳过 Redis 重读 |
| R1、R2 | 手动刷新不执行加载，或回调取消仍在等待的本轮任务 |
| F1 至 F4 | 开始写失败后遗留令牌、禁用清理补试、失效漏增版本、清理异常覆盖原写入错误 |

只有指定方法、调用次数、预期失败次数和断言内容都符合才记为 `DETECTED`。例如 L1 的 5 次等待者测试都必须读到错误的 A 才证明它能稳定发现这个变异。F1 有两种故障，只有脚本已经执行才会留下令牌，预期两次里恰好一次失败。

测试仍通过时标记为 `MISSED`。源码定位失效、编译失败、超时、跳过或无关断言失败会标记为 `INCONCLUSIVE`。两者都会令验证命令失败。修改协议后需同步检查变异位置、对应测试及其预期原因。这里的分母只包含列出的定向变异，不能用来估算整个项目还剩多少缺陷。
