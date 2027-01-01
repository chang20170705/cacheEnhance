# Redis 里没有旧值，为什么用户还能读到旧值？

**CacheEnhance 一致性故障复盘与复现实验** · JetCache 2.7.7 · `redis.consistency`

我们给一个慢查询加了两条断言。第一条检查 Redis 有没有被旧值覆盖，第二条检查更新完成后才发出的请求读到了什么。第一条通过了，第二条失败了。

当时数据库已经是 B，Redis 里没有 A，后来的请求却拿到了 A。排查这次故障，得同时追踪三件事。

| 观察位置 | 需要回答的问题 | 只看这里会漏掉什么 |
| --- | --- | --- |
| 主库 | 事务最终提交了什么？ | 提交后缓存操作还可能失败 |
| Redis | 哪次调用有资格写这个物理键？ | 等待者可能直接从 JVM 内另一个任务取得结果 |
| 请求 | 这次读从哪里得到返回值？ | 一个先于更新开始的请求可以合法地晚返回 A |

这篇文档沿着实际调用链复盘。第一次接触项目，可以先读[图解文章](stale-fill-zh.md)。要核对各类注解的两两交错，见[并发时序推导](../backend/jetcache-redis-consistency-enhancer/docs/缓存一致性流程与并发时序证明.md)。

## 1. 把一个偶发错误固定下来

用一个主库、一台 Redis 和同一 JVM 中的两个读线程。写请求 W 把 A 改成 B 后执行失效。R1 和 R2 通过同一个启用了 `@CachePenetrationProtect` 的缓存实例查询。R2 要等 W 完成数据库提交和缓存失效以后才启动。

```mermaid
sequenceDiagram
    participant R1 as 先到的读 R1
    participant DB as 主库
    participant W as 写请求 W
    participant K as Redis
    participant R2 as 后到的读 R2
    R1->>K: 未命中，取快照 10，无活跃写
    R1->>DB: 查询
    DB-->>R1: A
    Note over R1: 测试在此等待，尚未回填
    W->>DB: 提交 B
    W->>K: 删除业务值，版本推进到 11
    R2->>K: 未命中
    Note over R2: 同键已有加载，等待 R1
    R1->>K: 用快照 10 尝试回填 A
    K-->>R1: 当前版本 11，拒绝
    R1-->>R2: 加载结束，只发送完成信号
    R2->>K: 重读，仍未命中
    R2->>K: 取得加载资格后再检查，快照 11
    R2->>DB: 重新查询
    DB-->>R2: B
    R2->>K: 按版本 11 回填 B
```

图中的 10 和 11 是示意版本。测试里的等待点用 `CountDownLatch` 控制，保证 R1 已经读完数据库，R2 确实进入等待后再放行 R1。线上只需发生一次线程切换或一次较慢的结果处理，就可能出现这样的交错。业务代码无需主动休眠。

原来的同键加载会把 R1 的结果交给 R2。即使 Redis 的 CAS 拒绝了 A，JVM 仍然持有那个 Java 对象。于是 R1 和 R2 都返回 A。事后再读一次却可能已经是 B，故障很容易从日志里消失。

我们用两种写法跑了同一个测试。

| R1 查到 A 以后发生的操作 | R2 开始时 | 修复前 R2 | 修复后 R2 |
| --- | --- | --- | --- |
| W 提交 B，正常失效 | 主库 B、缓存空 | 5 次都是 A | 5 次都是 B |
| W 提交并缓存 B，另一次写校验失败，按异常策略失效 | 主库 B、缓存空 | 5 次都是 A | 5 次都是 B |

[SharedLoadIntegrationTest](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/transaction/SharedLoadIntegrationTest.java) 还检查 R1 自己仍返回 A，R2 只回源一次，随后 R3 命中 B。把旧值从 Redis 拦下和让新请求拿到正确结果，需要分别断言。

### 为什么要重读两次

[LocalLoadCoordinator](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/core/LocalLoadCoordinator.java) 在每个底层缓存实例上按物理键的字节内容登记加载线程。登记项只包含线程和完成信号。[读代理](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/core/ConsistencyComputeIfAbsentCache.java) 负责查缓存、取快照和回填。

```text
第一次 GET 命中 → 返回
未命中 → 竞争本地加载资格
    已有加载线程 → 等待完成 → 重读 Redis
        命中 → 返回
        未命中 → 重新竞争
    取得资格 → 再次 GET
        命中 → 返回
        未命中 → 取新快照，查询主库，尝试回填，返回本次查询结果
    加载线程在 finally 中移除自己的登记并通知等待者
```

第一次重读防止拿到别人的过期查询结果。第二次检查处理另一个间隙。假设 T2 醒来时缓存还空，T3 抢先查库、回填、释放了资格。T2 此时也能取得资格，若不再检查就会多查一次库。

- 查询异常、业务拒绝回填、版本冲突或未缓存的 `null` 都会释放资格。仍未命中的等待者可能依次回源。
- 等待超时后最后一次读仍未命中，抛出 `CacheException`，原因为 `TimeoutException`。中断会保留线程的中断标记。这两条路径都不允许等待者替别人解锁。
- 同线程重入不能等待自己。事务内读取要防止未提交数据外泄，走事务内的私有加载路径。这两种情况不适用普通并发请求的合并结论。

## 2. 为什么 Redis 版本、写标记和提交结果都需要保留

看一个更隐蔽的顺序。初始版本 7，数据库为 A，缓存为空。W 开始更新，先把版本推进到 8。R 查询时看到的已经是 8，数据库却尚未提交，R 因此读到 A。接下来 W 提交 B，把 B 写入 Redis，沿用开始时取得的版本 8。

现在 R 带着 8 回来。**如果只比较版本，8 等于 8，A 就能覆盖 B。** 如果只在回填时看有没有活跃写，W 此时也已经退出了。

因此，`readSnapshot` 必须在同一次 Lua 执行中取得版本和活跃写入数。写入者用各自唯一的 `owner` 登记在有序集合中。读线程要记住的是取快照时是否有人在写。

| 写入相对读快照的位置 | 拒绝旧回填的依据 |
| --- | --- |
| 取快照时写入仍在进行，写标记有效 | Java 保存 `readDuringWrite`，本次查询即使拿到了值也跳过回填 |
| 取快照之后开始更新或执行失效 | Redis 版本改变，读侧 Lua 比较失败 |
| 写入与缓存收尾都在取快照前完成 | 若仍未命中，要求从能看到这次提交的主库查询 |

读侧 Lua 只接受仍存在且与快照相同的版本。比较与写值在同一个脚本内完成。快照时的写标记由 Java 判断，读回填成功不会增加版本。代码见 [Redis 脚本](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/redis/LettuceConsistencyRedisExecutor.java) 和 [操作服务](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/core/ConsistencyCacheOperationService.java)。

### 两个写请求的提交次序可以和登记次序相反

假设没有其他请求，版本与标记均有效。W1 先登记并准备写 B，W2 后登记并准备写 C。W2 却先提交。

| 动作 | 主库 | 版本 | 活跃写入 | 缓存动作 |
| --- | --- | ---: | --- | --- |
| W1 开始 | A | 8 | W1 | 记录开始时没有其他写 |
| W2 开始 | A | 9 | W1、W2 | 记住与 W1 重叠 |
| W2 提交 C 并收尾 | C | 10 | W1 | 因重叠而失效 |
| W1 提交 B 并收尾 | B | 11 | 空 | 预期 8 与实际 10 冲突，再次失效 |
| 新读从主库加载 | B | 11 | 空 | 回填 B |

选择最大登记版本会选到 C。此时应让缓存空着，交给下一次读取确定最终值。即使 W1 先收尾，W2 也必须记得登记时见过 W1，不能因当前集合只剩自己就推断自己的提交较晚。

### 同一线程内也会用错版本

下面的最小反例完全不需要线程切换。先把版本初始化为 10，再让 loader 主动写 B，最后返回此前已经查到的 A。

```java
cache.computeIfAbsent("k", key -> {
    cache.PUT(key, "B");
    return "A";
});
```

| 调用 | Java 将两次写都归入读回填时 | 修复后的 Redis 实测 |
| --- | --- | --- |
| 显式 `PUT(B)` | `READ_LOAD` 通过，版本仍为 10 | `DIRECT_PUT` 开始新写，版本升至 11，写入 B |
| 框架尝试回填 A | `READ_LOAD` 再次通过，最终为 A | `READ_LOAD` 预期 10，返回 `VERSION_CONFLICT`，保留 B |

两次脚本始终串行执行。问题出在 Java 把“正在执行 loader”当成“正在替 loader 回填”。[读上下文](../backend/jetcache-enhancer-core/src/main/java/com/qingteng/cacheenhance/jetcache/core/ReadLoadContext.java) 现在记录是否还在执行用户代码。只有框架回填能使用原查询的快照。参见[显式写回归实验](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/integration/ExplicitPutVersionTest.java)。

注意三种冲突处理的区别。旧查询冲突时跳过回填。主动 `DIRECT_PUT` 冲突时放弃本次写，保留已有值。`@CacheUpdate` 可能已经修改主库，冲突时要失效并推进版本。调用方仍然负责主动写入的数据是否可信。

## 3. 缓存切面包住事务切面，为什么还要观察事务结果？

建议将 `@EnableMethodCache(order = 0)` 放在外层，将 `@EnableTransactionManagement(order = 100)` 放在内层。这样可以在业务执行前登记写操作。可是方法返回 B 时事务可能因为 `setRollbackOnly()` 回滚，方法抛出受检异常时事务也可能已经提交。方法的返回值和异常无法单独回答这次事务的结果。

[事务拦截器](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/autoconfigure/CacheTransactionInterceptor.java) 在 Spring 已决定事务传播方式、业务方法尚未执行时，让[本次写调用](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/context/CacheWriteTransaction.java)登记完成回调。这样能区分本次事务、尚未结束的外层事务和已完成的独立事务。

以下只考虑增强区域、键可定位、条件成立且 Redis 操作成功的情况。表中的“失效”都包含删除业务值和推进版本，即使当时缓存已经为空。

| 业务结果与事务状态 | `@CacheUpdate` | `@CacheInvalidate` |
| --- | --- | --- |
| 正常返回，事务已提交 | 用原版本和 owner 尝试发布，冲突时失效 | 失效 |
| 正常返回，事务确认回滚 | 不发布，清理写标记，版本不回退 | 跳过删除 |
| 异常退出，事务确认回滚 | 不发布，清理写标记 | 仍尝试失效，传播原异常 |
| 已提交，受检异常或提交后的回调异常导致正常收尾中断 | 对未完成更新的原键执行失效 | 仍尝试失效，传播原异常 |
| 方法加入了仍在进行的外层事务 | 不发布候选值，提交或结果未知时失效，回滚清理标记 | 正常返回时提交或结果未知才失效，异常退出时等待事务完成后失效 |

**为什么异常失效也要等外层事务？** 假设外层插入一行后捕获了异常。若立即删除并把版本从 7 推到 8，另一个读请求会取得 8，在外层提交前查到 0 行。即便外层随后提交，这个读取仍可能用 8 成功回填 0。把失效安排在事务结束后，已经回填的 0 会被删除，仍在途的 0 会因为版本改变而被拒绝。

若 `REQUIRES_NEW` 独立提交后恢复了外层事务，还需要立即失效一次，外层回滚不会撤销这次独立提交。异常失效要求能用稳定入参求出键和条件。依赖 `#result` 的异常路径拿不到返回值。若业务在方法内部自行开启并结束 `TransactionTemplate` 后静默回滚，外层代理也无法凭返回值还原结果。

详见[事务回归测试](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/transaction/TransactionReviewTest.java)和[异常失效测试](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/transaction/InvalidateFailureAnnotationTest.java)。

## 4. CAS 成功，仍可能写给了另一个用户

还有一类故障与时间顺序无关。假设 `@CacheUpdate(multi = true)` 在进入方法前登记了两个用户，入参是一个可变数组。方法完成后，数据库中 41 对应 B，42 对应 C，返回值也按这个顺序排列。但方法中某段逻辑把原数组调换了位置。

| 阶段 | 第一个元素 | 第二个元素 |
| --- | --- | --- |
| 方法执行前的键 | 41 | 42 |
| 方法返回时重新求值的键 | 42 | 41 |
| 方法返回值 | B | C |
| 直接按位置配对的结果 | 42 得到 B | 41 得到 C |

对比键的集合会通过，逐键检查版本也可能通过，因为两个键都有合法的写上下文。等到 `PUT_ALL` 收到 Map，原始配对顺序已经丢失。

因此，[操作服务的 `checkBatchKeys`](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/core/ConsistencyCacheOperationService.java) 在组成 Map 之前逐个比较物理键。检测到重排时放弃这批候选值，提交后按原键失效。测试分别验证了重排、结果过短以及键顺序稳定的路径。正常的批量调用仍能留下 B 和 C。业务方也要保证返回值的顺序正确，组件无法仅凭两个字符串推断它们属于谁。

### 两个不同的业务键还可能共用一个版本键

Redis Cluster 要求一次 Lua 涉及的键位于同一个槽。旧规则给普通键套一层花括号，遇到已有哈希标签的键则直接加前缀。这会把 `x` 和 `{x}` 都映射到 `__jc_ver__:{x}`。偶然拥有同一个槽没问题，共用同一份版本和写标记就会导致两个业务键互相干扰。

[VersionKeyGenerator](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/core/VersionKeyGenerator.java) 同时保证两个属性。

1. **同槽。** 常规键沿用原格式。`user:{}` 的空标签无效，直接用花括号包裹还会被内层的右括号提前截断。对这类键，先算业务键的槽，再选取落在相同槽的独立标签，并保留原始键字节。
2. **独立。** 对 `{x}` 这样的整键标签使用转义表示，保留 `x` 的旧格式。版本、写标记、刷新锁及刷新时间戳使用互不重叠的前缀。业务键也不能占用这些前缀。

键的存活时间同样重要。例如，一个两小时有效的缓存值，遇到一次短 TTL 更新后该事务回滚。旧值继续存活，此时不能因为短写曾经登记就缩短版本的有效期。读快照和写开始会保留已有的较长或永久版本期限。对应的[元数据隔离实验](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/integration/RedisMetadataIsolationTest.java)检查了实际 Redis TTL。

## 5. 在多个 JVM 上复现

准备 JDK 17、Maven、Python 3.8 或以上和本地 Docker。在仓库根目录运行 `python3 scripts/verify.py`，脚本会拒绝缺失、过期、空白或含跳过项的测试报告。若需要单步定位问题，可以分别运行下面三条命令。第一步在临时 Redis 上跑完整测试并编译实验依赖，第二步比对每条时序，第三步在启用集群模式的单节点 Redis 上验证独立的读写进程。

```sh
./scripts/test-with-redis.sh -Dmaven.compiler.release=8 clean verify
python3 docs/experiments/cache_fill_model.py \
  backend/jetcache-redis-consistency-enhancer/target/schedule-audit.csv
python3 docs/experiments/run-cross-jvm.py
```

[启动脚本](experiments/run-cross-jvm.py) 会读取本次构建的 Surefire 类路径，将实验编译到临时目录。Redis 只绑定本机回环地址的随机端口。两个 JVM 会校验同一 Redis 进程的运行标识。环境与清理逻辑见脚本，测试断言见 [CrossProcessProbe.java](experiments/CrossProcessProbe.java)。

**实验一，另一个进程能否阻止旧回填？** 读进程让六个键各有一个尚未完成的旧请求。写进程依次写入 B、验证 B、执行失效后退出。读进程再为每个键启动一个等待者，确认它们都在等旧加载，才放行旧请求。这里用可控的 loader 提供 A 和 B，验证跨进程的 Redis 版本和进程内的等待逻辑。真实 SQL 和事务在前面的 Spring、H2 测试中单独验证。

**对照实验，单独删除能否阻止旧回填？** 先写 B 再删除会推进两次版本。仅凭上面的结果，无法识别“写入正常推进版本，但删除退化成普通 DEL”的错误。因此第二轮保留相同的六个物理键，给每个键的值加上键名，并逐键统计回源次数。

| 写进程的操作 | 键 | 等待者的预期结果 |
| --- | --- | --- |
| 只删除，开始时缓存为空 | `x`、`user:{42}` | 旧回填被拒绝，各重新加载一次 B |
| 只写 B | `user:{}` | R1 尚未结束时 R2 已命中 B，零次回源 |
| 无操作 | `{x}`、`user:a}b`、`~t{x}` | R1 正常回填 A，R2 命中 A，零次回源 |

`x` 与 `{x}` 落在同一个槽。只改前者，能查出两者意外共用版本键的问题。若两个键都做相同的写入，错误可能被掩盖。

**实验二，同进程会回源多少次？** 每轮换一个空键，让 24 个线程同时读它。loader 返回可缓存值，期间无写入和失效。每一轮都断言实际加载次数恰好增加 1，共跑 40 轮。

**实验三，两个写事务交错，谁能留下值？** 四个进程共用 `race:{shared}`。第一个读进程先取到 A，B 和 C 两个写进程依次登记。分别让 B、C 先提交，第二个读进程在两次提交之间回源，两个写进程最后以提交的反序结束缓存操作。提交以原子替换文件模拟，实验还会检查每个写标记的身份，以及写入失败的具体原因。重叠写入让两个候选值都失去发布资格。此时 Redis 必须为空，且下一次回源要能恢复正确值。

本次运行的关键输出如下。

```text
Model and Redis histories agree: 1700
PROBE Writer JVM published B then invalidated all six keys
PROBE Reader JVM 6/6: R1=A, R2=B, Redis=B, one reload per key
PROBE Controls 6/6: REMOVE-only=2, PUT-only=1, untouched=3
PROBE 4 JVMs key=race:{shared} begin=BC commit=BC finish=CB owners=0/1/2/1/0 R1=A R2=B staleFill=miss reloads=1 truth=hit=C
PROBE 4 JVMs key=race:{shared} begin=BC commit=CB finish=BC owners=0/1/2/1/0 R1=A R2=C staleFill=miss reloads=1 truth=hit=B
PROBE 40 waves x 24 requests, 40 actual loads
```

| 实验 | 能支持的结论 | 尚未覆盖 |
| --- | --- | --- |
| [1,700 组时序](experiments/cache_fill_model.py) | 单键、初始为空、一次读与一至两次成功写的枚举中，最终缓存为空或与主库一致，写标记清零 | 任意数量请求、故障、淘汰、进程崩溃 |
| 两个 JVM，六种物理键 | 另一个进程的失效能拦住旧回填。普通键、标签键和特殊括号键在集群模式下均能执行脚本 | 多节点故障转移、迁槽和网络分区 |
| 四个 JVM、两个提交顺序 | 写标记从 0 增至 2 再归零，旧读与中间读均未污染缓存，最后各回源一次 | 此处使用文件模拟提交，Spring/H2 事务由另一组测试验证 |
| 同一缓存实例中的 960 次读取 | 本次无冲突、可缓存的场景中只调用了 40 次 loader | 跨进程只查一次库、持续失效时的回源上限、线上吞吐量 |

要验证测试是否有识别错误的能力，还可以观察 Python 模型的对照组。只关闭读版本检查，一读两写的 1,680 种排列中有 88 种留下旧值。只关闭读快照的活跃写检查，一读一写的 20 种排列中有 1 种留下旧值。这些是模型反例，实验脚本不会关闭生产代码的保护。

### 怎样避免测试自己把故障修好

- 验证自动刷新时，先检查加载计数和不带 loader 的 `GET`。如果先调业务查询，测试本身可能补回漏掉的缓存值。
- 验证事务回滚时，使用独立连接检查真实 H2 状态，直接读共享缓存和 Redis 写标记。下一次业务读取可能掩盖误删，也看不出残留的写标记。
- 验证并发时序时，测试在前一步 Redis 命令返回后才放行下一步。枚举器根据读写区间是否重叠，检查每次读写结果和最终版本。强制所有回填都失败也不能通过。数据库寄存器、真实 Spring 事务与 Redis 的测试范围各不相同。

还可以运行 `python3 scripts/verify.py --mutations`，对临时副本执行有针对性的错误注入。有关脚本执行到一半报错、失效重试和 18 个变异的判定规则，见[验证与复现指南](verification-zh.md)。

## 6. 接入前先核对这四件事

- **读写路径。** 通过增强 CacheManager 或 `ConsistencyRedisCacheBuilder.buildCache()` 使用读代理。所有写路径要遵守协议。主从延迟、直接写 Redis、`putIfAbsent` 和跨键原子性均超出这里的保证。
- **版本和标记的寿命。** 写标记超时应覆盖最长写操作，版本需要覆盖最长在途调用。版本键丢失会拒绝当前 CAS，但如果它被重建为同一个数字，就无法仅凭版本识别旧快照。
- **回源预算。** 统计每个热点键的失效频率、加载耗时、回源次数和超时数。校验失败也会触发异常失效，尽量先校验再调用带注解的写方法。是否缓存空值由业务决定。
- **发布和补偿。** 涉及特殊键时，排空旧版读写和刷新任务再统一升级。主库提交到缓存收尾之间仍有时间差，原本命中的读可能返回旧值。若进程在这段时间退出，需要额外的可靠补偿。详见[升级说明](../backend/jetcache-redis-consistency-enhancer/README.md#升级注意事项)。

遇到旧值时，先记下对应的物理键、事务完成状态、读快照、写入模式、CAS 结果和后到请求的取值来源。最有用的复现往往只需要一个键、一次写和两次读。

[返回图解文章](stale-fill-zh.md) · [接入指南](../README_zh.md) · [GitHub 项目](https://github.com/chang20170705/cacheEnhance)
