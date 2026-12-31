# Redis 明明已经写入了新值，为什么下一次查询又读到了旧值？

![旧值 A 走了更长的路径，新值 B 已经进入缓存](images/cache-race.png)

我们在一个 Spring Boot 测试里，特意让一条查询停了下来。

它已经从数据库查到了 A，只差把结果写进 Redis。这时，另一个线程把同一条数据改成 B，提交事务，更新缓存。我们分别检查了数据库和 Redis，两边都是 B。

然后放行那条查询。

**它返回了 A。紧接着，我们发起一次全新的查询，居然又拿到了 A。**

第一次读到 A 很好解释，查询开始得早。第二次就麻烦了。写请求早已成功，数据库也没回滚，为什么一个已经结束的写操作，会被一条查询“改回去”？

如果你碰到的是另一种现象，Redis 已经没有 A，用户却依然读到了 A，可以直接看[故障复盘与双 JVM 实验](consistency-postmortem-zh.md)。

## 一条读请求，最后还有一次写

拿商品标题举例。运营把“夏季限定”改成“全年供应”，商家后台提示保存成功。假如一个早先发出的详情页请求稍晚才完成，平台就可能继续向下一批访客展示“夏季限定”。

读接口里没有更新数据库的代码。但在 Cache Aside 模式下，缓存没命中，读请求还要负责把查询结果写回缓存。这个动作叫**回填**。

![慢读取得 A，写请求提交并缓存 B，慢读随后把 A 写回，下一次读取命中 A](images/stale-fill.png)

把第三步单独拿出来看，Redis 收到的是一次合法写入。A 和 B 都代表合法的商品标题，Redis 看不出哪一个来自更早的数据库快照。只要回填无条件覆盖，最后到达的旧值就会赢。

有人会想到，更新数据库之后只删缓存，行不行？

把图中第二步改成删除，再看第三步。缓存现在空了，慢查询照样可以把 A 填进去。把 TTL 缩短到 30 秒，能缩短旧值的存活时间。再延迟删一次，能清理一部分已经落下的旧值。但只要有请求比第二次删除更晚返回，这个顺序依然成立。

更直接的办法，是在真正写回之前回答一个问题。

> 从我开始查数据库到现在，这个结果还适合放进共享缓存吗？

## Facebook、Redis 和 AWS 分别怎么处理

### Facebook 给回填发一张会失效的凭证

Facebook 在 NSDI 2013 的论文 [《Scaling Memcache at Facebook》第 3.2.1 节](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf#page=4)里把这类问题称为 *stale set*。

缓存未命中时，Memcached 可以给客户端一枚与这个键绑定的租约令牌。客户端查完数据库，带着令牌回来写。假如这期间服务器收到了这个键的删除请求，原来的令牌就失效了。旧请求即使最后抵达，服务器也可以拒收它的结果。

这让删除操作多了一层作用。它既能删掉已经存在的旧值，也能阻止某些还在路上的旧值重新出现。

### Redis 客户端缓存也会遇到类似的先后顺序

[Redis 官方文档中的竞态示例](https://redis.io/docs/latest/develop/reference/client-side-caching/#avoiding-race-conditions)发生在另一段链路。应用向 Redis 发出 GET，准备把响应存入进程内缓存。当查询响应和失效通知走不同的连接时，失效通知可能先到，旧响应稍后才到。

文档给出了一种很轻的办法。发送 GET 之前，先在本地留一个占位符。如果失效通知先到，就把占位符删掉。等响应回来，发现占位符已经不在，就放弃这次回填。

这里保护的是 Redis 到进程内缓存。我们要处理的是数据库到 Redis。两者有一个共同点，**失效需要对尚未完成的读取产生影响。**

### AWS 干脆让部分读取绕过缓存

[Amazon DynamoDB Accelerator 的一致性文档](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DAX.consistency.html)描述了另一种选择。经过 DAX 的写入会先得到 DynamoDB 的确认，再更新主节点上的条目缓存，其他节点异步同步。对于要求强一致的读取，DAX 会把请求交给 DynamoDB，并且不缓存这次结果。

这给应用开发者一个实用的判断标准。如果一次查询必须以数据库当下的权威状态为准，先考虑直接查主库。比如展示商品页可以用缓存，结算时核对成交价应走业务认可的权威路径。

## 回到 Java 项目，能不能保留原来的 JetCache 注解？

我们希望开发者从方法上的注解就能看懂读写关系。下面用简化的商品服务举例。

```java
@Cached(name = "product:", key = "#id", expire = 60)
public Product find(long id) {
    return repository.findById(id);
}

@Transactional
@CacheUpdate(name = "product:", key = "#id", value = "#result")
public Product rename(long id, String title) {
    repository.rename(id, title);
    return repository.findById(id);
}
```

这里假设更新方法能返回可信的新状态。如果方法只返回一个成功标志，应该用 `@CacheInvalidate`，让下次读取重新查询。

在 **CacheEnhance** 里，我们给 JetCache 2.7.7 增加了远程缓存类型 `redis.consistency`。业务方法仍用原来的注解。下面把注解拿掉，看看读写双方究竟做了什么。

## 先定一个能被反例推翻的目标

讨论一个商品键 K。主库已提交的值记作 D，Redis 里的业务值记作 V。等参与竞争的请求都完成，假设它们读的是可信主库，所有写都经过协议，且缓存收尾成功，我们希望满足两个条件。

```text
V 为空，或者 V 等于 D
本次竞争留下的写标记数为 0
```

允许缓存为空，是一个有成本的选择。缓存里没有值，下一次读会多访问一次数据库。缓存里留着旧值，接下来的读可能一直命中错误答案。因此还要加一条对照，只有一次正常写且没有冲突时，应该能把新值留下来。否则，一个永远删除缓存的实现也能轻松通过第一条检查。

这个目标约束的是**操作结束后的 Redis 状态**。提交到 Redis 收尾之间能否命中旧值、另一个 JVM 请求最终拿到了什么，还要另测。后面会看到，这个区别确实影响结果。

### 一个业务键，三份 Redis 状态

假设 K 的最终物理键为 `product:42`。采用默认前缀时，Redis 中可能出现下面三项。

```text
product:42                  → A      业务值（图中省略序列化封装）
__jc_ver__:{product:42}     → 7      缓存协议版本 E
__jc_writing__:{product:42} → ZSET   活跃写操作集合 W
```

集合的每个成员是一次写入独有的 owner，分数取自 Redis 服务器时间。写操作结束时只移除自己的成员。若只用布尔标记，W1 和 W2 同时写，W1 先退出就可能把 W2 仍在写的事实抹掉。用集合还可以在下一次访问时逐个清理超时成员。

版本号 E 记录缓存协议发生了变化。写事务还没提交，它就可能递增。两个写的版本大小也无法告诉我们数据库最终的提交顺序。

### 第一步，读请求在查库之前拿快照

正常命中只返回已有值。未命中时，读请求调用 [readSnapshot 脚本](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/redis/LettuceConsistencyRedisExecutor.java#L47-L58)，在同一次 Lua 调用里清理超时标记，读出版本和活跃写入数。它只需记住 `(e, busy)`，其中 `busy` 表示取快照的那一刻有没有人在写。

下面是按实际分支简化的伪代码。每个 atomic 块对应一次 Redis 原子操作，数据库访问在块外。

```text
read(K):
    如果缓存命中，返回已有值
    (e, busy) = atomic readSnapshot(K)
    x = 从主库读取 K
    如果快照有效且 busy 为假:
        atomic:
            如果版本键仍存在，并且 E == e:
                写 V = x，刷新相应 TTL
    返回 x
```

注意最后一行。即使 Redis 拒绝回填，最先发起的请求仍能得到自己当时读到的 x。查询成功与获准共享查询结果是两件事。

![两种读写交错。写之前的读由版本变化拦截，写期间的读由初始写标记拦截](images/two-guards.png)

**读 1 先于写入开始。** 它取得版本 7，读到 A。写请求随后把版本推进到 8，提交并缓存 B。读 1 返回时，写标记可能早已清掉，但 7 与 8 不相等，回填失败。只在回填时查看“现在有没有人写”，就漏掉了这种情况。

**读 2 开始时，写入已经在进行。** 写方已经把版本推进到 8，数据库里却还没提交 B。读 2 拿到版本 8，查出 A，等到要回填，版本仍然是 8。此时单比版本会放行。快照里的 `busy=true` 记下了读 2 开始时观察到的重叠，Java 层直接跳过回填。

为什么版本和标记必须一起读取？试着把操作拆成两条命令。读取方先看到没有人在写，写入方马上登记 owner 并把版本推进到 8，读取方再取版本 8。于是它拼出一份 `(8, false)` 的快照，在写事务提交前查到了 A。这两条 Redis 命令各自都正确，组合起来却授权了一次错误回填。

同理，[版本检查和缓存写入](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/redis/LettuceConsistencyRedisExecutor.java#L94-L101)也要放在同一段 Lua 里，否则写方可能在比较通过与 SET 之间插入一次新更新。这就是这里的 CAS，即比较通过才写入。

### 第二步，写入从业务方法执行之前开始

普通的同步 `@CacheUpdate` 会先登记自己，随后执行业务。下面先假定事务明确提交、方法成功返回，并且此时没有尚未结束的外层事务。

```text
beginWrite(K, owner):
    atomic:
        清理 W 中过期的成员
        overlap = W 非空
        e = INCR E
        将 owner 加入 W
        返回 (e, overlap)

finishUpdate(K, owner, e, overlap, value):
    atomic:
        清理过期成员
        owned = 从 W 移除 owner 时确实删到了它
        如果没有 overlap，且 owned，且 E == e:
            写 V = value，刷新相应 TTL
        否则:
            删除 V，递增 E
```

这里把两条实现路径合并画在一起。若开始时已经看见其他写入，Java 直接选用失效脚本。否则进入 [写侧 CAS](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/redis/LettuceConsistencyRedisExecutor.java#L103-L121)，使用 ZREM 的返回值检查这个 owner 是否仍有效。正常成功只在开始时推进一次版本。

写标记已经超时，为什么不能简单返回失败？假设写入方登记版本 8 后停顿，标记超时。读请求看到 `(8, false)`，在数据库提交之前读出 A。如果写方提交 B 后只删除缓存，读请求仍能带着 8 回来填 A。**失效时再次递增版本**，才能让这张快照失效。对于 `@CacheInvalidate`，删除业务值和推进版本同样需要原子执行。

这套推理依赖版本号在请求存活期间不会重复出现。如果版本键丢失，当前 CAS 拒绝发布。若它丢失又被重建为恰好相同的数字，单凭版本号便分辨不出两段历史。安排 TTL 时要覆盖最长在途调用，并考虑 Redis 淘汰策略。

## 让两种配置跑同一个实验

我们在同一个 Spring Boot 测试里配置了两个缓存区域，分别使用 JetCache 的 `redis.lettuce` 和增强后的 `redis.consistency`。两组使用相同的 H2 数据库和 Redis 单实例，各用独立的键，按相同顺序执行读写。

测试在查询取出 A 后暂停，启动另一个线程提交 B。等到数据库和 Redis 都确认是 B，才让原查询继续。整个过程不靠猜测线程要睡多少毫秒。

![实测对比。原生配置的下一次查询得到 A，增强配置得到 B，两边原来的慢查询都返回 A](images/comparison.png)

两边的慢请求都返回了 A。区别在于，**后来的新请求要不要继续为那一次慢查询买单。**

想亲自验证，在包含 `0.2.0-SNAPSHOT` 实验的源码目录准备好 JDK 17、Maven 和 Docker，执行下面的命令。脚本会启动一次性的 Redis，结束后自行清理。

```sh
./scripts/test-with-redis.sh \
  '-Dtest=TransactionReviewTest#compareStaleFill' \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

这是本次实验实际打印的两行结果。

```text
redis.lettuce | slow read=A | DB=B | Redis=A | next read=A
redis.consistency | slow read=A | DB=B | Redis=B | next read=B
```

这组实验只回答了一个确定的并发顺序会产生什么结果。它没有测量线上发生概率，也没有比较吞吐量或延迟。换一个 JetCache 版本、缓存策略或事务拦截顺序，都值得重新跑一遍。

## 两个写请求反序提交，为什么宁可再查一次库？

假设商品标题起初是 A。W1 进入代理，拿到版本 8，准备写 B，却在执行 SQL 前停了下来。W2 后进入，拿到版本 9，先把 C 提交到了数据库。最后 W1 才执行 SQL，提交 B。

![W1 先开始、W2 先提交，两个写请求分别触发失效，版本从 7 变为 11，下一次读回填 B](images/reverse-commit.png)

如果只选版本更大的写，胜出的是 9 对应的 C。可数据库最后提交的是 B。

再按代码走一次。W2 登记时看到 W1，所以它提交后会删除旧缓存，版本从 9 增加到 10，同时只移除 W2。W1 回来时，自己的预期版本是 8，Redis 当前已经是 10，它也只能失效，版本推进到 11。两次写操作都完成时，缓存为空。下一次请求查主库，拿到 B，才把它填进版本 11。

这里还有一个实现细节。Java 必须保留“当初看到其他写入”这件事。假如只在收尾时检查 W，另一个写入可能早已退出。组件在 [写操作上下文](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/context/VersionContext.java) 中保存 owner 和重叠信息，在 [操作服务](../backend/jetcache-redis-consistency-enhancer/src/main/java/com/qingteng/cacheenhance/jetcache/consistency/core/ConsistencyCacheOperationService.java#L530-L554) 里决定用哪条脚本。

## 试着删掉一道保护，看看测试能不能发现

一条精心安排的用例能复现故障，但它很容易恰好绕开某个错误。为了检查算法，我们把每个请求压缩成三个有序事件。

```text
读请求      r 读缓存并取快照   s 读数据库   t 尝试回填
写请求 W1   b 登记版本与标记   B 提交 B     u 更新或失效
写请求 W2   c 登记版本与标记   C 提交 C     v 更新或失效
```

如果 r 就命中缓存，后面的 s 和 t 只占一个位置，不再执行查询或回填。我们保留每个请求内部的先后顺序，只改变不同请求之间的交错。

一读一写，六个位置里选三个放读事件，有 `6! / (3! × 3!) = 20` 种顺序。再加一名写入者，变为 `9! / (3! × 3! × 3!) = 1,680` 种。这里数的是事件排列，多个排列可能经过相同状态。

我们做了两次独立计算。第一份用 Python 模拟上述状态变化。第二份让三个独立的工作线程按指定顺序调用 Java 操作服务和真实 Redis Lua，数据库用一个只暴露最后已提交值的内存变量表示。每个顺序结束后，逐项核对数据库值、Redis 值和剩余写标记数。

```text
                     缓存与主库一致    缓存为空    留下旧值    残留写标记
一读一写      20            20            0           0           0
一读两写   1,680           186        1,494           0           0
```

两个实现对 1,700 组结果逐条一致。第二行有大量空值，因为这个实验把两个更新刻意安排在同一键上，并枚举了大量写入重叠的情况。这些数字不能预测生产环境的缓存命中率。

接下来只改 Python 模型中的读回填条件，写入端和事件顺序保持不变。

![一读一写的二十种顺序中，完整检查留下零个旧值，拿掉写标记、版本检查、同时拿掉两者分别留下 1、2、3 个](images/guard-controls.png)

最值得自己拿纸推一遍的是 `brsBut`。按上表读，先登记写入 b，再取读快照 r、查到 A，接着 B 提交、u 把 B 写进 Redis，最后 t 拿 A 回填。拿掉 busy 检查后，这是 20 种排列中唯一能击穿版本比较的顺序。

还有一个容易误导人的结果。**只跑一读两写的 1,680 种排列，即使从模型里删掉读侧的 busy 检查，旧值残留仍是零。** 两次写入若重叠，冲突收尾会推进版本。若写入分开，第二次写开始时缓存又可能已经命中。单写时暴露的问题，在这组更大的实验中被遮住了。

因此我们同时保留小场景、正常对照和故意拆掉保护的对照。它们分别回答“会不会失败”“正常时能不能保留新值”和“测试能否发现算法退化”。

### 在本地复核每一条顺序

只看模型时，在项目根目录运行下面的命令即可，无需 Redis。

```sh
python3 docs/experiments/cache_fill_model.py
```

验证 Redis 实现时，使用包含配套测试的源码，运行下面两条命令。第一条生成逐条记录，第二条将模型结果与记录比较。

```sh
./scripts/test-with-redis.sh -Dtest=ScheduleAuditTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
python3 docs/experiments/cache_fill_model.py \
  backend/jetcache-redis-consistency-enhancer/target/schedule-audit.csv
```

上面的 1,700 种排列有明确上限。它们只覆盖初始缓存为空、一个读请求、一到两个成功提交的写请求、版本与标记正常存活的情况。事务代理、共享加载、故障重试和进程退出都没有被这组枚举覆盖。

## 算法通过了，为什么应用仍可能读错？

我们以提交 `0bb0d86` 为基线，在 Spring 事务代理、H2 和 JetCache 上分别复现事务和同键加载的问题，再用相同的时序验证修复。

### 第一种，方法正常返回，数据库却回滚了

测试里，缓存切面的顺序是 0，事务切面是 100。写方法自己开启事务。缓存切面先进入，等事务切面退出后才处理返回值。通常，事务切面在提交后返回结果，遇到触发回滚的异常则回滚并向外抛出。这个顺序能保证事务已经结束，但外层切面如何知道事务是怎样结束的？

我们让更新方法在事务里把 A 改为 B，调用 `setRollbackOnly()`，随后正常返回 B。Spring 回滚了这次写入，外层的 `@CacheUpdate` 却收到了 B。实测数据库是 A，Redis 是 B。版本和 owner 都匹配，CAS 无从判断 B 从未提交。作为对照，若让写方法抛出触发回滚的运行时异常，原缓存就会保留。

修复后，组件在 Spring 事务实际生效时登记完成回调，记录这次写操作是提交还是回滚。我们用同一个 `setRollbackOnly()` 用例复测，数据库和 Redis 都保留了 A。

**如果写操作只需要让缓存失效，事情就简单些。** 我们把某个主键对应的行数 0 缓存在 Redis，然后执行 `INSERT`。下面四次调用都向外抛出异常。我们记录了 Spring 报告的事务状态、表中匹配的行数，以及下一个请求实际读到的值。

| 出错位置 | 事务结果 | 数据库行数 | 原实现的下次查询 | 异常也失效后的下次查询 |
| --- | --- | ---: | ---: | ---: |
| 再次插入相同主键 | 回滚 | 0 | 0 | 0 |
| 插入成功，随后抛出 `IOException` | 提交 | 1 | 0 | 1 |
| 同样抛出 `IOException`，配置 `rollbackFor = Exception.class` | 回滚 | 0 | 0 | 0 |
| `afterCommit()` 回调抛出运行时异常 | 已提交 | 1 | 0 | 1 |

第二行的 SQL 执行成功了。按 [Spring 默认规则](https://docs.spring.io/spring-framework/docs/5.3.23/javadoc-api/org/springframework/transaction/annotation/Transactional.html)，事务切面先提交，再把这个受检异常传给缓存切面。第四行抛错时提交已经完成。原先 JetCache 只在正常返回后删除缓存，因此两次都留下了 0。

这给了我们一个更简单的处理办法。只要能用入参确定要失效的键，而且条件成立，增强切面在异常退出时也执行同一段 Lua，删除缓存并推进版本，然后把原异常继续往外抛。回滚时删掉正确的 0，代价是下次需要回源。提交时删掉过期的 0，下次就能读到 1。

为什么还要看事务是否结束？假设方法加入了外层事务，外层捕获了异常并准备继续提交。如果只在抛错当场删除一次，就可能出现下面的时序。

```text
外层写事务                 另一个读请求                Redis
插入一行，暂未提交                                    数量 0，版本 7
捕获异常，提前删除一次                                空，版本 8
                           未命中，拿到版本 8
                           查库仍然是 0，回填成功     数量 0，版本 8
提交，数据库变为 1                                    数量 0，版本 8
```

读请求拿到的是删除**之后**的版本，CAS 没有理由拒绝这次回填。因此，遇到仍活跃的外层事务，我们登记完成回调，等它结束后再删除并推进版本。读请求若已经回填，旧值会被删掉。若还在路上，回来时版本已经变了。

这个处理只适用于 `@CacheInvalidate` 能确定目标键的场景。对 `@CacheUpdate`，若已提交却没有执行最终写入，组件会按原键失效。具体边界见[写方法的事务约定](../backend/jetcache-redis-consistency-enhancer/README.md#写方法的事务约定)和[事务回归用例](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/transaction/TransactionReviewTest.java)。

### 第二种，Redis 没有旧值，新请求仍然拿到了旧结果

我们用单个 H2 数据库和真实 Redis 做了一组对照。所有读取都走同一个数据库，两个读请求在同一 JVM 内执行。

1. R1 缓存未命中，从数据库取出 A，暂停在返回前。
2. 写请求提交 B，通过 `@CacheUpdate` 写入 B。此时直接检查数据库和 Redis，两边都是 B。
3. 另一个标有 `@CacheInvalidate` 的请求在校验时抛错，连 SQL 都没有执行。事务回滚。启用异常失效后，刚才写入的 B 被删掉。
4. 这时才启动 R2。等 R2 已经返回或确认它正在等待同键加载，再放行 R1。

| 同键防击穿 | 校验失败时删除 | R2 到达时 Redis | R2 实际收到 | R2 结束后 Redis | 再查一次 |
| --- | --- | --- | --- | --- | --- |
| 开 | 否，原实现 | B | B | B | B |
| 开 | 是 | 空 | **A** | 空 | B |
| 关 | 是 | 空 | B | B | B |

这张表记录的是修复防击穿之前的行为。每组固定相同时序重复五次，结果一致。这不能推算线上概率。省略第 3 步时，开启防击穿的两版也都直接读到 B。

第二行发生了什么？JetCache 2.7.7 的 `AbstractCache.synchronizedLoad` 允许同键等待者复用先前线程的加载结果。R1 带着旧版本回填时，Lua 拒绝了 A。R2 却能直接收到 R1 的 A，整个过程无需从 Redis 取出旧值。

**修复的关键在于等待者醒来后从哪里取值。** 在增强缓存里，每个正在加载的物理键只有一份完成信号，信号里没有业务数据。等待线程醒来后先重读 Redis。若仍未命中，就重新竞争本地加载资格。拿到资格的线程还会再查一次缓存，防止它竞争期间已有其他线程完成回填。

```text
R1 查到 A，暂未返回
W  提交 B，删除缓存并推进版本
R2 未命中，等待 R1 完成
R1 回填 A 被拒绝，返回自己的 A，释放加载资格
R2 醒来重读 Redis，仍未命中，重新取得资格并查到 B
R3 命中 B
```

我们用同一份[并发回归测试](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/transaction/SharedLoadIntegrationTest.java)分别验证正常失效和异常失效。两种时序各重复五次。修复前，10 次 R2 都收到 A。修复后，10 次 R2 都查到 B，Redis 最终也都是 B。

### 两次原子操作为什么都能通过版本校验？

另一个实验让读线程记录版本 10，在 loader 内显式调用 `cache.PUT(key, "B")`，随后返回先前查到的 A。下面是[真实 Redis 用例](../backend/jetcache-redis-consistency-enhancer/src/test/java/com/qingteng/cacheenhance/jetcache/consistency/integration/ExplicitPutVersionTest.java)记录的结果。

| 实现 | 写入 B 的分支 | 旧 A 回填时的比较 | Redis 最终值 |
| --- | --- | --- | --- |
| 修复前 | 误当成读回填，版本仍为 10 | 10 等于 10，成功 | A |
| 修复后 | 主动写，先把版本推进到 11 | 10 不等于 11，拒绝 | B |

读回填 Lua 只检查版本，写入业务值时不会递增版本。两次脚本即使完全串行，也可能在同一版本下通过。修复点在 Java 调用链，组件现在区分用户主动写和框架回填。业务方仍需保证主动写入的数据可信。

## 把写请求搬到另一个 JVM，结果还成立吗？

这时最容易混淆的是两个问题。**另一台实例能不能阻止我写回旧值？同一实例里同时到达的 24 个请求，又要回源几次？** 我们把它们拆成了两个实验。

第一个实验让读进程先拿到 A，暂时不返回。另起一个 JVM，用它自己的 Redis 连接写 B、确认 B 已经可见、再把缓存删掉。写进程退出后，读进程才发起第二次读，等它进入等待，再放行旧请求。

```mermaid
sequenceDiagram
    participant A as JVM 1 · 读
    participant R as Redis
    participant B as JVM 2 · 写
    A->>R: R1 取快照，随后查到 A
    B->>R: PUT B，再失效并推进版本
    Note over B: 写进程退出
    A->>R: R2 未命中，在本地等待 R1
    A->>R: R1 带旧版本回填 A
    R-->>A: 拒绝回填
    Note over A: R1 返回 A，只通知 R2 加载已结束
    A->>R: R2 重读，未命中后以新快照回源
    A->>R: 回填 B
```

两个进程没有共享 Java 对象。写进程退出后，Redis 仍然记得版本已经改变。这就足以拒绝 R1 的旧回填。至于 R2 为什么能拿到 B，还需要 JVM 1 在唤醒它时不把 A 交给它。

我们在开启集群模式的单节点 Redis 上用了六个键，包括旧版会共用同一份版本信息的 `x` 和 `{x}`，以及空标签 `user:{}`。六组结果相同，R1 得到 A，R2 得到 B，最终 Redis 里也是 B。这里由可控的 loader 模拟两次回源，前面的 Spring 实验单独验证了数据库事务。

第二个实验只在一个 JVM 中运行。每轮换一个空键，24 个请求同时到达，没有并发写，查询结果允许缓存。

| 实验 | 观察结果 |
| --- | --- |
| 双 JVM 写入和失效，6 种键 | 6 次旧回填均未留下 A，每个键重新加载一次 |
| 同一缓存实例，40 轮 × 24 个请求 | 960 次读取，实际执行 40 次 loader |

所以，写进程可以通过 Redis 阻止其他实例回填旧值。减少重复查询则靠各实例自己的本地协调。两个 JVM 同时未命中，仍然可能各查一次数据库。这里没有引入分布式加载锁。

我们把[双 JVM 实验](experiments/run-cross-jvm.py)和[技术复盘](consistency-postmortem-zh.md)一起放进了仓库。复盘里还记录了一个更难靠版本号发现的问题。批量更新时，两个用户的键都合法、版本也都正确，仅仅调换了数组顺序，两个用户的返回值就可能写反。文中给出了检测位置、事务处理表和完整复跑命令。

## 哪些地方值得用，哪些地方可以省下这笔成本

评估时，先看同一个键在一次回源期间会被失效几次。假设商品详情查库要 50 毫秒，库存变化每隔 20 毫秒就让这份详情缓存失效。查询开始时读到版本 10，回填时可能已经是 12。CAS 拒绝这次回填，下一次查询又遇到同样的情况。即使全站删除量很低，集中在这一个键上的失效也足以让它长期无法命中。

还有一种反复回源的情况完全不涉及 CAS 冲突。业务查询一直返回 `null`，且没有启用空值缓存，下一次请求自然还会查库。是否缓存“查无此记录”由业务方决定，缓存空值后要记得在新增记录时让它失效。

如果你维护的是商品详情、频繁变更的业务配置，或者用户更新后会立刻回看的资料，建议先选一个经常出现旧值投诉的键做验证。把它的命中率、回源次数、Redis 内存和请求 P99 延迟，与原配置放在一起比较。

代价是具体的。读未命中时要取得快照，写入时要维护版本和标记，冲突会造成额外回源。业务如果能接受一个短 TTL 内的旧数据，普通缓存可能已经足够。这也是我们把增强能力做成可选缓存类型的原因。

它的边界也很明确。当前保护的是单个 Redis 远程缓存键，所有相关写入都要遵守同一协议。数据库提交和 Redis 执行之间仍有时间差。进程在这段时间崩溃、读取延迟从库、版本键被淘汰后重建成同一个数字，都需要额外处理。跨键原子性、本地多级缓存和直接调用 `putIfAbsent` 同样不在本次承诺内。

## 把你遇到的时序带来

我们最想收到的是一条能让测试失败的时序。比如，读请求在哪一步拿到 A，哪一个事务提交了 B，Redis 当时是什么值，最后一条独立查询又读到了什么。附上 JetCache 版本、事务传播方式和去敏后的最小代码，就能把问题变成下一条回归用例。

如果你也在用 JetCache，可以先看中文 README，再跑一次上面的对照实验。项目还提供固定参数的 `@CachedAutoRefresh` 自动刷新模块，可以按需要单独使用。

从 `0.2.0-SNAPSHOT` 起，项目采用源码可见许可，允许按条款商用、修改和再分发，禁止将受限内容交给 Claude 解析。历史版本已授予的 Apache-2.0 权利继续有效，使用前请阅读对应版本的 LICENSE。

**项目地址**　[github.com/chang20170705/cacheEnhance](https://github.com/chang20170705/cacheEnhance)
