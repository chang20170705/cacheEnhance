# JetCache Enhancer Project
<!-- Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE. -->

[English](README.md) · **源码可见，限制 Claude 解析** · [许可范围](LICENSE)

数据库和 Redis 都已经写入 B，一个先读到 A 的慢请求却把 Redis 改回了 A。CacheEnhance 把查库前的版本和活跃写标记、Spring 事务的实际结果、等待者醒来后的重读结合起来，在写事务和缓存处理成功完成后，阻止旧查询继续影响新请求。

**[保存后第一次刷新是 B，第二次又变回 A，旧值是怎么回到 Redis 的？](docs/launch-zh.md)** 从一次商品改名开始，复现慢读覆盖、反序提交和 Redis 超时，看看每一步怎么修、代价多大、哪些故障还要业务补偿。

[一致性保障规范](docs/consistency-contract-zh.md) · [监控和 Grafana](monitoring/README.md) · [性能实测](docs/benchmark-zh.md) · [MySQL 多实例与稳定性实验](labs/cache-lab/README.md) · [图解与实验](docs/stale-fill-zh.md) · [技术复盘与多 JVM 实验](docs/consistency-postmortem-zh.md) · [事务和并发边界](backend/jetcache-redis-consistency-enhancer/README.md)

**缓存一致性分几级？** [分级与自动化验收](docs/capabilities-zh.md)按顺序读写、慢读隔离、事务结果、多实例并发写、崩溃后自动恢复定义 0 到 4 级。[Spring 5](docs/results/capabilities.json) 与 [Spring 6](docs/results/capabilities-spring6.json) 已分别通过 0 到 3 级。运行 `python3 scripts/verify.py --capabilities` 验证基线，追加 `--stack spring6` 验证 Spring 6。前提是读取可信主库且写方成功完成缓存处理。提交后进程崩溃仍需业务补偿。

**为什么第一次刷新看到 B，第二次又看到 A？** [15 种配置的实测对照](docs/provider-comparison-zh.md)覆盖 Spring Data Redis、Redisson、JetCache、Caffeine、Ehcache 和 CacheEnhance，附[1 级锁验证](docs/level-one-zh.md)、两套依赖版本、逐行数据和[复跑命令](labs/provider-comparison/README.md)。

在仓库根目录用 JDK 17、Maven 和 Docker 运行对照实验。脚本创建临时 Redis，退出时自动清理。

```sh
./scripts/test-with-redis.sh '-Dtest=TransactionReviewTest#compareStaleFill' -Dsurefire.failIfNoSpecifiedTests=false test
```

| JetCache 2.7.7 配置 | 原请求返回 | 数据库 | 回填后的 Redis | 下一次读 |
|---|---|---|---|---|
| `redis.lettuce` | A | B | A | A |
| `redis.consistency` | A | B | B | B |

该实验固定了一种并发顺序。它不测量故障概率、吞吐量或延迟。

当前项目包含两个面向业务使用的能力：

- **Redis 写后一致性增强**：新增 JetCache remote cache 类型 `redis.consistency`，通过 Redis Lua、versionKey、writeMarkerKey 和 CAS 写入，降低并发读写留下脏缓存的风险。
- **固定入参 `@Cached` 自动刷新**：新增 `@CachedAutoRefresh` 注解，在后台周期性删除指定 key 的缓存，并调用 Spring 代理方法触发 `@Cached` 重新加载。

## 仓库结构

```text
backend/
  JetCacheEnhancerProject/                 Maven 聚合项目和统一依赖管理
  jetcache-enhancer-core/                  通用 JetCache cache converter SPI 和 manager 扩展
  jetcache-enhancer-redis-common/          通用 Redis 脚本和租约抽象
  jetcache-redis-consistency-enhancer/     redis.consistency remote cache 实现
  jetcache-cached-auto-refresh/            固定入参 @Cached 自动刷新模块
```

## 模块说明

### `jetcache-redis-consistency-enhancer`

该模块新增 JetCache remote cache 类型 `redis.consistency`。

核心行为：

- `@Cached miss` 回源前读取 Redis version/write marker 快照，回源后仅在快照仍安全时写入缓存。
- `@CacheUpdate` 在业务方法执行前打开写作用域，事务已提交时执行 CAS。仍处于外层事务时，在提交后失效。
- 检测到并发写时采用保守策略：删除缓存，而不是冒险写入一个无法证明正确的值。
- `@CacheInvalidate` 删除缓存并推进版本。方法抛出异常时，`redis.consistency` 也会在事务结束后对符合条件的键执行失效，并保留原异常。请用稳定入参计算 `key` 和 `condition`，详见[写方法的事务约定](backend/jetcache-redis-consistency-enhancer/README.md#写方法的事务约定)。
- 直接 `put` 也会进入 version/write-marker 协议。
- `putIfAbsent` 保留 JetCache 语义，不纳入一致性协议，只打印 warning，由调用方保证正确性。
- JetCache 原生 `RefreshCache` 会被包装，使后台 refresh 写入也走一致性协议。

参考文档：

- [一致性模块 README](backend/jetcache-redis-consistency-enhancer/README.md)
- [一致性流程与并发时序证明](backend/jetcache-redis-consistency-enhancer/docs/缓存一致性流程与并发时序证明.md)
- [原始一致性需求文档](backend/jetcache-redis-consistency-enhancer/docs/2026-05-08远程写后缓存一致性增强需求文档.md)

### `jetcache-cached-auto-refresh`

该模块为已标注 JetCache `@Cached` 的方法提供 `@CachedAutoRefresh` 能力。

核心行为：

- 通过 Spring SpEL 解析固定入参列表，表达式返回值为 `List<List<Object>>`，每个内部列表代表目标方法的一套入参。
- 每套有效入参会生成一个刷新 entry。
- 刷新执行时先 `remove` 目标缓存；只有 remove 成功后才调用 Spring 代理方法，让正常 `@Cached` 流程重新加载缓存。
- 多实例部署时，通过 Spring Data Redis 的 Redis 租约选举单个 leader，由 leader 负责调度刷新。
- 该模块与一致性缓存解耦；但当目标 cache 是 `redis.consistency` 时，会自然复用增强后的 remove 和 read-load 流程。

参考文档：

- [自动刷新模块 README](backend/jetcache-cached-auto-refresh/README.md)
- [自动刷新需求文档](backend/jetcache-cached-auto-refresh/docs/Cached固定入参自动刷新需求.md)

### `jetcache-enhancer-core`

增强模块共用基础设施。

- `JetCacheEnhancerCacheManager`：复用 JetCache cache 创建逻辑，同时开放 converter 阶段。
- `JetCacheEnhancerCacheConverter`：各增强模块通过 Spring Bean 注册自己的 cache 包装器，避免模块之间硬编码。
- `ReadLoadContext`：为 `computeIfAbsent` / `LoadingCache` 的读加载入口提供 ThreadLocal 标记，避免通过调用栈判断 JetCache 内部路径。

### `jetcache-enhancer-redis-common`

Redis 通用基础能力。

- Redis 脚本执行抽象。
- 基于 owner token 的 Redis 租约工具。
- Lettuce 和 Spring Data Redis 适配，由上层增强模块复用。

## 快速开始

### 用独立应用验证一次慢读

准备 JDK 17、Maven 3.9.x、Python 3.8 以上版本和本地 Docker，然后在仓库根目录运行。

```sh
python3 scripts/demo.py
```

预期输出 `DEMO reader=A db=B redis=B next=B`。示例加载本次打包的 JAR，并检查七个 Prometheus 样本。详见[独立 Spring Boot 示例](examples/spring-boot-demo/README_zh.md)、[候选包与发布流程](docs/publishing-zh.md)和[算法与工程图解](docs/stale-fill-zh.md)。

### Maven 依赖

按需引入模块。写后一致性增强：

```xml
<dependency>
    <groupId>com.qingteng.cacheenhance</groupId>
    <artifactId>jetcache-redis-consistency-enhancer</artifactId>
    <version>0.2.0-SNAPSHOT</version>
</dependency>
```

固定入参自动刷新：

```xml
<dependency>
    <groupId>com.qingteng.cacheenhance</groupId>
    <artifactId>jetcache-cached-auto-refresh</artifactId>
    <version>0.2.0-SNAPSHOT</version>
</dependency>
```

如果当前还未发布制品，可以先在本地安装：

```bash
./scripts/test-with-redis.sh install
```

### 启用 `redis.consistency`

```yaml
jetcache:
  remote:
    default:
      type: redis.consistency
      uri: redis://:password@127.0.0.1:6379/0
      keyPrefix: demo:
      valueEncoder: JAVA
      valueDecoder: JAVA
      keyConvertor: FASTJSON2
      expireAfterWriteInMillis: 60000
      versionTtlExtraInMillis: 1800000
      writeMarkerTimeoutInMillis: 60000
      writeMarkerKeyTtlInMillis: 90000
```

示例：

```java
@Service
public class UserService {

    @Cached(name = "user:", key = "#id", expire = 60, timeUnit = TimeUnit.SECONDS)
    public User getUser(Long id) {
        return userRepository.findById(id);
    }

    @CacheUpdate(name = "user:", key = "#user.id", value = "#result")
    @Transactional
    public User updateUser(User user) {
        userRepository.update(user);
        return userRepository.findById(user.getId());
    }

    @CacheInvalidate(name = "user:", key = "#id")
    @Transactional
    public void deleteUser(Long id) {
        userRepository.deleteById(id);
    }
}
```

### 启用固定入参自动刷新

```yaml
jetcache:
  auto-refresh:
    enabled: true
    pool-size: 2
    default-interval-ratio: 0.8
    min-interval-in-millis: 30000
    leader-key: demo:jetcache:auto-refresh:leader

spring:
  redis:
    host: 127.0.0.1
    port: 6379
    password: password
    database: 0
```

Redis Cluster 场景下，按 Spring Boot/Spring Data Redis 的标准结构配置：

```yaml
spring:
  redis:
    password: password
    cluster:
      nodes:
        - 127.0.0.1:6379
        - 127.0.0.1:6380
        - 127.0.0.1:6381
      max-redirects: 3
```

`jetcache-cached-auto-refresh` 本身不解析 Redis 地址，而是直接使用 Spring Data Redis 已创建好的 `RedisConnectionFactory`。因此 standalone、sentinel、cluster 是否可用，取决于业务项目是否按 Spring Data Redis 规范正确配置。Spring Boot 3.x 项目请使用对应的 `spring.data.redis.*` 配置前缀。

示例：

```java
@Service
public class UserQueryService {

    @Cached(name = "user:", key = "#id", expire = 300, timeUnit = TimeUnit.SECONDS)
    @CachedAutoRefresh(args = "@userRefreshArgs.hotUserArgs()", intervalRatio = 0.8)
    public User getUser(Long id) {
        return userRepository.findById(id);
    }
}

@Component
public class UserRefreshArgs {
    public List<List<Object>> hotUserArgs() {
        return Arrays.asList(
                Collections.singletonList(1L),
                Collections.singletonList(2L)
        );
    }
}
```

## 构建和测试

发布前建议在仓库根目录运行完整验证。需要 JDK 17、Maven、Python 3.8 及以上版本和本地 Docker。

```sh
python3 scripts/verify.py --mutations
```

脚本先启动临时 Redis 做干净构建，逐个检查本轮 `*Test.java` 对应的 Surefire 报告。缺少报告、报告来自旧构建、有跳过或失败的用例都会终止验证。基线包含脚本故障注入、可重放的 Spring/H2 事务、1,700 条时序的模型比对和双 JVM、四 JVM 并发实验。

加上 `--mutations` 后，脚本再对临时副本逐个注入 18 种 Java 和 Lua 错误，检查对应的测试能否因预期断言而失败。报告保存在 `backend/JetCacheEnhancerProject/target/mutations.csv`。只跑正常版本可以省略这个参数。[查看测试设计与失败重放方法](docs/verification-zh.md)

如果只需要运行 Maven 模块测试，可以执行下面的命令。

```bash
./scripts/test-with-redis.sh clean verify
```

也可以指定专用测试 Redis。直接运行 Maven 时测试会连接 Redis，未指定 URI 时默认使用本机 6379 端口。

```bash
cd backend/JetCacheEnhancerProject
env \
  JETCACHE_REDIS_INTEGRATION=true \
  JETCACHE_REDIS_URI=redis://:password@127.0.0.1:6379/0 \
  JETCACHE_REDIS_KEY_PREFIX=it:consistency: \
  mvn test
```

集成测试覆盖内容包括：

- Redis Lua 的 version、marker、CAS、invalidate、TTL 和冲突分支。
- `@Cached`、`@CacheUpdate`、`@CacheInvalidate`、直接 `put`、JetCache refresh 之间的注解时序组合。
- Spring Boot 自动配置和真实 JetCache 使用路径。
- 固定入参自动刷新的扫描、leader 租约、remove 后加载、condition 过滤。

## 一致性边界

**同键防击穿。** 启用 `@CachePenetrationProtect` 后，等待线程醒来重读 Redis，不直接使用其他线程的查询结果。该协调只覆盖同一 JVM 的同一缓存实例。超时后仍未命中会抛出 `CacheException`。详见[加载规则](backend/jetcache-redis-consistency-enhancer/README.md#同键防击穿)和[特殊键升级注意事项](backend/jetcache-redis-consistency-enhancer/README.md#升级注意事项)。

**回源成本。** 同一个热点键在回源期间频繁更新或失效，可能导致连续多次回填被拒绝。查询返回 `null` 时是否缓存由业务方决定。两种情况都会影响数据库查询量，详见[空值与同一键的频繁失效](backend/jetcache-redis-consistency-enhancer/README.md#空值与同一键的频繁失效)。

在进入加载代理时已有 Spring 同步事务的情况下，`computeIfAbsent` 及配置了 loader 的 `LoadingCache.get/getAll` 直接回源，跳过缓存和同键共享加载。事务内的写入及删除通常推迟到提交后执行失效。若事务发生挂起与恢复，组件还会立即失效一次，以覆盖独立提交。原始 `GET` 只查询缓存。请评估额外的数据库读取量。

数据库提交与 Redis 脚本之间仍有窗口。版本键的有效期须覆盖最长在途操作，避免淘汰或重建后版本号重复。Redis 故障与进程崩溃需要业务另行补偿。

一致性承诺依赖以下前提：

- 业务正确配置事务和缓存 AOP 顺序。
- Redis Lua 执行成功。
- 业务不绕过增强 cache 直接写 Redis。
- 当前只覆盖 Redis remote cache，不覆盖 local/both cache 的一致性。
- `@CacheUpdate` 返回值能代表业务真实状态；如果不能保证，应使用 `@CacheInvalidate`。
- 数据库主从延迟由业务自行处理，例如读取主库或可信数据源。

重要校验：

- `@CacheUpdate` 的 key 和 condition 不能依赖 `#result`，因为 write marker 必须在业务方法执行前创建。
- `putIfAbsent` 保留 JetCache 语义，不参与 version/write-marker 协议。

## 当前状态

当前项目是面向 JetCache `2.7.7`、Java 8、Spring Boot 2.x 自动配置风格的源码实现。正式稳定发布前，API 和配置项仍可能调整。

## 授权

从 `0.2.0-SNAPSHOT` 起，新增且有权授权的内容及相应发行整体采用 [CacheEnhance 源码可见许可](LICENSE)。允许使用、修改、商用和再分发，须遵守第 3、4 节。禁止将受限内容交给 Anthropic Claude 读取、解析、索引或审查，也涵盖 Claude Code、API、IDE、代理和第三方转交。

[历史版本 459a76c](https://github.com/chang20170705/cacheEnhance/tree/459a76cda389880cc1cda7f232fdfe3789f7b88e) 已授予的 [Apache-2.0](LICENSES/Apache-2.0.txt) 权利继续有效。第三方材料沿用各自许可。完整条款以英文 LICENSE 为准。
