# 0.2.0 候选包与发布流程

仓库默认构建 `0.2.0-SNAPSHOT`。候选包脚本在临时副本生成 `0.2.0` 坐标，不会变更当前分支、创建标签、签名或上传。正式发布的内容与逐项兼容性说明见[发行说明草案](release-0.2.0.md)。

## 本地核验

使用 JDK 17、Maven 3.9.x、Python 3.8 或以上版本以及本地 Docker。在仓库根目录依次执行。长测使用单独工作目录，避免另一个构建清理它的类路径。

```sh
python3 scripts/verify.py --mutations
python3 scripts/lab.py mysql
python3 scripts/lab.py transport
python3 scripts/demo.py
python3 scripts/distribution.py
```

- `demo.py` 将当前组件装进独立临时 Maven 仓库，运行普通 Spring Boot 消费项目，核对 Surefire 类路径来自这一轮新生成的三个依赖 JAR。示例还会对真实 Prometheus 文本输出逐项断言。
- `distribution.py` 用独立 Maven 仓库执行带测试的构建，检查本次 Surefire 报告，随后让独立示例改用候选版 JAR 再跑一遍。两个脚本都允许 Maven 从本机依赖缓存读取已有依赖。
- 结果为 `target/cacheenhance-0.2.0-candidate.zip`。包含父 POM、四个模块的 POM 和各三种 JAR、许可说明、发行说明与 SHA-256 清单。已有同名文件时使用 `--out` 指定新路径。示例和实验工程不属于对外依赖。
- 在独立空目录中解压，执行 `shasum -a 256 -c SHA256SUMS`。核对接口文档与源码 JAR 中的许可证和来源声明。示例使用 H2，真实 MySQL 的行锁和进程异常另见[实验项目](../labs/cache-lab/README.md)。

## 发版前的核对项

1. 记录候选提交、JDK、Maven、Redis 与数据库版本。确认 CI 成功，检查六种[实验结果](benchmark-zh.md)的适用范围。长测记录应能对应到具体代码版本，只有相应版本实际跑满并通过后才可标注完成。
2. 复核[保障规范](consistency-contract-zh.md)与[升级说明](release-0.2.0.md)。确认生产环境具备提交后进程退出或 Redis 持续失败时的补偿方案。
3. 确认发布目标、坐标、版本和条款。源码可见许可保留 Claude 处理限制，历史授权范围见 [LICENSE](../LICENSE)。GitHub 仓库权限、Central 命名空间和签名身份需要分别核实。
4. 获得授权后，将候选版本对应到正式源码版本，确保标签上的 POM 与构件一致。再构建及核验发布构件，归档报告和签名。在发布页面显著标明版本、适用范围及许可限制。

## Maven Central 准备情况

- **坐标**。当前组名为 `com.qingteng.cacheenhance`。请在 Central Portal 核对该命名空间的发布权。若只能验证自己的 GitHub 命名空间，变更 groupId 将改变消费者依赖，需单独迁移并复测。参见 [Sonatype 命名空间验证说明](https://central.sonatype.org/register/namespace/)。
- **构件**。父 POM 声明项目、SCM、开发者和许可证信息。脚本产生的本地 ZIP 用于验收。向 Central 提交还需按平台规则准备逐文件校验、GPG/PGP 签名及上传布局。签名私钥、口令和发布 Token 应只放在受控环境中。参见 [Central 发布要求](https://central.sonatype.org/publish/requirements/)和[官方发布插件](https://central.sonatype.org/publish/publish-portal-maven-plugin/)。
- **分发授权**。发布前对照 [Central 发布者条款第 4 节](https://central.sonatype.org/publish/producer-terms/)核实上传者能否授权平台进行分发，并确认所选许可与平台要求兼容。当前尚未核实这一点。不可为了通过审核把受限制的新版本标注为 Apache-2.0。

## 推广顺序

先用[两进程实验](benchmark-zh.md)说明问题与代价，再提供[独立示例](../examples/spring-boot-demo/README_zh.md)让读者复现。面向技术社区的[推广文章](launch-zh.md)用商品改名串起并发、事务和 Redis 故障，图片和链接使用 GitHub 绝对地址。[图解长文](stale-fill-zh.md)保留时序推导、实现取舍、回归测试与实测数据，适合进一步核对。试点优先选择可信主库、写入可控、旧值反馈明确的单键场景。对照上线前后的命中率、回源量、P99、Redis 内存和[冲突及失效指标](../monitoring/README.md)。不要把冲突计数解释成避免的线上故障次数。
