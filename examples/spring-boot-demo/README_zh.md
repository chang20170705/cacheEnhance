# Spring Boot 示例：让旧请求最后完成

[English](README.md) · [示例代码](src/main/java/example/cache/CacheDemo.java) · [缓存配置](src/main/resources/application.properties)

读请求先从 H2 查到 A，等待另一个线程通过 Spring 事务提交 B 并写入 Redis。再放行读请求，观察它能否把缓存改回 A。示例作为独立 Maven 应用引入 CacheEnhance，使用真实 Redis 和内存 H2 主库，不需要启动 Web 服务。

## 运行

准备 JDK 17、Maven、Python 3 和本地 Docker。首次运行需要下载依赖和 Redis 镜像。请在仓库根目录执行下面的命令。

```sh
python3 scripts/demo.py
```

[脚本](../../scripts/demo.py)先把组件安装到隔离的 Maven 仓库，再启动临时 Redis，运行[调用 main 方法的测试](src/test/java/example/cache/CacheDemoTest.java)。成功时会看到以下两行输出。

```text
DEMO reader=A db=B redis=B next=B
DEMO counters=7 cas.conflict=1 fill.rejected=1
```

如果当前 Maven 仓库已安装 `0.2.0-SNAPSHOT` 及其依赖，也可自行设置 `JETCACHE_REDIS_URI` 指向专用测试 Redis，再从仓库根目录运行 `mvn -f examples/spring-boot-demo/pom.xml test`。直接运行会写入有过期时间的随机键，勿使用生产 Redis。

## 怎样判断保护生效

1. `@Cached` 未命中时执行查询。读线程取到 A 后发出信号，等待写入完成。这里用两个信号控制顺序，不靠固定休眠猜测执行速度。
2. `@CacheUpdate` 在 `@Transactional` 外层执行。写方法返回后，示例独立检查 H2 已提交 B，并用不带加载器的 `GET` 确认 Redis 已有 B。
3. 放行旧请求后，它仍然返回 A。示例先直接检查 Redis 仍为 B，再执行下一次业务查询。如果这次调用需要重新查库，示例立即失败，防止测试本身悄悄修复缓存。
4. 调用 `PrometheusMeterRegistry.scrape()` 检查七个计数器样本。一次过期回填会同时产生一次 CAS 冲突和一次回填拒绝，其余五个样本应为零。缺失或数值不符都会令测试失败。示例只做进程内采集，没有开放网络端点。

## 接入自己的应用

先看 [pom.xml](pom.xml) 和 [application.properties](src/main/resources/application.properties)。保留 `redis.consistency`、相同的读写缓存名和键，以及方法缓存先于事务进入的切面顺序。示例中的回调只用来制造并发间隙，业务方法无需增加这个参数。

这个例子覆盖一次成功提交后的慢读回填。数据库提交到 Redis 收尾之间仍有时间差。更多场景见[单键一致性保障规范](../../docs/consistency-contract-zh.md)、[真实 MySQL 双 JVM 验证](../../labs/cache-lab/README.md)及[监控与 Grafana 说明](../../monitoring/README.md)。
