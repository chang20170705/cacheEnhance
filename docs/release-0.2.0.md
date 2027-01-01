# CacheEnhance 0.2.0 发行说明草案

**本地候选包，尚未签名或发布。** 开发分支保留 `0.2.0-SNAPSHOT`。打包脚本只在临时副本中将 Maven 版本设为 `0.2.0`。本包采用源码可见许可，受限内容禁止交给 Claude 处理，完整条件见随包提供的 LICENSE、NOTICE 与 LICENSES 目录。

## 可验证的变化

- Redis 远程缓存的读回填受版本快照和写标记保护。等待同一加载任务的线程醒来后重读 Redis。加入外层事务时按事务完成结果处理缓存。
- 默认 Lettuce 执行器在写登记响应丢失后尝试清理自己的令牌。失效和释放令牌最多补试一次。已执行的失效遇到丢响应时，重试可能再次推进版本并导致额外回源。
- 同一自动刷新管理器的手动刷新按轮次执行。工作线程重入时避免自己等待自己。
- 新增可选的 Micrometer 监控、Grafana 看板、真实 MySQL 双进程实验和独立 Spring Boot 示例。测试覆盖 18 种定向 Java/Lua 变异。
- [性能报告和原始数据](https://github.com/chang20170705/cacheEnhance/blob/main/docs/benchmark-zh.md)列出命中、混合读写、热点、内存和多进程实测。24 小时测试需以独立结果为准。

## 升级与回滚

使用 JetCache 2.7.7 和 Spring Boot 2.x 风格的自动配置。本轮在 JDK 17 上按 Java 8 API 编译。建议先验证缓存切面在事务切面之外，确认所有写入口都参与更新或失效，回源连接可信主库。多实例同时升级前检查 Redis 版本键和写标记的存活期。旧客户端不会识别新协议时，请为新版本使用独立前缀，并在切流期间同时维护两个命名空间的失效。回滚前校验目标命名空间中的旧值，必要时先失效再恢复流量。

慢读自身仍可能收到先前查到的 A。数据库与 Redis 之间也存在提交空窗。若进程在提交后、失效前退出，必须通过业务持久化的事件补偿失效。多实例防击穿没有全局互斥保证。详见[保障规范](https://github.com/chang20170705/cacheEnhance/blob/main/docs/consistency-contract-zh.md)。

## 校验候选包

在空目录解压 ZIP。执行 `shasum -a 256 -c SHA256SUMS` 或 `sha256sum -c SHA256SUMS`。清单覆盖四个模块的二进制、源码、Javadoc、POM、父 POM 及许可说明。校验值只能发现文件变化，不能验证发布者身份。

Maven 坐标沿用 `com.qingteng.cacheenhance`。本地验收方式见[发布流程](https://github.com/chang20170705/cacheEnhance/blob/main/docs/publishing-zh.md)。从仓库运行 `python3 scripts/demo.py` 可在不安装本包的情况下验证开发版。
