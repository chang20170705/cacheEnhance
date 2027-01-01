# CacheEnhance 一致性监控

[导入 Grafana 看板](cacheenhance-grafana.json)后，先看顶部的**失效失败**，再用下方的实例曲线定位异常发生在哪台服务。默认显示最近一小时，按 30 秒刷新。七个指标都是累积事件计数器，不包含业务键、用户 ID 或缓存值。

## 接入

1. 在使用 `redis.consistency` 的 Spring Boot 应用里引入 `spring-boot-starter-actuator` 和 `micrometer-registry-prometheus`。默认适配器需要类路径上的 `micrometer-core` 和一个可唯一选中的 `MeterRegistry`。有多个候选时，请指定 `@Primary`。没有唯一候选时，默认不记录。自定义 `ConsistencyMetrics` Bean 会替代默认适配器，`cacheenhance.metrics.enabled=false` 可以关闭自动注册。
2. 在受保护的管理端点公开 Prometheus 指标。若使用 Actuator 默认路径，可将 `prometheus` 加入现有的 `management.endpoints.web.exposure.include` 列表。让 Prometheus 分别抓取每个 JVM 的 `/actuator/prometheus`，保留 `job` 和 `instance` 标签。通过负载均衡随机抓取不同实例会混合计数器。
3. 在 Prometheus 查询 `{__name__=~"cache_consistency_.+_total"}`，检查预期实例是否都有样本。Grafana 的 Prometheus 数据源应使用与实际抓取周期相符的间隔。
4. 在 Grafana 的看板导入页上传 [cacheenhance-grafana.json](cacheenhance-grafana.json)。在顶部选 Prometheus 数据源，再选抓取任务和实例。任务与实例均支持多选。若有多个环境共用一套 Prometheus，请先确保 `job` 和 `instance` 的组合能区分它们。

## 怎样读数

Micrometer 名称以 `cache.consistency.` 开头。例如 `cache.consistency.invalidate.retry` 导出为 `cache_consistency_invalidate_retry_total`。

| Micrometer 后缀 | 记录的事件 | 排查时关注 |
| --- | --- | --- |
| `invalidate.failure` | 单次带版本的失效操作最终报告失败 | Redis 可用性、提交结果、是否需要补偿失效 |
| `invalidate.retry` | 版本化失效开始补试 | 首次命令未送达或响应丢失，补试的结果需另查 |
| `marker.expired` | `beginWrite` 或 `readSnapshot` 的 Lua 实际清除的过期令牌数 | 长事务、进程停顿、写标记超时配置 |
| `write.overlap` | 登记更新时已存在活跃写入者 | 同一业务键的更新是否集中 |
| `cas.conflict` | 读回填、更新写入或直接 PUT 的 CAS 返回 `VERSION_CONFLICT` | 版本变化或写令牌失效 |
| `fill.rejected` | 读快照中已有活跃写入者，或读回填 CAS 冲突 | 查询耗时、更新频率和回源压力 |
| `load.wait` | 同一缓存实例中等待已有加载的次数 | 单次查询耗时、空值缓存策略和回填结果 |

**这些计数会重叠。** 一次读回填 CAS 冲突会同时增加 `cas.conflict` 和 `fill.rejected`。一次失效补试仍失败会同时增加 `invalidate.retry` 和 `invalidate.failure`。Redis 也可能已经执行失效，只是回应丢失。只释放写令牌的重试不计入失效重试。其他清理路径和写标记键自身的 TTL 到期不计入过期令牌数。

等待者醒来重读后可能再次等待。同一个请求能贡献多个事件。不能由这些计数推算节省的 SQL、被避免的事故或请求失败比例。看板不提供缺少分母的命中率或重试成功率。

## 复核查询

顶部卡片先按每条时间序列计算 `increase`，再合计所选实例。增量根据采样窗口估算，可能有小数。曲线用 `rate` 显示每秒事件数，按 `job` 和 `instance` 分组。可以在 Prometheus 中直接运行下面的查询，复核过去 15 分钟的失效失败增量。

```promql
sum by (job, instance) (
  increase(cache_consistency_invalidate_failure_total[15m])
)
```

**空白不代表零次事件。** 窗口中需要至少两个样本才能计算增量。先查 `up`、端点和指标原值，再检查筛选条件与时间窗口。若部分实例缺少样本，合计只覆盖有数据的实例。若有多套采集器重复抓取，请在数据源侧去重。

数据库已提交、应用在发送失效前退出时，进程可能来不及记录任何失败。业务仍需核对提交记录、缓存状态和补偿任务。详见[一致性故障复盘](../docs/consistency-postmortem-zh.md)。
