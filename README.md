# JetCache Enhancer Project
<!-- Modified for CacheEnhance 0.2.0-SNAPSHOT. See LICENSE and NOTICE. -->

[简体中文](README_zh.md) · **Source available, Claude processing restricted** · [License scope](LICENSE)

A slow reader fetches A. A writer commits B and updates Redis. Can the reader still overwrite B with A? CacheEnhance checks the read snapshot against Redis, tracks Spring transaction outcomes, and makes waiting readers check the cache again. [Read the engineering story in Chinese](docs/launch-zh.md), from a late cache fill to concurrent commits and Redis timeouts.

[Consistency contract](docs/consistency-contract-zh.md) · [Micrometer and Grafana](monitoring/README.md) · [Benchmark results](docs/benchmark-zh.md) · [MySQL and Redis labs](labs/cache-lab/README.md) · [Illustrated walkthrough in Chinese](docs/stale-fill-zh.md) · [Engineering postmortem and multi-JVM lab (Chinese)](docs/consistency-postmortem-zh.md) · [Protocol and limitations](backend/jetcache-redis-consistency-enhancer/README.md)

[Single-key consistency levels and acceptance tests (Chinese)](docs/capabilities-zh.md) define five project-specific levels. Run `python3 scripts/verify.py --capabilities` for Spring 5 or add `--stack spring6` for [Spring 6](docs/results/capabilities-spring6.json) to check levels 0–3, from sequential access to overlapping writes across JVMs. Reads must use a trusted primary and writers must complete cache operations. Level 4 requires automatic recovery if a writer dies between commit and invalidation. Applications must currently provide that recovery path.

[Compare 15 cache configurations on Spring 5 and 6 (Chinese)](docs/provider-comparison-zh.md). We tested Spring Data Redis, Redisson, JetCache, Caffeine, Ehcache and CacheEnhance against MySQL. [Follow-up lock tests](docs/level-one-zh.md) show which paths serialize writes behind a slow read. The [reproduction guide](labs/provider-comparison/README.md) covers stale fills, transaction outcomes and out-of-order writes across JVMs.

Reproduce the race from the repository root with JDK 17, Maven and Docker. The script creates and removes a disposable Redis instance.

```sh
./scripts/test-with-redis.sh '-Dtest=TransactionReviewTest#compareStaleFill' -Dsurefire.failIfNoSpecifiedTests=false test
```

| JetCache 2.7.7 area type | Slow read | Database | Redis after fill | Next read |
|---|---|---|---|---|
| `redis.lettuce` | A | B | A | A |
| `redis.consistency` | A | B | B | B |

The test fixes one interleaving. It does not measure incidence, throughput or latency.

The project currently contains two user-facing capabilities:

- **Redis write-after consistency enhancer**: adds a new JetCache remote cache type, `redis.consistency`, using Redis Lua, version keys, write markers, and CAS writes to reduce stale-cache windows during concurrent read/write operations.
- **Fixed-argument `@Cached` auto refresh**: adds `@CachedAutoRefresh`, which periodically removes selected cache entries and invokes the proxied `@Cached` method to reload them.

## Repository Layout

```text
backend/
  JetCacheEnhancerProject/                 Maven aggregator and dependency management
  jetcache-enhancer-core/                  Shared JetCache cache-converter SPI and manager support
  jetcache-enhancer-redis-common/          Shared Redis script and lease abstractions
  jetcache-redis-consistency-enhancer/     redis.consistency remote cache implementation
  jetcache-cached-auto-refresh/            Fixed-argument @Cached auto refresh module
```

## Modules

### `jetcache-redis-consistency-enhancer`

Adds the JetCache remote cache type `redis.consistency`.

Main behaviors:

- `@Cached` miss reads a Redis version/write-marker snapshot before loading, then writes back only when the snapshot is still safe.
- `@CacheUpdate` opens a write scope before the business method, then uses CAS after commit. If a Spring transaction is still active, it schedules invalidation on commit.
- Concurrent writes are handled conservatively: when write concurrency is detected, the cache value is deleted instead of risking an incorrect put.
- `@CacheInvalidate` deletes the value and advances the version. If the call throws, `redis.consistency` also evicts eligible keys after transaction completion and propagates the original exception. Use stable arguments for `key` and `condition`. Expressions that depend on `#result` cannot be used for eviction on failure.
- Direct `put` also enters the version/write-marker protocol.
- `putIfAbsent` is intentionally not protected by the consistency protocol and logs a warning.
- JetCache `RefreshCache` is wrapped so refresh writes also follow the consistency protocol.

See:

- [Consistency module README](backend/jetcache-redis-consistency-enhancer/README.md)
- [Consistency design and timing proof](backend/jetcache-redis-consistency-enhancer/docs/缓存一致性流程与并发时序证明.md)
- [Original consistency requirements](backend/jetcache-redis-consistency-enhancer/docs/2026-05-08远程写后缓存一致性增强需求文档.md)

### `jetcache-cached-auto-refresh`

Adds `@CachedAutoRefresh` for methods that already use JetCache `@Cached`.

Main behaviors:

- A SpEL expression returns `List<List<Object>>`, where each inner list represents one argument set for the target cached method.
- Each accepted argument set becomes a refresh entry.
- Refresh execution removes the cache entry first. Only when remove succeeds does it invoke the Spring proxy method, allowing normal `@Cached` loading to repopulate the cache.
- Multi-instance scheduling uses a Redis-based leader lease through Spring Data Redis.
- The module is independent from the consistency enhancer, but when the target cache is `redis.consistency`, it naturally reuses the enhanced remove and read-load flows.

See:

- [Auto refresh module README](backend/jetcache-cached-auto-refresh/README.md)
- [Auto refresh requirements](backend/jetcache-cached-auto-refresh/docs/Cached固定入参自动刷新需求.md)

### `jetcache-enhancer-core`

Shared infrastructure for enhancer modules.

- Provides `JetCacheEnhancerCacheManager`, which preserves JetCache cache creation while exposing converter phases.
- Provides `JetCacheEnhancerCacheConverter`, allowing each module to register its own cache wrapper without hard-coding other modules.
- Provides `ReadLoadContext`, used to mark read-load paths without stack-trace inspection.

### `jetcache-enhancer-redis-common`

Shared Redis utilities.

- Provides Redis script execution abstractions.
- Provides Redis owner-token lease utilities.
- Provides Lettuce and Spring Data Redis adapters used by higher-level modules.

## Quick Start

### Reproduce a late fill in a standalone application

Use JDK 17, Maven 3.9.x, Python 3.8 or later and local Docker. From the repository root run the following command.

```sh
python3 scripts/demo.py
```

Look for `DEMO reader=A db=B redis=B next=B`. The example loads the newly built JARs and checks seven Prometheus samples. See the [Spring Boot demo](examples/spring-boot-demo/README.md) and [candidate packaging guide (Chinese)](docs/publishing-zh.md).

### Maven dependency

Use the modules you need. For write-after consistency:

```xml
<dependency>
    <groupId>com.qingteng.cacheenhance</groupId>
    <artifactId>jetcache-redis-consistency-enhancer</artifactId>
    <version>0.2.0-SNAPSHOT</version>
</dependency>
```

For fixed-argument auto refresh:

```xml
<dependency>
    <groupId>com.qingteng.cacheenhance</groupId>
    <artifactId>jetcache-cached-auto-refresh</artifactId>
    <version>0.2.0-SNAPSHOT</version>
</dependency>
```

If consuming from source before publishing artifacts, install the modules locally:

```bash
./scripts/test-with-redis.sh install
```

### Enable `redis.consistency`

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

Example:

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

### Enable fixed-argument auto refresh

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

For Redis Cluster, configure Spring Data Redis in the normal Spring Boot format:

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

`jetcache-cached-auto-refresh` does not parse Redis addresses itself. It uses the `RedisConnectionFactory` already created by Spring Data Redis, so standalone, sentinel, and cluster modes are supported as long as the application configures Spring Data Redis correctly. For Spring Boot 3.x, use the corresponding `spring.data.redis.*` property prefix.

Example:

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

## Build and Test

For a release check, use JDK 17, Maven, Python 3.8 or later and local Docker.

```sh
python3 scripts/verify.py --mutations
```

The clean build uses disposable Redis and checks each test class for a fresh, nonempty report with no failures or skips. It exercises injected script failures, replayable Spring/H2 transactions, 1,700 histories checked against a separate model, and races across two and four JVMs.

With `--mutations`, the runner then injects [18 specific Java and Lua faults](scripts/mutations.py) in isolated copies. Each must trigger its designated assertion. See `backend/JetCacheEnhancerProject/target/mutations.csv` for the results. Omit the flag to run just the unmodified code. [Reproduction guide (Chinese)](docs/verification-zh.md)

To run just the Maven module tests, use the following command.

```bash
./scripts/test-with-redis.sh clean verify
```

Alternatively, use a dedicated test Redis. Running Maven directly defaults to localhost on port 6379 when the URI is unset.

```bash
cd backend/JetCacheEnhancerProject
env \
  JETCACHE_REDIS_INTEGRATION=true \
  JETCACHE_REDIS_URI=redis://:password@127.0.0.1:6379/0 \
  JETCACHE_REDIS_KEY_PREFIX=it:consistency: \
  mvn test
```

The integration tests cover:

- Redis Lua version, marker, CAS, invalidate, TTL, and conflict branches.
- Annotation timing combinations for `@Cached`, `@CacheUpdate`, `@CacheInvalidate`, direct `put`, and JetCache refresh.
- Spring Boot auto-configuration and real JetCache usage.
- Fixed-argument auto refresh scanning, leader lease, remove-before-load behavior, and condition filtering.

## Consistency Boundaries

**Concurrent misses.** With `@CachePenetrationProtect`, waiters on the same cache instance receive a completion signal and read Redis again. A timeout followed by a miss raises `CacheException`. The coordination is local to one JVM. For keys such as `{x}` or `user:{}`, drain in-flight operations and upgrade all instances together because the metadata keys changed. See [upgrade notes](backend/jetcache-redis-consistency-enhancer/README.md#升级注意事项).

**Database load.** Repeated updates or invalidations of the same hot key during a database read can prevent successive cache fills. The application decides whether to cache `null` results. If they remain uncached, later requests may repeat the query. Compare the write and invalidation intervals for each hot key with the time it takes to load that key.

When entering the loader proxy inside an active imperative Spring transaction, computeIfAbsent and loader-backed get/getAll bypass cache hits and shared loads. Raw GET still reads the cache. Writes and removes normally schedule invalidation on commit. If the transaction was suspended and resumed, an additional immediate invalidation covers an independent commit. Account for additional database reads.

There is still a window between database commit and Redis execution. Keep version keys alive beyond the longest operation and protect them from eviction and recreation. Redis failure and process crashes require external recovery.

The consistency guarantee assumes:

- Business transaction ordering is configured correctly.
- Redis Lua operations succeed.
- Business code does not bypass the enhanced cache and write Redis directly.
- The cache is Redis remote; local/both cache consistency is not currently covered.
- `@CacheUpdate` returns a value that represents the real business state. If not, use `@CacheInvalidate`.
- Database replica lag is handled by the application, for example by reading from the primary or another trusted source.

Important validation:

- `@CacheUpdate` key and condition expressions must not depend on `#result`, because the write marker must be created before the business method runs.
- `putIfAbsent` keeps JetCache semantics and is not part of the version/write-marker protocol.

## Status

This project is currently a source-level implementation targeting JetCache `2.7.7`, Java 8, and Spring Boot 2.x style auto-configuration. APIs and configuration names may still evolve before a stable release.

## License

Beginning with `0.2.0-SNAPSHOT`, [CacheEnhance Source-Available License 1.0](LICENSE) covers the new licensable material and the distribution as a whole to the extent of the licensors’ rights. Commercial use, modification and redistribution are permitted subject to the conditions. Sections 3 and 4 restrict processing by Anthropic Claude, including Claude Code, APIs, IDEs and intermediaries, and set redistribution requirements.

The [459a76c baseline](https://github.com/chang20170705/cacheEnhance/tree/459a76cda389880cc1cda7f232fdfe3789f7b88e) remains available under [Apache-2.0](LICENSES/Apache-2.0.txt). Third-party components retain their respective licenses.
