# JetCache Enhancer Project

JetCache Enhancer Project provides extension modules for JetCache 2.7.7, focused on Redis remote cache consistency and controlled cache warm-up/refresh workflows.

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
frontend/                                  Reserved for future UI/management features
```

## Modules

### `jetcache-redis-consistency-enhancer`

Adds the JetCache remote cache type `redis.consistency`.

Main behaviors:

- `@Cached` miss reads a Redis version/write-marker snapshot before loading, then writes back only when the snapshot is still safe.
- `@CacheUpdate` opens a write scope before the business method, then performs CAS put after the method and transaction succeed.
- Concurrent writes are handled conservatively: when write concurrency is detected, the cache value is deleted instead of risking an incorrect put.
- `@CacheInvalidate` deletes the cache value and advances the version after the business method and transaction succeed.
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

### Maven dependency

Use the modules you need. For write-after consistency:

```xml
<dependency>
    <groupId>com.qingteng.cacheenhance</groupId>
    <artifactId>jetcache-redis-consistency-enhancer</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

For fixed-argument auto refresh:

```xml
<dependency>
    <groupId>com.qingteng.cacheenhance</groupId>
    <artifactId>jetcache-cached-auto-refresh</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

If consuming from source before publishing artifacts, install the modules locally:

```bash
cd backend/JetCacheEnhancerProject
mvn install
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

Run all module tests:

```bash
cd backend/JetCacheEnhancerProject
mvn test
```

Run tests with a real Redis instance:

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

The consistency enhancer improves cache correctness under the documented protocol, but it is not a distributed transaction system.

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

Apache License 2.0. See [LICENSE](LICENSE).
