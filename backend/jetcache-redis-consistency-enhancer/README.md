# jetcache-redis-consistency-enhancer

本模块为 JetCache 2.7.7 新增 Redis remote cache 类型 `redis.consistency`，用于增强并发读写下的写后一致性。

## 功能

- 为每个缓存 value key 维护 `versionKey` 和 `writeMarkerKey`。
- `@Cached miss` 回源前读取 version/write marker，回源后仅在安全时写缓存。
- `@CacheUpdate` 在业务方法前推进 version 并写入 marker，事务成功后 CAS 写缓存；并发写时保守删除缓存。
- `@CacheInvalidate` 在事务成功后删除缓存并推进 version。
- 直接 `put` 会进入 version/write marker 协议；`putIfAbsent` 只打印 warning，由调用方保证正确性。
- 通过 `jetcache-enhancer-core` 的 converter 对一致性 remote cache 增加 `computeIfAbsent` 读加载标记包装，并接管 JetCache 原生 `RefreshCache`，使后台 refresh 也走写侧 version/writeMarker 协议。

## 依赖

本模块依赖 `jetcache-enhancer-core` 和 `jetcache-enhancer-redis-common`。`redis.consistency` 按 JetCache Lettuce remote cache 的方式读取 `jetcache.remote.<area>` 配置，并创建/复用 Lettuce 连接执行 Redis Lua。业务也可以提供自己的 `JetCacheEnhancerRedisService` Bean 接管 Lua 执行。

## 配置示例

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
      rejectPermanentCacheTtl: false
      versionKeyPrefix: __jc_ver__:
      writeMarkerKeyPrefix: __jc_writing__:
      writeMarkerTimeoutInMillis: 60000
      writeMarkerKeyTtlInMillis: 90000
```

## 使用示例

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

## 约束

- `@CacheUpdate` 的 `key` 和 `condition` 不能依赖 `#result`，因为写标记必须在业务方法执行前完成。
- 事务 AOP 顺序由业务保证，缓存最终写入或删除应发生在事务成功后。
- `@CacheUpdate` 返回对象必须代表业务真实状态；不能保证时应使用 `@CacheInvalidate`。
- Redis Lua 失败、数据库主从延迟、绕过增强缓存直接写 Redis 不在一致性承诺内。
- 暂不支持 both/local cache 的一致性增强。

详细流程和并发时序证明见 `docs/缓存一致性流程与并发时序证明.md`。
