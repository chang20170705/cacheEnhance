# jetcache-enhancer-core

本模块提供 JetCache 增强模块共用的 cache 包装 SPI，不直接提供业务增强能力。

## 功能

- `JetCacheEnhancerCacheManager`：复用 JetCache `SimpleCacheManager` 的 cache 创建逻辑，在标准 `RefreshCache` / `LoadingCache` 包装前后开放 converter 扩展点。
- `JetCacheEnhancerCacheConverter`：各增强模块通过 Spring Bean 注册自己的 cache 包装器，避免在一个模块里硬编码其他模块的包装逻辑。
- `ReadLoadContext`：为 `computeIfAbsent` / `LoadingCache` 读加载入口提供轻量 ThreadLocal 标记，避免通过堆栈判断 JetCache 内部调用路径。

## 使用方式

业务模块通常不直接使用本模块。增强模块只需要声明 `JetCacheEnhancerCacheConverter` Bean，并在需要替换 JetCache 默认 manager 时使用 `JetCacheEnhancerCacheManager` 或其子类。
