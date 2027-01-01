# Spring Boot demo — let the old read finish last

[简体中文](README_zh.md) · [Application](src/main/java/example/cache/CacheDemo.java) · [Cache settings](src/main/resources/application.properties)

A reader fetches A from H2. A second thread commits B in a Spring transaction and publishes B to Redis. Can the first reader still write A back? This standalone Maven application uses CacheEnhance as a normal dependency, an in-memory H2 primary and a real Redis instance. No web server is required.

## Run

Use JDK 17, Maven, Python 3 and local Docker. The first run needs access to Maven dependencies and the Redis image. From the repository root, run the following command.

```sh
python3 scripts/demo.py
```

The [script](../../scripts/demo.py) installs the component in an isolated Maven repository, starts disposable Redis and runs a [JUnit test](src/test/java/example/cache/CacheDemoTest.java) that invokes the application's main method. A successful run includes both lines below.

```text
DEMO reader=A db=B redis=B next=B
DEMO counters=7 cas.conflict=1 fill.rejected=1
```

If your Maven repository already contains `0.2.0-SNAPSHOT` and its dependencies, set `JETCACHE_REDIS_URI` to a dedicated test Redis and run `mvn -f examples/spring-boot-demo/pom.xml test` from the repository root. This direct invocation writes expiring, randomly named keys. Keep it away from production Redis.

## What the application checks

1. On a `@Cached` miss, the reader signals that it has fetched A and waits. Two signals make the order reproducible without guessing how long a query takes.
2. The `@CacheUpdate` advice surrounds the `@Transactional` method. Once the writer returns, the demo verifies B in H2 and in Redis using a loader-free `GET`.
3. The original request finishes and returns A. Before another query can mask a broken fill, the demo checks Redis for B. The next business read must hit B. A second database load fails the demo.
4. A local `PrometheusMeterRegistry.scrape()` must contain all seven counters. The same rejected fill increments both `cas.conflict` and `fill.rejected` once. The other five samples must be zero. Missing or unexpected samples fail the test. This demo does not expose a network endpoint.

## Use in your own application

Start with the [POM](pom.xml) and [configuration](src/main/resources/application.properties). Use `redis.consistency`, match cache names and keys across reads and writes, and put the cache advice outside the transaction advice. The callback in the example only controls the race and can be omitted in your service.

This example covers a delayed fill after a successful write. A gap remains between database commit and Redis completion. See the [single-key contract](../../docs/consistency-contract-zh.md), [two-JVM MySQL lab](../../labs/cache-lab/README.md) and [monitoring guide](../../monitoring/README.md) in Chinese for other scenarios.
