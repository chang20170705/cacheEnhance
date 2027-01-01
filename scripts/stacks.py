"""Maven arguments and runtime checks for the two tested dependency sets."""
import os
from pathlib import Path
import re


VERSIONS = {
    "spring5": {
        "spring-core": "5.3.23", "spring-boot": "2.7.5", "spring-data-redis": "2.7.5",
        "jetcache-core": "2.7.7", "lettuce-core": "6.1.10.RELEASE", "junit-jupiter-api": "5.10.2",
        "mybatis-spring": "2.1.0",
    },
    "spring6": {
        "spring-core": "6.2.19", "spring-boot": "3.5.16", "spring-data-redis": "3.5.13",
        "jetcache-core": "2.7.9", "lettuce-core": "6.6.0.RELEASE", "junit-jupiter-api": "5.12.2",
        "mybatis-spring": "3.0.5",
    },
}
RELEASE = {"spring5": "8", "spring6": "17"}


def maven_args(stack):
    flags = ["-Dmaven.compiler.release=" + RELEASE[stack]]
    if stack == "spring6":
        # Keep the default build untouched. All Spring 6 processes, even mutants, receive these flags.
        v = VERSIONS[stack]
        flags += ["-Dmaven.compiler.parameters=true", "-Dredisson.version=4.9.0",
                  "-Dspring.boot.version=" + v["spring-boot"], "-Dspring.framework.version=" + v["spring-core"],
                  "-Dspring.data.redis.version=" + v["spring-data-redis"], "-Djetcache.version=" + v["jetcache-core"],
                  "-Djunit.version=" + v["junit-jupiter-api"], "-Dmybatis.spring.version=" + v["mybatis-spring"]]
    return flags


def check_runtime(suite, stack, *extra):
    """Read Surefire's actual class path. Optional artifacts are required only in modules that load them."""
    prop = suite.find("./properties/property[@name='java.class.path']")
    if prop is None or not prop.get("value"):
        raise ValueError("Missing runtime class path")
    names = [Path(p).name for p in prop.get("value").split(os.pathsep)]
    actual = {}
    for artifact, expected in VERSIONS[stack].items():
        jars = [name for name in names if re.fullmatch(artifact + r"-\d.*\.jar", name)]
        if not jars and artifact in ("spring-data-redis", "mybatis-spring") and artifact not in extra:
            continue
        if jars != [f"{artifact}-{expected}.jar"]:
            raise ValueError(f"{stack} expected {artifact} {expected}, found {jars}")
        actual[artifact] = jars[0][len(artifact)+1:-4]
    return actual
