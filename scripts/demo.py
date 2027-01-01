"""Build fresh project jars, then run the standalone Spring Boot consumer against them."""
from pathlib import Path
import os
import signal
from tempfile import TemporaryDirectory
import uuid
import xml.etree.ElementTree as ET

from lab import ROOT, container, execute, wait_for


def maven(repository, pom, *goals, env=None):
    # Maven 3.9 can reuse the user's dependency cache as a read-only tail.
    command = ["mvn", "-B", "-ntp", f"-Dmaven.repo.local={repository}",
               f"-Dmaven.repo.local.tail={Path.home() / '.m2/repository'}",
               "-Dmaven.compiler.release=8", "-f", str(pom), *goals]
    execute(command, env or os.environ, timeout=1200)


def verify_consumer(repository, example):
    with container("redis:7-alpine", 6379, "redis-server", "--save", "", "--appendonly", "no") as (cid, port):
        wait_for(["exec", cid, "redis-cli", "ping"], "PONG")
        env = dict(os.environ, JETCACHE_REDIS_URI=f"redis://127.0.0.1:{port}/0")
        run = uuid.uuid4().hex
        maven(repository, example / "pom.xml", f"-DcacheEnhance.demoId={run}", "clean", "test", env=env)
        report = example / "target/surefire-reports/TEST-example.cache.CacheDemoTest.xml"
        suite = ET.parse(report).getroot()
        marker = suite.find("./properties/property[@name='cacheEnhance.demoId']")
        if (marker is None or marker.get("value") != run or suite.get("tests") != "1"
                or any(suite.get(k) != "0" for k in ("failures", "errors", "skipped"))):
            raise RuntimeError("Missing or invalid demo results")
        # A cached build from the user's regular Maven repository must not pass this check.
        cp = suite.find("./properties/property[@name='java.class.path']").get("value").split(os.pathsep)
        for module in ("jetcache-enhancer-core", "jetcache-enhancer-redis-common", "jetcache-redis-consistency-enhancer"):
            local = (repository / "com/qingteng/cacheenhance" / module).resolve()
            if not any(local in Path(item).resolve().parents and item.endswith(".jar") for item in cp):
                raise RuntimeError(f"Demo did not load the newly built {module} jar")


def main():
    with TemporaryDirectory(prefix="cacheenhance-demo-") as tmp:
        repository = Path(tmp) / "repository"
        maven(repository, ROOT / "backend/JetCacheEnhancerProject/pom.xml",
              "-pl", ":jetcache-redis-consistency-enhancer", "-am", "-DskipTests", "clean", "install")
        verify_consumer(repository, ROOT / "examples/spring-boot-demo")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
