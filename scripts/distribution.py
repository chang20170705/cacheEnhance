"""Build a local, unsigned 0.2.0 candidate without editing the development tree or publishing."""
import argparse
import hashlib
import os
from pathlib import Path
import shutil
import signal
import tempfile
import uuid
from zipfile import ZipFile, ZIP_DEFLATED

from demo import maven, verify_consumer
from lab import ROOT, container, wait_for
from verify import check_reports

VERSION = "0.2.0"
GROUP = Path("com/qingteng/cacheenhance")
PARENT = "JetCacheEnhancerProject"
MODULES = (PARENT, "jetcache-enhancer-core", "jetcache-enhancer-redis-common",
           "jetcache-redis-consistency-enhancer", "jetcache-cached-auto-refresh")
NOTICES = ("LICENSE", "NOTICE", "LICENSES/Apache-2.0.txt")


def prepare(work):
    for directory in ("backend", "examples/spring-boot-demo", "LICENSES"):
        shutil.copytree(ROOT / directory, work / directory,
                        ignore=shutil.ignore_patterns("target", ".env*", "*.log", ".idea"))
    for file in ("LICENSE", "NOTICE"):
        shutil.copy2(ROOT / file, work / file)
    for pom in work.rglob("pom.xml"):
        source = pom.read_text(encoding="utf-8")
        old = f"<version>{VERSION}-SNAPSHOT</version>"
        if source.count(old) != 1:
            raise ValueError(f"Review release version in {pom}")
        pom.write_text(source.replace(old, f"<version>{VERSION}</version>"), encoding="utf-8")


def build(work, repository):
    with container("redis:7-alpine", 6379, "redis-server", "--save", "", "--appendonly", "no") as (cid, port):
        wait_for(["exec", cid, "redis-cli", "ping"], "PONG")
        run_id = uuid.uuid4().hex
        env = dict(os.environ, JETCACHE_REDIS_URI=f"redis://127.0.0.1:{port}/0",
                   JETCACHE_REDIS_INTEGRATION="true", JETCACHE_REDIS_KEY_PREFIX=f"it:release:{run_id}:")
        maven(repository, work / "backend" / PARENT / "pom.xml", "-Pdistribution",
              f"-DcacheEnhance.verificationId={run_id}", "clean", "install", env=env)
        check_reports(run_id, work / "backend")
    verify_consumer(repository, work / "examples/spring-boot-demo")


def collect(repository, bundle):
    for module in MODULES:
        directory = GROUP / module / VERSION
        dest = bundle / directory
        dest.mkdir(parents=True)
        suffixes = [".pom"] if module == PARENT else [".pom", ".jar", "-sources.jar", "-javadoc.jar"]
        for suffix in suffixes:
            name = f"{module}-{VERSION}{suffix}"
            artifact = dest / name
            shutil.copyfile(repository / directory / name, artifact)
            if suffix == ".pom":
                if f"<version>{VERSION}-SNAPSHOT</version>" in artifact.read_text(encoding="utf-8"):
                    raise ValueError(f"Snapshot coordinate in {name}")
                continue
            if suffix == "-javadoc.jar":
                with ZipFile(artifact, "a", compression=ZIP_DEFLATED) as jar:
                    for item in NOTICES:
                        if "META-INF/" + item not in jar.namelist():
                            jar.write(ROOT / item, "META-INF/" + item)
            with ZipFile(artifact) as jar:
                if jar.testzip() is not None:
                    raise ValueError(f"Corrupt JAR {name}")
                for item in NOTICES:
                    if jar.read("META-INF/" + item) != (ROOT / item).read_bytes():
                        raise ValueError(f"Incomplete notices in {name}")
                expected = {".jar": ".class", "-sources.jar": ".java", "-javadoc.jar": "index.html"}[suffix]
                if not any(path.endswith(expected) for path in jar.namelist()):
                    raise ValueError(f"Empty JAR {name}")


def pack(destination):
    with tempfile.TemporaryDirectory(prefix="cacheenhance-release-") as tmp:
        work = Path(tmp) / "source"
        repository = Path(tmp) / "repository"
        bundle = Path(tmp) / "candidate"
        prepare(work)
        build(work, repository)
        collect(repository, bundle)
        for file in NOTICES:
            (bundle / file).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / file, bundle / file)
        shutil.copyfile(ROOT / "docs/release-0.2.0.md", bundle / "RELEASE.md")
        paths = sorted(path for path in bundle.rglob("*") if path.is_file())
        manifest = bundle / "SHA256SUMS"
        manifest.write_text("".join(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.relative_to(bundle)}\n"
                                    for p in paths), encoding="utf-8")
        destination.parent.mkdir(parents=True, exist_ok=True)
        with ZipFile(destination, "x", compression=ZIP_DEFLATED) as archive:
            for path in paths + [manifest]:
                archive.write(path, str(path.relative_to(bundle)))
        print("Verified candidate:", destination)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--out", type=Path, default=ROOT / "target" / f"cacheenhance-{VERSION}-candidate.zip")
    target = args.parse_args().out.resolve()
    if target.exists():
        args.error("Output already exists. Specify --out with a new path")
    pack(target)
