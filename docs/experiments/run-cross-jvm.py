"""Run after ./scripts/test-with-redis.sh -Dmaven.compiler.release=8 clean verify."""

import argparse
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET


HERE = Path(__file__).resolve().parent
REPORTS = HERE.parents[1] / "backend/jetcache-redis-consistency-enhancer/target/surefire-reports"


def classpath():
    report = next(REPORTS.glob("TEST-*.SharedLoadIntegrationTest.xml"), None)
    if report is None:
        raise SystemExit("Run ./scripts/test-with-redis.sh -Dmaven.compiler.release=8 clean verify first")
    prop = ET.parse(report).find("./properties/property[@name='java.class.path']")
    if prop is None or not prop.get("value"):
        raise SystemExit(f"Missing java.class.path in {report}")
    return prop.get("value").rstrip(os.pathsep)


def jdk(tool):
    home = os.environ.get("JAVA_HOME")
    return str(Path(home) / "bin" / tool) if home else tool


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=30).strip()


def start_cluster(container):
    def redis(*args):
        return docker("exec", container, "redis-cli", "--raw", *args)

    docker("start", container)
    for _ in range(40):
        try:
            if redis("PING") == "PONG":
                break
        except subprocess.CalledProcessError:
            pass  # The server may still be starting.
        time.sleep(0.5)
    else:
        raise RuntimeError("Redis did not respond to PING")

    result = redis("CLUSTER", "ADDSLOTSRANGE", "0", "16383")
    if result != "OK":
        raise RuntimeError(result)
    for _ in range(40):
        info = redis("CLUSTER", "INFO").splitlines()
        if {"cluster_state:ok", "cluster_slots_ok:16384", "cluster_known_nodes:1"}.issubset(info):
            print("Redis Cluster ready, 1 node and 16384 slots", flush=True)
            break
        time.sleep(0.5)
    else:
        raise RuntimeError(f"Cluster did not become ready: {info}")

    binding = docker("port", container, "6379/tcp")
    port = re.fullmatch(r"127\.0\.0\.1:(\d+)", binding)
    run_id = re.search(r"^run_id:([0-9a-f]{40})$", redis("INFO", "server"), re.MULTILINE)
    if not port or not run_id:
        raise RuntimeError("Cannot verify local Redis port and run ID")
    return port.group(1), run_id.group(1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--release", choices=("8", "17"), default="8")
    args = parser.parse_args()
    cp = classpath()
    with tempfile.TemporaryDirectory(prefix="jetcache-probe-") as work:
        subprocess.run([jdk("javac"), "--release", args.release, "-proc:none", "-cp", cp, "-d", work,
                        str(HERE / "CrossProcessProbe.java")], cwd=work, check=True)
        # Both JVMs load this directory first. Keep the probe results visible above Lettuce debug logs.
        (Path(work) / "logback.xml").write_text(
            '<configuration><appender name="console" class="ch.qos.logback.core.ConsoleAppender">'
            '<encoder><pattern>%level %logger - %msg%n</pattern></encoder></appender>'
            '<root level="WARN"><appender-ref ref="console"/></root></configuration>',
            encoding="utf-8")
        cid = Path(work) / "redis.cid"
        try:
            docker("create", "--cidfile", str(cid), "--rm", "--publish", "127.0.0.1::6379",
                   "redis:7-alpine", "redis-server", "--cluster-enabled", "yes",
                   "--cluster-node-timeout", "1000", "--appendonly", "no", "--save", "")
            port, run_id = start_cluster(cid.read_text().strip())
            subprocess.run([jdk("java"), "-cp", work + os.pathsep + cp, "CrossProcessProbe", port, run_id],
                           cwd=work, check=True, timeout=150)
        finally:
            if cid.is_file() and cid.read_text().strip():
                docker("rm", "--force", "--volumes", cid.read_text().strip())


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
