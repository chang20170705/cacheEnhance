"""Opt-in CacheEnhance labs. Never attach to an existing Redis or MySQL instance."""
import argparse
import csv
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import time
import uuid
import xml.etree.ElementTree as ET

from stacks import RELEASE, check_runtime, maven_args

ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / "labs/cache-lab"
MODES = ("benchmark", "memory", "multi", "mysql", "transport", "soak")


def docker(*args, stdin=None, timeout=60, env=None):
    return subprocess.check_output(["docker", *args], input=stdin, text=True, timeout=timeout, env=env).strip()


@contextmanager
def container(image, port, *args, options=(), env=None):
    # Use Docker-assigned loopback ports. Only remove containers created by this invocation.
    cid = docker("create", "--label", "cacheenhance=lab", "--publish", f"127.0.0.1::{port}",
                 *options, image, *args, timeout=300, env=env)
    try:
        docker("start", cid)
        binding = docker("port", cid, f"{port}/tcp")
        host, number = binding.split(":")
        if host != "127.0.0.1" or not number.isdigit():
            raise RuntimeError(f"Unexpected port mapping for {image}")
        yield cid, int(number)
    finally:
        docker("rm", "-f", "-v", cid)


def wait_for(command, expected, timeout=100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = subprocess.run(["docker", *command], text=True, capture_output=True, timeout=10)
        if result.returncode == 0 and result.stdout.strip() == expected:
            return
        time.sleep(0.5)
    raise TimeoutError("Container failed its readiness check")


def mysql(stack, env):
    user = "lab"
    secret = secrets.token_hex(20)
    image = "mysql:8.4"
    cid, port = stack.enter_context(container(
        image, 3306, options=("-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_DATABASE=lab",
        "-e", f"MYSQL_USER={user}", "-e", "MYSQL_PASSWORD"),
        env=dict(os.environ, MYSQL_ROOT_PASSWORD=secrets.token_hex(24), MYSQL_PASSWORD=secret)))
    # The bootstrap server uses only a socket. Wait for the real TCP server.
    client = ["exec", cid, "sh", "-c",
              'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -u"$MYSQL_USER" -Nse "SELECT 1" lab']
    wait_for(client, "1", 180)
    if env["CACHE_LAB_MODE"] == "mysql":
        # Only these views are needed to prove an actual InnoDB wait.
        grant = "".join(f"GRANT SELECT ON performance_schema.{view} TO 'lab'@'%';\n"
                        for view in ("data_locks", "data_lock_waits", "threads"))
        docker("exec", "-i", cid, "sh", "-c", 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot', stdin=grant)
    env.update(CACHE_LAB_DB_USER=user, CACHE_LAB_DB_PASSWORD=secret,
               CACHE_LAB_JDBC_URL=f"jdbc:mysql://127.0.0.1:{port}/lab?sslMode=DISABLED&allowPublicKeyRetrieval=true&serverTimezone=UTC")


def execute(command, env, timeout):
    with subprocess.Popen(command, env=env, cwd=ROOT, start_new_session=True) as proc:
        try:
            if proc.wait(timeout=timeout):
                raise subprocess.CalledProcessError(proc.returncode, command)
        except BaseException:
            # A probe can own several JVMs. Terminate just this process group.
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise


def run(args, out):
    run_id = uuid.uuid4().hex
    db = args.mode in ("mysql", "soak")
    with ExitStack() as stack:
        redis, port = stack.enter_context(container("redis:7-alpine", 6379,
                                                   "redis-server", "--save", "", "--appendonly", "no"))
        wait_for(["exec", redis, "redis-cli", "ping"], "PONG")
        env = dict(os.environ, CACHE_LAB_MODE=args.mode, CACHE_LAB_OUT=str(out),
                   CACHE_LAB_KEYS=str(args.keys), CACHE_LAB_ROUNDS=str(args.rounds),
                   CACHE_LAB_THREADS=str(args.threads), CACHE_LAB_OPS=str(args.ops),
                   CACHE_LAB_SECONDS=str(args.seconds), JETCACHE_REDIS_URI=f"redis://127.0.0.1:{port}/0")
        env["JAVA_TOOL_OPTIONS"] = (env.get("JAVA_TOOL_OPTIONS", "") + " -XX:ActiveProcessorCount=4").strip()
        info = docker("exec", redis, "redis-cli", "info", "server")
        env["CACHE_LAB_REDIS_ID"] = next(x.split(":")[1] for x in info.splitlines() if x.startswith("run_id:"))
        if db:
            mysql(stack, env)
        command = ["mvn", "-B", "-ntp", "-f", "backend/JetCacheEnhancerProject/pom.xml",
                   "-Plab", "-pl", ":cache-lab", "-am", *maven_args(args.stack),
                   "-Dtest=LabTest", "-Dsurefire.failIfNoSpecifiedTests=false",
                   f"-DcacheEnhance.labId={run_id}", "clean", "test"]
        execute(command, env, (args.seconds if args.mode == "soak" else 0) + 1800)
        reports = list((LAB / "target/surefire-reports").glob("TEST-*.LabTest.xml"))
        if len(reports) != 1:
            raise RuntimeError("Missing lab execution report")
        suite = ET.parse(reports[0]).getroot()
        marker = suite.find("./properties/property[@name='cacheEnhance.labId']")
        if (marker is None or marker.get("value") != run_id or suite.get("tests") != "1"
                or any(suite.get(k) != "0" for k in ("failures", "errors", "skipped"))):
            raise RuntimeError("Stale, skipped or failed lab")
        versions = check_runtime(suite, args.stack, "mybatis-spring")
        (out / "runtime.json").write_text(json.dumps(dict(stack=args.stack, versions=versions), indent=2) + "\n")
        with (out / (args.mode + ".csv")).open(newline="") as results:
            rows = list(csv.DictReader(results))
        expected = {"benchmark": 18 * args.rounds, "multi": 6 * args.rounds,
                    "mysql": 12, "memory": 3, "transport": 2}
        if not rows or len(rows) != expected.get(args.mode, len(rows)):
            raise RuntimeError(f"Unexpected number of result rows for {args.mode}: {len(rows)}")
        if args.mode == "soak" and int(rows[-1]["elapsed_s"]) < args.seconds:
            raise RuntimeError("Soak ended before the requested duration")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=MODES)
    parser.add_argument("--stack", choices=RELEASE, default="spring5")
    parser.add_argument("--out", type=Path, help="new output directory")
    parser.add_argument("--ops", type=int, default=5000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--keys", type=int, default=10000)
    parser.add_argument("--seconds", type=int, default=86400, help="soak duration")
    args = parser.parse_args()
    if args.mode == "benchmark" and args.ops < 100:
        parser.error("Benchmark needs at least 100 operations")
    if not (2 <= args.threads <= 128 and args.threads <= args.ops <= 5000000 and
            1 <= args.keys <= 1000000 and 1 <= args.rounds <= 100 and args.seconds > 0):
        parser.error("Check threads (2..128), ops, keys, rounds and duration")
    start = datetime.now(timezone.utc)
    out = (args.out or ROOT / "labs/results" / f"{start:%Y%m%d-%H%M%S}-{args.mode}").resolve()
    out.mkdir(parents=True, exist_ok=False)
    record = dict(mode=args.mode, start=start.isoformat(), state="running", pid=os.getpid())
    if args.mode in ("benchmark", "multi"):
        record.update(threads=args.threads, ops=args.ops, rounds=args.rounds)
    elif args.mode == "memory":
        record.update(keys=args.keys)
    elif args.mode == "soak":
        record.update(seconds=args.seconds)
    path = out / "status.json"
    path.write_text(json.dumps(record, indent=2))
    print("Results in", out, flush=True)
    try:
        run(args, out)
        record["state"] = "passed"
    finally:
        if record["state"] == "running":
            record["state"] = "failed"
        record["end"] = datetime.now(timezone.utc).isoformat()
        path.write_text(json.dumps(record, indent=2) + "\n")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
