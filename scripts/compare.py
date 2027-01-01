"""Run the same black-box schedules through real cache proxies using isolated Redis and MySQL."""
import argparse
from contextlib import ExitStack
import csv
from datetime import datetime, timezone
import json
import os
import re
from pathlib import Path
import signal
import uuid
import xml.etree.ElementTree as ET

from lab import ROOT, container, docker, execute, mysql, wait_for

SHARED = ("spring-redis", "spring-redis-sync", "spring-redis-tx", "spring-redis-tx-inner",
          "spring-redis-locking-sync", "spring-redis-tx-inner-locking-sync", "redisson", "redisson-sync",
          "jetcache", "jetcache-protected", "cacheenhance")
LOCAL = ("caffeine", "caffeine-sync", "ehcache", "ehcache-sync")
SCENARIOS = ("SEQUENTIAL_PUT", "SEQUENTIAL_EVICT", "SLOW_PUT", "SLOW_EVICT", "LATE_READER", "ROLLBACK", "COMMIT_ERROR")
ISOLATIONS = ("READ_COMMITTED", "REPEATABLE_READ")
LAB = ROOT / "labs/provider-comparison"


STACKS = {
    "spring5": ["-Dmaven.compiler.release=8"],
    "spring6": [
        "-Dspring.boot.version=3.5.16",
        "-Dspring.framework.version=6.2.19",
        "-Djetcache.version=2.7.9",
        "-Dredisson.version=4.9.0",
        "-Dcompare.redis.version=3.5.13",
        "-Dcompare.caffeine.version=3.2.4",
        "-Dcompare.ehcache.version=3.10.9",
        "-Dmaven.compiler.release=17",
        "-Dmaven.compiler.parameters=true",
        "-Djunit.version=5.12.2",
        "-Dcompare.spring6=true",
    ],
}


def run(out, providers, rounds, marker, flags):
    with ExitStack() as stack:
        redis, port = stack.enter_context(container("redis:7-alpine", 6379, "redis-server", "--save", "",
                                                    "--appendonly", "no"))
        wait_for(["exec", redis, "redis-cli", "ping"], "PONG")
        server = docker("exec", redis, "redis-cli", "INFO", "server")
        redis_version = next(line.split(":")[1] for line in server.splitlines() if line.startswith("redis_version:"))
        env = dict(os.environ, CACHE_LAB_MODE="compare", CACHE_LAB_OUT=str(out), CACHE_LAB_ROUNDS=str(rounds),
                   CACHE_COMPARE_PROVIDERS=",".join(providers), JETCACHE_REDIS_URI=f"redis://127.0.0.1:{port}/0")
        env["JAVA_TOOL_OPTIONS"] = (env.get("JAVA_TOOL_OPTIONS", "") + " -XX:ActiveProcessorCount=4").strip()
        mysql(stack, env)
        execute(["mvn", "-B", "-ntp", "-f", "backend/JetCacheEnhancerProject/pom.xml", "-Pcomparison",
                 "-pl", ":provider-comparison", "-am", *flags,
                 "-Dtest=ComparisonTest", "-Dsurefire.failIfNoSpecifiedTests=false",
                 f"-DcacheEnhance.comparisonId={marker}", "clean", "test"], env, 1800)
    report, = (LAB / "target/surefire-reports").glob("TEST-*.ComparisonTest.xml")
    suite = ET.parse(report).getroot()
    token = suite.find("./properties/property[@name='cacheEnhance.comparisonId']")
    if (token is None or token.get("value") != marker or suite.get("tests") != "1"
            or any(suite.get(k) != "0" for k in ("errors", "failures", "skipped"))):
        raise ValueError("Missing, skipped, stale or unsuccessful comparison")
    classpath = suite.find("./properties/property[@name='java.class.path']").get("value").split(os.pathsep)
    versions = {"redis": redis_version, "mysql": (out / "mysql-version.txt").read_text().strip(),
                "java": suite.find("./properties/property[@name='java.version']").get("value")}
    for artifact in ("spring-core", "spring-data-redis", "lettuce-core", "spring-boot", "redisson",
                     "jetcache-core", "caffeine", "ehcache", "mysql-connector-j"):
        jar, = [Path(f).name for f in classpath if re.fullmatch(artifact + r"-\d.*\.jar", Path(f).name)]
        versions[artifact] = jar[len(artifact)+1:-4]
    return versions


# These are observable scenario checks, independent of the provider name. A passed scenario
# is not a blanket grade: the shared suite does not cover every transaction or recovery path.
FIELDS = ("provider isolation round scenario ordering db after_writer after_race next reloads "
          "second after_reads r1 r2 r2_window").split()
ORDER = {"SEQUENTIAL_PUT": "serial", "SEQUENTIAL_EVICT": "serial", "ROLLBACK": "rollback_only",
         "COMMIT_ERROR": "after_commit_error", "REVERSE": "commit_BC_finish_CB"}
RACE = {"SLOW_PUT", "SLOW_EVICT", "LATE_READER"}


def outcome(row):
    scenario = row["scenario"]
    order = row["ordering"]
    truth = {"ROLLBACK": "A", "REVERSE": "C"}.get(scenario, "B")
    if row["db"] != truth:
        raise ValueError("Database did not reach the requested state")
    racing = scenario in RACE
    pending = order in ("writer_pending", "blocked_on_reader", "redis_lock_wait")
    if (not racing and order != ORDER[scenario]) or (racing and order != "writer_first" and not pending):
        raise ValueError("Invalid schedule")
    has_r2 = scenario == "LATE_READER" and not pending
    if (row["r1"] not in (("A", "B") if racing else ("-",))
            or row["r2"] not in (("A", "B") if has_r2 else ("-",))
            or row["r2_window"] not in (("returned", "pending") if has_r2 else ("-",))):
        raise ValueError("Missing or unexpected reader result")
    if pending != (row["after_writer"] == "PENDING"):
        raise ValueError("Contradictory observation of writer completion")
    if (any(row[k] not in ("A", "B", "C", "MISS") for k in ("after_race", "after_reads"))
            or row["after_writer"] not in ("A", "B", "C", "MISS", "PENDING")
            or row["next"] not in ("A", "B", "C") or row["second"] not in ("A", "B", "C")
            or row["reloads"] not in ("0", "1", "2")):
        raise ValueError("Malformed cache observations")
    # A cold post-race cache needs exactly one load across the two final requests.
    expected_loads = "1" if row["after_race"] == "MISS" else "0"
    if (row["after_race"] not in (truth, "MISS") or row["reloads"] != expected_loads
            or any(row[k] != truth for k in ("next", "second", "after_reads"))
            or row["r2"] not in ("-", truth)):
        return "counterexample"
    if not pending:
        if scenario in ("SEQUENTIAL_EVICT", "SLOW_EVICT", "LATE_READER") and row["after_writer"] != "MISS":
            return "counterexample"
        # In REVERSE one writer is still in flight at that checkpoint.
        if scenario != "REVERSE" and row["after_writer"] not in (truth, "MISS"):
            return "counterexample"
    if scenario == "SEQUENTIAL_EVICT" and row["after_race"] != "MISS":
        return "counterexample"
    if not racing and row["after_writer"] != row["after_race"] and scenario != "REVERSE":
        raise ValueError("Cache changed without an intervening operation")
    if pending:
        if order == "blocked_on_reader":
            return "serialized"
        return "redis_lock_wait" if order == "redis_lock_wait" else "inconclusive"
    return "ok"


def summarize(path, providers, rounds):
    if (not providers or len(set(providers)) != len(providers) or not set(providers) <= set(SHARED + LOCAL)
            or type(rounds) is not int or not 1 <= rounds <= 10):
        raise ValueError("Invalid comparison scope")
    pending = {(provider, iso, str(n), scenario)
               for provider in providers for iso in ISOLATIONS for n in range(1, rounds + 1)
               for scenario in SCENARIOS + (("REVERSE",) if provider in SHARED else ())}
    counts = {}
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        if reader.fieldnames != FIELDS:
            raise ValueError("Invalid comparison header")
        for row in reader:
            key = tuple(row[f] for f in FIELDS[:4])
            if key not in pending or None in row or None in row.values():
                raise ValueError(f"Unexpected, duplicate or incomplete observation: {key}")
            pending.remove(key)
            result = outcome(row)
            cell = counts.setdefault((row["provider"], row["scenario"]), {})
            cell[result] = cell.get(result, 0) + 1
    if pending:
        raise ValueError(f"Missing {len(pending)} observations, e.g. {min(pending)}")
    names = SCENARIOS + ("REVERSE",)
    print("provider", *names, sep="\t")
    for provider in providers:
        values = []
        for scenario in names:
            cell = counts.get((provider, scenario), {})
            values.append("/".join(f"{k}={v}" for k, v in sorted(cell.items())) or "n/a")
        print(provider, *values, sep="\t")
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--check", type=Path, help="check and summarize an existing evidence directory without Docker")
    parser.add_argument("--stack", choices=STACKS, default="spring5")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--providers", nargs="+", choices=SHARED + LOCAL, default=SHARED + LOCAL)
    args = parser.parse_args()
    if args.check:
        evidence = json.loads((args.check / "status.json").read_text(encoding="utf-8"))
        if (evidence.get("state") != "completed" or not evidence.get("end")
                or not evidence.get("versions") or evidence.get("stack") not in STACKS):
            parser.error("A completed comparison and version manifest are required")
        summarize(args.check / "compare.csv", evidence["providers"], evidence["rounds"])
        return
    if not 1 <= args.rounds <= 10 or len(set(args.providers)) != len(args.providers):
        parser.error("Choose 1..10 rounds and supply each provider at most once")
    marker = uuid.uuid4().hex
    out = (args.out or ROOT / "labs/results" / ("compare-" + marker)).resolve()
    out.mkdir(parents=True, exist_ok=False)
    status = dict(state="running", run_id=marker, start=datetime.now(timezone.utc).isoformat(),
                  rounds=args.rounds, providers=args.providers, stack=args.stack)
    path = out / "status.json"
    path.write_text(json.dumps(status, indent=2) + "\n")
    print("Comparison evidence:", out, flush=True)
    try:
        status["versions"] = run(out, args.providers, args.rounds, marker, STACKS[args.stack])
        summarize(out / "compare.csv", args.providers, args.rounds)
        status["state"] = "completed"
    finally:
        if status["state"] == "running":
            status["state"] = "failed"
        status["end"] = datetime.now(timezone.utc).isoformat()
        path.write_text(json.dumps(status, indent=2) + "\n")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
