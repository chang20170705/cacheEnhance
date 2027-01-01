"""Require fresh, complete evidence for the single-key consistency levels in docs/capabilities-zh.md."""
from collections import Counter
import csv
from datetime import datetime, timezone
import json
import os
import re

from stacks import VERSIONS

# Minimum executions for each named method. Parameterized and repeated tests count individually.
REQUIRED = {
    0: {
        "RedisConsistencySpringBootUsageTest#serviceCachedAndCacheUpdateUseConsistencyCache": 1,
        "RedisConsistencySpringBootUsageTest#serviceCacheInvalidateRemovesCachedValue": 1,
    },
    1: {
        "TransactionReviewTest#compareStaleFill": 1,
        "RedisLuaIntegrationTest#casPutReadLoadConflictDoesNotWriteValue": 1,
        "RedisLuaIntegrationTest#missingVersionDoesNotMatchInitialSnapshot": 1,
        "SharedLoadIntegrationTest#committedInvalidationDoesNotShareAnOldLoad": 5,
        "DirectPutInLoaderTest#explicitWriteTakesANewVersionAndRejectsTheOlderFill": 1,
    },
    2: {
        "TransactionReviewTest#publicationWaitsForPhysicalCommit": 2,
        "TransactionReviewTest#normalReturnAfterRollbackOnlyDoesNotPublish": 1,
        "TransactionReviewTest#requiredJoiningOuterTxMustNotPublishRollback": 1,
        "TransactionReviewTest#checkedUpdateFailureInvalidatesCommittedValue": 1,
        "TransactionReviewTest#checkedFailureWithRollbackForEvictsAndReloadsOriginalValue": 1,
        "TransactionReviewTest#failedAfterCommitCallbackInvalidatesOriginalUpdateKey": 1,
        "TransactionReviewTest#exceptionalInvalidationStillRunsAfterOuterRollback": 1,
    },
    3: {
        "ScheduleAuditTest#oneReaderWithOneOrTwoWriters": 1,
        "SeededConcurrencyTest#replayMixedHistories": 1,
        "RedisScriptFailureTransactionTest#repeatedTimeoutsReportFailureEvenIfRedisExecutedTheScript": 2,
    },
}

# DB, cache before the next request, returned value, real loads, version, owners, lock wait, compensation.
MYSQL = {
    "PLAIN":      ("B", "A",    "A", "0", "",  "0", "false", "false"),
    "UPDATE":     ("B", "B",    "B", "0", "1", "0", "false", "false"),
    "INVALIDATE": ("B", "MISS", "B", "1", "1", "0", "false", "false"),
    "ROLLBACK":   ("A", "A",    "A", "0", "1", "0", "false", "false"),
    "LOCK_WAIT":  ("C", "MISS", "C", "1", "4", "0", "true",  "false"),
    "CRASH":      ("B", "A",    "A", "0", "0", "0", "false", "true"),
}


def validate_mysql(rows):
    fields = "db cache_before_read next_read reloads version owners lock_observed compensated".split()
    pending = {(iso, scenario) for iso in ("READ_COMMITTED", "REPEATABLE_READ") for scenario in MYSQL}
    for row in rows:
        key = row.get("isolation"), row.get("scenario")
        if key not in pending or None in row:
            raise ValueError(f"Unexpected or duplicate MySQL result {key}")
        pending.remove(key)
        actual = tuple(row.get(f) for f in fields)
        if actual != MYSQL[key[1]]:
            raise ValueError(f"MySQL {key}: expected {MYSQL[key[1]]}, got {actual}")
    if pending:
        raise ValueError(f"Missing MySQL controls: {sorted(pending)}")


def validate_transport(rows):
    if [row.get("scenario") for row in rows] != ["timeout_retry", "reconnect"]:
        raise ValueError("Expected one actual timeout/retry followed by one reconnect")
    version = rows[0].get("version", "")
    if (not version or not version.isdecimal() or int(version) <= 1 or rows[1].get("version") != version
            or [row.get("cache") for row in rows] != ["absent", "B"]
            or any(None in r or not (r.get("elapsed_ms") or "").isdecimal() for r in rows)):
        raise ValueError(f"Invalid timeout/reconnect observations: {rows}")


def lab_rows(directory, mode):
    result = directory / mode
    status = json.loads((result / "status.json").read_text(encoding="utf-8"))
    if status.get("mode") != mode or status.get("state") != "passed" or not status.get("end"):
        raise ValueError(f"Missing passing result for {mode}")
    with (result / (mode + ".csv")).open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream, strict=True))


def check_methods(counts):
    for level, methods in REQUIRED.items():
        for name, minimum in methods.items():
            if counts.get(name, 0) < minimum:
                raise ValueError(f"Level {level} requires {minimum} execution(s) of {name}")


def check_experiments(model, probes):
    if model.count("Model and Redis histories agree: 1700") != 1:
        raise ValueError("Missing independent model comparison for 1700 schedules")
    for order in ("BC", "CB"):
        witness = (f"begin=BC commit={order} finish={order[::-1]} owners=0/1/2/1/0 "
                   f"R1=A R2={order[0]} staleFill=miss reloads=1 truth=hit={order[1]}")
        if sum(s.startswith("PROBE 4 JVMs ") and s.endswith(witness) for s in probes) != 1:
            raise ValueError(f"Missing or duplicate four-JVM observation for {order}")
    for prefix in ("PROBE Reader JVM 6/6:", "PROBE Controls 6/6:", "PROBE 40 waves x 24 requests, 40 actual loads"):
        if not any(s.startswith(prefix) for s in probes):
            raise ValueError(f"Missing cross-process control: {prefix}")


def verified_versions(directory, stack, versions):
    actual = dict(versions)
    for mode in ("mysql", "transport"):
        data = json.loads((directory / mode / "runtime.json").read_text(encoding="utf-8"))
        expected = {k: v for k, v in VERSIONS[stack].items() if k != "spring-data-redis"}
        if data["stack"] != stack or data["versions"] != expected:
            raise ValueError(f"{mode} did not run with the expected {stack} dependencies")
        actual.update(data["versions"])
    if actual != VERSIONS[stack]:
        raise ValueError(f"Missing runtime evidence for {stack}")
    return actual


def write_report(directory, run_id, cases, model, probes, mutations, stack, versions):
    """Called only after the same run's clean Maven build, model, JVM probe and mutations pass."""
    mysql = lab_rows(directory, "mysql")
    transport = lab_rows(directory, "transport")
    validate_mysql(mysql)
    validate_transport(transport)
    counts = Counter(c.get("classname").split(".")[-1] + "#" + c.get("name").split("(")[0] for c in cases)
    check_methods(counts)
    seeded = [s for c in cases if c.get("classname").endswith(".SeededConcurrencyTest")
              for s in c.findtext("system-out", "").splitlines()
              if re.fullmatch(r"SEEDED seed=-?\d+ cases=96 controls=2 warm=48 cold=48 fresh=\d+ absent=\d+", s)]
    if len(seeded) != 1:
        raise ValueError("Expected 96 seeded histories and 2 controls, not a filtered replay")
    check_experiments(model, probes)
    expected = {prefix + str(n) for prefix, size in (("C", 7), ("L", 1), ("T", 4), ("F", 4), ("R", 2))
                for n in range(1, size + 1)}
    detected = [row[0] for row in mutations if row[2] == "DETECTED" and row[4] > 0]
    if not expected.issubset(detected) or len(set(detected)) != len(mutations):
        raise ValueError("Missing, duplicate or undetected protocol mutations")
    report = dict(
        stack=stack, versions=verified_versions(directory, stack, versions),
        run_id=run_id, completed_at=datetime.now(timezone.utc).isoformat(), github_sha=os.getenv("GITHUB_SHA"),
        scope="redis.consistency single key, primary reads, successful cache finalization",
        highest_verified_level=max(REQUIRED),
        levels=[dict(level=level, status="passed", executions={n: counts[n] for n in methods})
                for level, methods in REQUIRED.items()] + [
            dict(level=4, status="unsupported", reason="CRASH: DB=B, cache=A, next=A before explicit compensation")],
        test_executions=len(cases), seeded=seeded[0], mutations=detected,
        model=[s for s in model if s.startswith("Model and Redis histories agree:")],
        probes=[s for s in probes if s.startswith("PROBE ")], mysql=mysql, transport=transport)
    path = directory / "capabilities.json"
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Single-key consistency: levels 0-3 passed, level 4 unsupported (explicit compensation). {path}")
