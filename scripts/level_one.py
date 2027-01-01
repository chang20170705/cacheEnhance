"""Reproduce slow reads, writer lock observations and post-write requests using public cache proxies."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import signal
import uuid

from compare import ISOLATIONS, ROOT, STACKS, run
from stacks import VERSIONS

CONTROLS = ("caffeine", "ehcache", "spring-redis-sync")
LOCAL = ("caffeine-sync", "ehcache-sync")
LOCKING = ("spring-redis-locking-sync", "spring-redis-tx-inner-locking-sync")
COLUMNS = ("provider isolation round topology operation key_scope waiter ordering r2_phase r2_evidence "
           "db after_writer r1 r2 after_race next reloads second after_reads").split()


def providers(stack):
    return CONTROLS + LOCAL + (LOCKING if stack == "spring6" else ())


def expected_keys(stack, rounds):
    if stack not in STACKS or type(rounds) is not int or not 1 <= rounds <= 10:
        raise ValueError("Invalid stack or number of rounds")
    return {(p, isolation, str(n), topology, op, scope, waiter)
            for p in providers(stack) for isolation in ISOLATIONS for n in range(1, rounds + 1)
            for topology in (("same_jvm", "two_jvms") if p.startswith("spring-redis") else ("same_jvm",))
            for op in ("PUT", "EVICT")
            for scope, waiter in (("same", "no"), ("same", "yes"), ("different", "no"))}


def outcome(r):
    """A read admitted before writer completion may still return A. A later request cannot."""
    order = r["ordering"]
    if order not in ("writer_first", "blocked_on_reader", "redis_lock_wait"):
        raise ValueError("Missing positive evidence for writer order")
    if r["topology"] == "two_jvms" and order == "blocked_on_reader":
        raise ValueError("A writer in another JVM cannot wait on R1's JVM monitor")
    if r["r1"] != "A" or r["db"] != "B":
        raise ValueError("The required old read and committed write did not occur")
    if r["waiter"] == "no":
        if any(r[f] != "-" for f in ("r2_phase", "r2_evidence", "r2")):
            raise ValueError("Unexpected second reader")
    else:
        if (r["r2_phase"] != ("after_t2" if order == "writer_first" else "before_t2")
                or r["r2_evidence"] not in ("returned", "blocked_on_reader", "redis_lock_wait")
                or r["r2"] not in ("A", "B")):
            raise ValueError("Missing or inconsistent waiter evidence")
    if (r["reloads"] not in ("0", "1", "2") or any(r[f] not in ("A", "B", "MISS")
            for f in ("after_writer", "after_race", "after_reads")) or any(
            r[f] not in ("A", "B") for f in ("next", "second"))):
        raise ValueError("Malformed observations")
    if r["r2_phase"] == "after_t2" and r["r2"] != "B":
        return "counterexample"
    # For PUT the implementation should publish B. EVICT must remove the key, though a
    # racing waiter may already have repopulated it by the time the observer checks.
    expected = "B" if r["operation"] == "PUT" else "MISS"
    after = (expected, "B") if r["waiter"] == "yes" else (expected,)
    at_write = (expected,) if order == "writer_first" else after
    if (r["after_writer"] not in at_write or r["after_race"] not in after
            or r["reloads"] != ("1" if r["after_race"] == "MISS" else "0")
            or any(r[f] != "B" for f in ("next", "second", "after_reads"))):
        return "counterexample"
    return "consistent"


def check_rows(path, stack, rounds):
    pending = expected_keys(stack, rounds)
    totals = Counter()
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        if reader.fieldnames != COLUMNS:
            raise ValueError("Invalid level-one header")
        for row in reader:
            key = tuple(row[field] for field in COLUMNS[:7])
            if key not in pending or None in row or None in row.values():
                raise ValueError(f"Duplicate, unexpected or incomplete row {key}")
            pending.remove(key)
            result = outcome(row)
            name, _, _, topology, _, scope, waiter = key
            totals[name, topology, scope, row["ordering"], result] += 1
            # Keep the fixed positive and negative controls separate from the value oracle.
            if scope == "different":
                if name in LOCKING and row["ordering"] != "redis_lock_wait":
                    raise ValueError(f"Expected cache-wide Redis lock wait: {key}")
                if result != "consistent":
                    raise ValueError(f"Unrelated write produced incorrect results: {key}")
                continue
            if name in CONTROLS:
                if result != "counterexample" or row["ordering"] != "writer_first":
                    raise ValueError(f"Control did not reproduce the stale fill: {key}")
                if (row["after_writer"] != ("B" if row["operation"] == "PUT" else "MISS")
                        or row["reloads"] != "0" or any(row[f] != "A" for f in
                                                        ("after_race", "next", "second", "after_reads"))):
                    raise ValueError(f"Control produced a different failure: {key}")
            else:
                proof = "blocked_on_reader" if name in LOCAL else "redis_lock_wait"
                if (row["ordering"] != proof or result != "consistent"
                        or (waiter == "yes" and row["r2_evidence"] != proof)):
                    raise ValueError(f"Failed lock or data assertion: {row}")
    if pending:
        raise ValueError(f"Missing {len(pending)} observations, e.g. {min(pending)}")
    for key, count in sorted(totals.items()):
        print(*key, count, sep="\t")
    print(f"Verified {sum(totals.values())} observations including stale-fill controls")
    return totals


def check_versions(status):
    stack = status["stack"]
    if stack not in STACKS or status["providers"] != list(providers(stack)):
        raise ValueError("Invalid stack or provider scope")
    required = {k: v for k, v in VERSIONS[stack].items() if k not in ("junit-jupiter-api", "mybatis-spring")}
    required.update(caffeine="2.9.3" if stack == "spring5" else "3.2.4",
                    ehcache="3.10.8" if stack == "spring5" else "3.10.9")
    actual = status["versions"]
    if (any(actual.get(k) != v for k, v in required.items()) or not actual.get("java", "").startswith("17.")
            or not actual.get("mysql", "").startswith("8.4.") or not actual.get("redis", "").startswith("7.")):
        raise ValueError(f"Unexpected versions for {stack}: {actual}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stack", choices=STACKS, default="spring5")
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--check", type=Path, help="verify archived data without starting Docker")
    args = parser.parse_args()
    if args.check:
        status = json.loads((args.check / "status.json").read_text(encoding="utf-8"))
        if status.get("state") != "passed" or not status.get("run_id") or not status.get("end"):
            raise ValueError("Require complete level-one evidence")
        check_versions(status)
        check_rows(args.check / "level-one.csv", status["stack"], status["rounds"])
        return
    expected_keys(args.stack, args.rounds)
    marker = uuid.uuid4().hex
    out = (args.out or ROOT / "labs/results" / ("level-one-" + marker)).resolve()
    out.mkdir(parents=True, exist_ok=False)
    path = out / "status.json"
    status = dict(run_id=marker, stack=args.stack, state="running", rounds=args.rounds,
                  providers=list(providers(args.stack)), start=datetime.now(timezone.utc).isoformat())
    path.write_text(json.dumps(status, indent=2) + "\n")
    print("Level-one evidence:", out, flush=True)
    try:
        status["versions"] = run(out, status["providers"], args.rounds, marker, STACKS[args.stack], "LevelOneTest")
        check_versions(status)
        check_rows(out / "level-one.csv", args.stack, args.rounds)
        status["state"] = "passed"
    finally:
        if status["state"] == "running":
            status["state"] = "failed"
        status["end"] = datetime.now(timezone.utc).isoformat()
        path.write_text(json.dumps(status, indent=2) + "\n")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
