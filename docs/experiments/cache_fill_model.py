"""Bounded, single-key cache consistency model. Python 3, no dependencies.

r/s/t: GET and snapshot, DB read, conditional fill. A hit makes s/t no-ops.
b/B/u: begin write, commit B, finish cache update. c/C/v: same for C.
Each transaction succeeds. No expiry, eviction, crash, replay, or Lua failure.
The negative controls remove only read-side checks from this model.
"""
from collections import Counter
import argparse
import csv
import sys


def histories(left=("rst", "bBu", "cCv"), trace=""):
    if not any(left):
        yield trace
    for idx, operations in enumerate(left):
        if operations:
            tail = left[:idx] + (operations[1:],) + left[idx+1:]
            yield from histories(tail, trace + operations[0])


def execute(trace, test_version=True, test_marker=True, detail=False):
    db, cached, version = "A", None, 7
    writers = {}
    for action in trace:
        if action == "r":
            miss = cached is None
            expected, busy = version, bool(writers)
        elif action == "s":
            if miss:
                loaded = db
        elif action == "t":
            if (miss and (not test_marker or not busy)
                    and (not test_version or version == expected)):
                cached = loaded
        elif action in "bc":
            version += 1
            writers[action.upper()] = (version, bool(writers))
        elif action in "BC":
            db = action
        else:
            owner = "B" if action == "u" else "C"
            begin_version, overlapping = writers.pop(owner)
            if not overlapping and begin_version == version:
                cached = owner
            else:
                cached = None
                version += 1
    if writers:
        raise ValueError(f"unclosed writes in model for {trace}: {writers}")
    if detail:
        return (db, cached or "-", "0")
    return "absent" if cached is None else "fresh" if cached == db else "stale"


def compare(path, expected):
    # Never depend on assert here. Python -O must reject incomplete evidence too.
    with open(path, encoding="utf-8", newline="") as f:
        data = csv.DictReader(f)
        if data.fieldnames != ["trace", "db", "cache", "owners"]:
            raise ValueError(f"{path}: missing or invalid schedule header")
        seen = set()
        for row in data:
            trace = row["trace"]
            if trace not in expected or trace in seen or None in row:
                raise ValueError(f"{path}:{data.line_num}: unexpected or duplicate record {trace!r}")
            seen.add(trace)
            observed = (row["db"], row["cache"], row["owners"])
            if observed != expected[trace]:
                raise ValueError(f"{trace}: Redis {observed} does not match model {expected[trace]}")
    if len(seen) != len(expected):
        raise ValueError(f"expected {len(expected)} unique schedules, found {len(seen)}")
    print("Model and Redis histories agree:", len(seen))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", nargs="?", help="ScheduleAuditTest CSV to compare with the model")
    args = parser.parse_args()
    expected = {}
    for programs, total in [(("rst", "bBu"), 20), (("rst", "bBu", "cCv"), 1680)]:
        traces = list(histories(programs))
        if len(traces) != total or len(set(traces)) != total:
            raise ValueError(f"expected {total} unique model histories")
        expected.update((trace, execute(trace, detail=True)) for trace in traces)
        for version, marker in [(True, True), (True, False), (False, True), (False, False)]:
            outcomes = {t: execute(t, version, marker) for t in traces}
            n = Counter(outcomes.values())
            witness = next((t for t in traces if outcomes[t] == "stale"), "-")
            print("N={} version={} marker={} fresh={} absent={} stale={} example={}".format(
                  total, version, marker, n["fresh"], n["absent"], n["stale"], witness))
            if version and marker:
                baseline = {"fresh": 20} if total == 20 else {"fresh": 186, "absent": 1494}
                if n != baseline:
                    raise ValueError(f"unexpected model outcomes: {n}")
            elif (total == 20 or not version) and not n["stale"]:
                raise ValueError("negative control failed to produce a stale fill")

    if args.csv is not None:
        compare(args.csv, expected)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, csv.Error) as error:
        sys.exit(f"Verification failed: {error}")
