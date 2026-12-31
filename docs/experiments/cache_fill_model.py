"""Bounded, single-key cache consistency model. Python 3, no dependencies.

r/s/t: GET and snapshot, DB read, conditional fill. A hit makes s/t no-ops.
b/B/u: begin write, commit B, finish cache update. c/C/v: same for C.
Each transaction succeeds. No expiry, eviction, crash, replay, or Lua failure.
The negative controls remove only read-side checks from this model.
"""
from collections import Counter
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
    assert not writers
    if detail:
        return (db, cached or "-", "0")
    return "absent" if cached is None else "fresh" if cached == db else "stale"


def main():
    expected = {}
    for programs, total in [(("rst", "bBu"), 20), (("rst", "bBu", "cCv"), 1680)]:
        traces = list(histories(programs))
        assert len(traces) == len(set(traces)) == total
        expected.update((trace, execute(trace, detail=True)) for trace in traces)
        for version, marker in [(True, True), (True, False), (False, True), (False, False)]:
            outcomes = {t: execute(t, version, marker) for t in traces}
            n = Counter(outcomes.values())
            witness = next((t for t in traces if outcomes[t] == "stale"), "-")
            print("N={} version={} marker={} fresh={} absent={} stale={} example={}".format(
                  total, version, marker, n["fresh"], n["absent"], n["stale"], witness))
            if version and marker:
                assert n == ({"fresh": 20} if total == 20 else {"fresh": 186, "absent": 1494})
            elif total == 20:
                assert n["stale"] > 0

    if len(sys.argv) == 2:
        with open(sys.argv[1], encoding="utf-8", newline="") as f:
            records = list(csv.DictReader(f))
        actual = {r["trace"]: (r["db"], r["cache"], r["owners"]) for r in records}
        assert len(records) == len(actual) == len(expected)
        for trace, result in expected.items():
            assert actual[trace] == result, (trace, actual[trace], result)
        print("Model and Redis histories agree:", len(expected))


if __name__ == "__main__":
    main()
