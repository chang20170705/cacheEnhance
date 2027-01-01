"""Print medians for a complete three-way load comparison. Never mix different runs."""
import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

BACKENDS = ("aside", "lettuce", "consistency")
WORKLOADS = ("hit", "hit_large", "read99", "read90", "hot90", "cold_wave")


def summarize(path):
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if not rows:
        raise ValueError("Missing observations")
    multi = "jvms" in rows[0]
    groups = defaultdict(list)
    rounds = set()
    for row in rows:
        key = (row["jvms"] if multi else row["workload"], row["backend"])
        if int(row.get("errors", 0)) or float(row["ops_s"]) <= 0:
            raise ValueError(f"Invalid sample for {key}")
        groups[key].append(row)
        rounds.add(int(row["round"]))
    workloads = ("1", "2") if multi else WORKLOADS
    if len(groups) != len(workloads) * len(BACKENDS) or rounds != set(range(1, len(rounds) + 1)):
        raise ValueError("Missing or unexpected groups or rounds")
    print("| 进程数或场景 | 实现 | ops/s | P50 ms | P95 ms | P99 ms |")
    print("| --- | --- | ---: | ---: | ---: | ---: |")
    for load in workloads:
        settings = {(r["threads"], r["ops"], r["payload_bytes"]) for b in BACKENDS for r in groups[load, b]}
        if len(settings) != 1:
            raise ValueError(f"Inconsistent parameters for {load}")
        for backend in BACKENDS:
            group = groups[load, backend]
            if sorted(int(r["round"]) for r in group) != sorted(rounds):
                raise ValueError(f"Missing or duplicate round for {load}, {backend}")
            qps = median(float(r["ops_s"]) for r in group)
            latencies = [median(float(r[k]) for r in group) / 1000 for k in ("p50_us", "p95_us", "p99_us")]
            print(f"| {load} | {backend} | {qps:,.0f} | " + " | ".join(f"{n:.2f}" for n in latencies) + " |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path, help="benchmark.csv or multi.csv from one completed run")
    summarize(parser.parse_args().csv)
