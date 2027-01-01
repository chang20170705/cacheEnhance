"""Verify the status and all checkpoints from one completed CacheEnhance soak."""
import argparse
import csv
from datetime import datetime, timedelta
import json
from pathlib import Path
import re

COLUMNS = "utc elapsed_s cycles commits rollbacks invalidations max_cycle_gap_ms".split()


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Missing timestamp")
    # Java Instant may have nanoseconds. Python 3.8 accepts at most six digits.
    text = re.sub(r"(\.\d{6})\d{3}Z$", r"\1Z", value)
    result = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if result.utcoffset() != timedelta(0):
        raise ValueError(f"Expected UTC timestamp: {value}")
    return result


def validate(status, stream, seconds):
    if not isinstance(status, dict) or status.get("mode") != "soak" or status.get("state") != "passed":
        raise ValueError("Expected a completed soak with state=passed")
    if type(status.get("seconds")) is not int or seconds <= 0 or status["seconds"] != seconds:
        raise ValueError(f"Expected a run configured for {seconds} seconds")
    start, end = timestamp(status.get("start")), timestamp(status.get("end"))
    if (end - start).total_seconds() < seconds:
        raise ValueError("Run window shorter than the requested duration")

    reader = csv.reader(stream, strict=True)
    if next(reader, None) != COLUMNS:
        raise ValueError("Invalid soak.csv header")
    previous_time = start
    elapsed = cycles = gap = 0
    for row in reader:
        line = reader.line_num
        if len(row) != len(COLUMNS) or not all(field.isdecimal() for field in row[1:]):
            raise ValueError(f"Invalid checkpoint on line {line}")
        observed = timestamp(row[0])
        current, n, commits, rollbacks, invalidations, maximum = map(int, row[1:])
        if (not previous_time <= observed <= end or current < elapsed
                or current > (observed - start).total_seconds() + 1):
            raise ValueError(f"Invalid timestamp or elapsed time on line {line}")
        if n <= cycles or (cycles == 0 and n != 1):
            raise ValueError(f"Expected increasing cycles starting at 1 on line {line}")
        if (commits, rollbacks, invalidations) != ((n + 2) // 3, (n + 1) // 3, n // 3):
            raise ValueError(f"Incorrect transaction counts on line {line}")
        if not gap <= maximum < 120000:
            raise ValueError(f"Invalid cumulative maximum cycle gap on line {line}")
        # SoakProbe emits a checkpoint on the first cycle at or after each
        # 60-second interval. Leave room for that cycle and integer rounding.
        if current - elapsed > 61 + maximum // 1000:
            raise ValueError(f"Missing checkpoint before line {line}")
        previous_time, elapsed, cycles, gap = observed, current, n, maximum
    if cycles < 3 or elapsed < seconds:
        raise ValueError(f"Incomplete soak: {cycles} cycles in {elapsed} seconds")
    return dict(elapsed_s=elapsed, cycles=cycles, commits=commits, rollbacks=rollbacks,
                invalidations=invalidations, max_cycle_gap_ms=gap)


def check_soak(directory, seconds):
    status = json.loads((directory / "status.json").read_text(encoding="utf-8"))
    with (directory / "soak.csv").open(encoding="utf-8", newline="") as stream:
        return validate(status, stream, seconds)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--seconds", type=int, required=True, help="expected configured duration")
    args = parser.parse_args()
    try:
        result = check_soak(args.directory, args.seconds)
    except (OSError, ValueError, csv.Error) as error:
        parser.error(str(error))
    print("Verified soak", " ".join(f"{k}={v}" for k, v in result.items()))
