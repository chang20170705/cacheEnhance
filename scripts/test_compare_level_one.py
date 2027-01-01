"""Counterexamples for the L1 oracle and guards against incomplete historical evidence."""
from contextlib import redirect_stdout
import csv
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from level_one import COLUMNS, check_rows, expected_keys, outcome


def waiter(**change):
    row = dict(provider="caffeine-sync", isolation="READ_COMMITTED", round="1", topology="same_jvm",
               operation="EVICT", key_scope="same", waiter="yes", ordering="blocked_on_reader",
               r2_phase="before_t2", r2_evidence="blocked_on_reader", db="B", after_writer="MISS",
               r1="A", r2="A", after_race="MISS", next="B", reloads="1", second="B", after_reads="B")
    row.update(change)
    return row


class LevelOneEvidenceTest(unittest.TestCase):
    def test_waiter_is_judged_by_arrival_time(self):
        self.assertEqual(outcome(waiter()), "consistent")
        self.assertEqual(outcome(waiter(r2="B", after_race="B", reloads="0")), "consistent")
        late = waiter(ordering="writer_first", r2_phase="after_t2")
        self.assertEqual(outcome(late), "counterexample")
        self.assertEqual(outcome(dict(late, r2="B")), "consistent")

    def test_no_credit_for_timeouts_impossible_locks_or_missing_waiter(self):
        for bad in ({"ordering": "writer_pending"}, {"topology": "two_jvms"}, {"r2_evidence": "-"},
                    {"waiter": "no"}, {"r2_phase": "after_t2"}, {"r1": "B"}, {"db": "A"}):
            with self.subTest(change=bad), self.assertRaises(ValueError):
                outcome(waiter(**bad))

    def test_followup_reads_cannot_hide_stale_cache_or_skipped_invalidation(self):
        for bad in ({"after_writer": "A"}, {"after_race": "A"}, {"next": "A"}, {"second": "A"},
                    {"after_reads": "A"}, {"reloads": "0"}, {"reloads": "2"}):
            with self.subTest(change=bad):
                self.assertEqual(outcome(waiter(**bad)), "counterexample")
        no_waiter = waiter(waiter="no", r2_phase="-", r2="-", r2_evidence="-")
        self.assertEqual(outcome(dict(no_waiter, after_writer="B")), "counterexample")

    def test_no_row_substitution_or_unproven_serialization(self):
        archive = Path(__file__).resolve().parents[1] / "docs/results/level-one/spring6/level-one.csv"
        with archive.open(encoding="utf-8", newline="") as source:
            rows = [r for r in csv.DictReader(source) if r["round"] == "1"]
        self.assertEqual(len(rows), len(expected_keys("spring6", 1)))
        i = next(i for i, r in enumerate(rows) if r["provider"] == "caffeine-sync" and r["waiter"] == "yes")
        wrong = dict(rows[i], r2_evidence="returned")
        with TemporaryDirectory() as directory:
            path = Path(directory, "control.csv")
            broken = [r.copy() for r in rows]
            next(r for r in broken if r["provider"] == "caffeine" and r["key_scope"] == "same")["after_writer"] = "A"
            for bad in (rows[:-1], rows[:-1] + [rows[0]], rows[:i] + [wrong] + rows[i+1:], broken):
                with path.open("w", newline="") as stream:
                    writer = csv.DictWriter(stream, fieldnames=COLUMNS)
                    writer.writeheader()
                    writer.writerows(bad)
                with self.assertRaises(ValueError), redirect_stdout(io.StringIO()):
                    check_rows(path, "spring6", 1)
