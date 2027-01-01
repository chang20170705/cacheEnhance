"""Counterexamples for the comparison report reader. These tests do not contact a cache."""
from contextlib import redirect_stdout
import csv
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from compare import FIELDS, ISOLATIONS, SCENARIOS, outcome, summarize


def record(**fields):
    row = dict(provider="example", isolation="READ_COMMITTED", round="1", scenario="SLOW_EVICT",
               ordering="writer_first", db="B", after_writer="MISS", after_race="MISS", next="B",
               reloads="1", second="B", after_reads="B", r1="A", r2="-", r2_window="-")
    row.update(fields)
    return row


class ComparisonTest(unittest.TestCase):
    def test_next_request_must_not_mask_stale_cache_or_bypass_the_cache(self):
        self.assertEqual("ok", outcome(record()))
        for change in (dict(after_race="A"), dict(second="A"), dict(next="A"),
                       dict(after_reads="A"), dict(reloads="2"), dict(after_writer="A")):
            with self.subTest(change=change):
                self.assertEqual("counterexample", outcome(record(**change)))

    def test_waiter_checked_even_if_final_cache_is_correct(self):
        self.assertEqual("counterexample", outcome(record(scenario="LATE_READER", r2="A", r2_window="pending")))
        self.assertEqual("ok", outcome(record(scenario="LATE_READER", r2="B", r2_window="returned")))
        with self.assertRaises(ValueError):
            outcome(record(scenario="LATE_READER"))

        with self.assertRaises(ValueError):
            outcome(record(scenario="LATE_READER", r2="B"))

    def test_committed_even_when_callback_throws(self):
        evidence = record(scenario="COMMIT_ERROR", ordering="after_commit_error", r1="-")
        self.assertEqual("ok", outcome(evidence))
        self.assertEqual("counterexample", outcome(dict(evidence, after_writer="A", after_race="A")))
        with self.assertRaises(ValueError):
            outcome(dict(evidence, db="A"))

    def test_timeout_alone_cannot_prove_serialization(self):
        self.assertEqual("inconclusive", outcome(record(ordering="writer_pending", after_writer="PENDING")))
        self.assertEqual("serialized", outcome(record(ordering="blocked_on_reader", after_writer="PENDING")))
        self.assertEqual("redis_lock_wait", outcome(record(ordering="redis_lock_wait", after_writer="PENDING")))
        self.assertEqual("counterexample", outcome(record(ordering="blocked_on_reader",
                                                         after_writer="PENDING", after_race="A")))
        with self.assertRaises(ValueError):
            outcome(record(ordering="blocked_on_reader"))

    def test_database_state_and_incomplete_rows_are_not_scores(self):
        for change in (dict(db="C"), dict(scenario="SLOW_EVICT", ordering="serial"), dict(after_race="ERROR")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                outcome(record(**change))

    def test_cannot_replace_a_required_record_with_a_duplicate(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "compare.csv"
            rows = []
            for iso in ISOLATIONS:
                for name in SCENARIOS:
                    r = record(provider="caffeine", isolation=iso, scenario=name)
                    if name.startswith("SEQUENTIAL"):
                        r.update(ordering="serial", r1="-")
                    if name == "ROLLBACK":
                        r.update(ordering="rollback_only", db="A", r1="-")
                    if name == "COMMIT_ERROR":
                        r.update(ordering="after_commit_error", r1="-")
                    if name == "LATE_READER":
                        r.update(r2="B", r2_window="returned")
                    rows.append(r)
            for sample in (rows, rows[:-1], rows[:-1] + [rows[0]]):
                with path.open("w", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=FIELDS)
                    writer.writeheader()
                    writer.writerows(sample)
                with redirect_stdout(io.StringIO()):
                    if sample is rows:
                        self.assertEqual(len(SCENARIOS), len(summarize(path, ["caffeine"], 1)))
                    else:
                        with self.assertRaises(ValueError):
                            summarize(path, ["caffeine"], 1)


if __name__ == "__main__":
    unittest.main()
