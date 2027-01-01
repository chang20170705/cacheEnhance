"""Historical samples are fixtures for these checks only."""
import csv
from pathlib import Path
import unittest

from capabilities import REQUIRED, check_experiments, check_methods, validate_mysql, validate_transport


def sample(name):
    path = Path(__file__).resolve().parents[1] / "docs/results" / (name + ".csv")
    with path.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


class CapabilityEvidenceTest(unittest.TestCase):
    def test_required_methods_and_invocations_cannot_be_replaced_by_other_tests(self):
        counts = {name: n for methods in REQUIRED.values() for name, n in methods.items()}
        check_methods(counts)
        for name in counts:
            with self.subTest(method=name), self.assertRaises(ValueError):
                altered = dict(counts)
                altered[name] -= 1
                altered["UnrelatedTest#extra"] = 1
                check_methods(altered)

    def test_both_commit_orders_and_model_are_needed(self):
        model = ["Model and Redis histories agree: 1700"]
        probes = ["PROBE Reader JVM 6/6:", "PROBE Controls 6/6:", "PROBE 40 waves x 24 requests, 40 actual loads",
                  "PROBE 4 JVMs begin=BC commit=BC finish=CB owners=0/1/2/1/0 R1=A R2=B staleFill=miss reloads=1 truth=hit=C",
                  "PROBE 4 JVMs begin=BC commit=CB finish=BC owners=0/1/2/1/0 R1=A R2=C staleFill=miss reloads=1 truth=hit=B"]
        check_experiments(model, probes)
        with self.assertRaises(ValueError):
            check_experiments([], probes)
        for index in range(len(probes)):
            with self.subTest(index=index), self.assertRaises(ValueError):
                check_experiments(model, probes[:index] + probes[index + 1:])
        with self.assertRaises(ValueError):
            check_experiments(model, probes[:-1] + [probes[-2]])

    def test_complete_samples(self):
        validate_mysql(sample("mysql"))
        validate_transport(sample("transport"))

    def test_each_scenario_is_required_even_when_row_count_matches(self):
        for name, check in [("mysql", validate_mysql), ("transport", validate_transport)]:
            rows = sample(name)
            for bad in [rows[:-1], rows[:-1] + [rows[0].copy()]]:
                with self.subTest(name=name, size=len(bad)), self.assertRaises(ValueError):
                    check(bad)

    def test_mysql_checks_both_isolation_levels_and_negative_controls(self):
        for isolation in ["READ_COMMITTED", "REPEATABLE_READ"]:
            for scenario, change in [
                ("PLAIN", dict(cache_before_read="B", next_read="B")),
                ("UPDATE", dict(owners="1")),
                ("INVALIDATE", dict(reloads="0")),
                ("ROLLBACK", dict(db="B")),
                ("LOCK_WAIT", dict(lock_observed="false")),
                ("CRASH", dict(cache_before_read="B", next_read="B")),
                ("CRASH", dict(compensated="false")),
            ]:
                with self.subTest(isolation=isolation, scenario=scenario, change=change):
                    rows = sample("mysql")
                    row = next(r for r in rows if r["isolation"] == isolation and r["scenario"] == scenario)
                    row.update(change)
                    with self.assertRaises(ValueError):
                        validate_mysql(rows)

    def test_transport_requires_version_progress_and_recovered_cache(self):
        for versions, caches in [
            (("1", "1"), ("absent", "B")),
            (("3", "4"), ("absent", "B")),
            (("3", "3"), ("A", "B")),
            (("3", "3"), ("absent", "absent")),
        ]:
            with self.subTest(versions=versions, caches=caches):
                rows = sample("transport")
                for row, version, cache in zip(rows, versions, caches):
                    row.update(version=version, cache=cache)
                with self.assertRaises(ValueError):
                    validate_transport(rows)


if __name__ == "__main__":
    unittest.main()
