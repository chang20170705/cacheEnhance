"""Check published claims against the archived runs. Never use these files for live scoring."""
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
import csv
import io
import json
import unittest

from compare import LOCAL, SHARED, summarize
from level_one import check_rows, check_versions
from stacks import VERSIONS

DOCS = Path(__file__).resolve().parents[1] / "docs"
ARTICLE = DOCS / "provider-comparison-zh.md"
PROVIDERS = set(SHARED + LOCAL)


class PublishedComparisonTest(unittest.TestCase):
    def test_report_matches_both_archives(self):
        article = ARTICLE.read_text(encoding="utf-8")
        table = {}
        for line in article.splitlines():
            if not line.startswith("| ") or "<br>" not in line:
                continue
            name, *columns = (part.strip() for part in line.strip("|").split("|"))
            provider = name.split("<br>")[-1].strip("`")
            self.assertNotIn(provider, table)
            self.assertEqual(len(columns), 5)
            table[provider] = columns
        self.assertEqual(set(table), PROVIDERS)
        runs = set()
        batches = {"": Counter(), "repeat": Counter()}
        totals = Counter()
        for index, stack in enumerate(("spring5", "spring6")):
            with self.subTest(stack=stack):
                folder = DOCS / "results" / "comparison" / stack
                status = json.loads((folder / "status.json").read_text(encoding="utf-8"))
                self.assertEqual((status["state"], status["stack"], status["rounds"]), ("completed", stack, 3))
                self.assertGreater(status["end"], status["start"])
                self.assertRegex(status["run_id"], r"^[a-f0-9]{32}$")
                self.assertNotIn(status["run_id"], runs)
                runs.add(status["run_id"])
                self.assertEqual(set(status["providers"]), PROVIDERS)
                versions = status["versions"]
                for artifact in ("spring-core", "spring-boot", "spring-data-redis", "lettuce-core",
                                 "redisson", "jetcache-core", "caffeine", "ehcache", "mysql-connector-j",
                                 "redis", "mysql"):
                    self.assertTrue(versions[artifact])
                    self.assertIn(versions[artifact], article)
                self.assertTrue(versions["java"].startswith("17."))
                with redirect_stdout(io.StringIO()):
                    counts = summarize(folder / "compare.csv", status["providers"], status["rounds"])
                with (folder / "compare.csv").open(encoding="utf-8", newline="") as stream:
                    rows = list(csv.DictReader(stream))
                self.assertEqual(len(rows), 696)
                for row in rows:
                    if row["scenario"] == "LATE_READER":
                        group = "CacheEnhance" if row["provider"] == "cacheenhance" else "第三方配置"
                        pair = "{} → {}".format("未插入" if row["r2"] == "-" else row["r2"], row["next"])
                        totals[group, pair] += 1
                for run, stats in batches.items():
                    evidence = DOCS / "results" / "level-one" / run / stack
                    manifest = json.loads((evidence / "status.json").read_text(encoding="utf-8"))
                    self.assertEqual((manifest["state"], manifest["stack"], manifest["rounds"]), ("passed", stack, 10))
                    self.assertNotIn(manifest["run_id"], runs)
                    self.assertGreater(manifest["end"], manifest["start"])
                    self.assertEqual(manifest["versions"], versions)
                    runs.add(manifest["run_id"])
                    check_versions(manifest)
                    with redirect_stdout(io.StringIO()):
                        locks = check_rows(evidence / "level-one.csv", stack, 10)
                    self.assertEqual(sum(locks.values()), (720, 1200)[index])
                    for provider in PROVIDERS:
                        with self.subTest(provider=provider):
                            self.check_cells(index, provider, table[provider], rows, counts, locks)
                    with (evidence / "level-one.csv").open(encoding="utf-8", newline="") as stream:
                        for r in csv.DictReader(stream):
                            if r["r2_phase"] == "before_t2":
                                stats[r["r2"]] += 1
                            if r["key_scope"] == "different" and r["ordering"] != "writer_first":
                                stats[r["provider"]] += 1
                            if r["key_scope"] == "same" and r["ordering"] != "writer_first":
                                stats["protected"] += 1

        summary = (DOCS / "level-one-zh.md").read_text(encoding="utf-8")
        for label, key, total in (("待证同键，T2 后两次新读都返回 B", "protected", 640),
                                  ("插入的 T2 前等待者得到 A", "A", 320),
                                  ("插入的 T2 前等待者得到 B", "B", 320),
                                  ("Caffeine 同步组异键写入出现等待", "caffeine-sync", 80),
                                  ("Ehcache 同步组异键写入出现等待", "ehcache-sync", 80)):
            self.assertIn(f"| {label} | {batches[''][key]} / {total} | {batches['repeat'][key]} / {total} |", summary)

        self.assertEqual(sum(totals.values()), 180)
        self.assertEqual(len(totals), 4)
        for (group, pair), count in totals.items():
            self.assertIn(f"| {group} | {pair} | {count} |", article)

    def check_cells(self, index, provider, cells, rows, counts, locks):
        for scenario in ("SEQUENTIAL_PUT", "SEQUENTIAL_EVICT"):
            self.assertEqual(counts[provider, scenario], {"ok": 6})
        for scenario, cell in zip(("ROLLBACK", "COMMIT_ERROR", "REVERSE"), cells[2:]):
            values = [r["next"] for r in rows if r["provider"] == provider and r["scenario"] == scenario]
            if provider in LOCAL and scenario == "REVERSE":
                self.assertEqual((values, cell), ([], "不适用"))
            else:
                self.assertEqual(values, [cell] * 6)
        races = [counts[provider, scenario] for scenario in ("SLOW_PUT", "SLOW_EVICT", "LATE_READER")]
        grade = cells[index]
        if grade == "0":
            self.assertEqual(races, [{"counterexample": 6}] * 3)
        elif grade == "1（串行化）":
            proof = "blocked_on_reader" if provider in LOCAL else "redis_lock_wait"
            for scope in (("same_jvm",) if provider in LOCAL else ("same_jvm", "two_jvms")):
                self.assertEqual(locks[provider, scope, "same", proof, "consistent"], 80)
            for outcome in races:
                self.assertIn(outcome, ({"serialized": 6}, {"redis_lock_wait": 6}))
            self.assertEqual(counts[provider, "COMMIT_ERROR"], {"counterexample": 6})
        else:
            self.assertEqual(provider, "cacheenhance")
            self.assertEqual(grade, "3（完整验收）")
            measured = [cell for (name, _), cell in counts.items() if name == provider]
            self.assertEqual(measured, [{"ok": 6}] * 8)
            name = ("capabilities.json", "capabilities-spring6.json")[index]
            report = json.loads((DOCS / "results" / name).read_text(encoding="utf-8"))
            self.assertEqual(report["highest_verified_level"], 3)
            self.assertEqual([level["status"] for level in report["levels"]], ["passed"] * 4 + ["unsupported"])
            if index == 1:
                self.assertEqual(report["stack"], "spring6")
                self.assertEqual(report["versions"], VERSIONS["spring6"])


if __name__ == "__main__":
    unittest.main()
