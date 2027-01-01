"""Run the full Redis suite, reject missing or skipped tests, then verify both experiments."""
import argparse
from pathlib import Path
import subprocess
import sys
import uuid
import xml.etree.ElementTree as ET

from stacks import RELEASE, check_runtime, maven_args

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
MODULE = BACKEND / "jetcache-redis-consistency-enhancer"
EXPERIMENTS = ROOT / "docs/experiments"


# These suites exercise distinct failure points and repeated interleavings.
# A method filter can produce a clean-looking but incomplete class report.
MINIMUM_CASES = {
    "RedisScriptFailureTransactionTest": 24,
    "RedisLuaIntegrationTest": 22,
    "ConsistencyMetricsConfigurationTest": 3,
    "ConsistencyMetricsTest": 4,
    "SharedLoadIntegrationTest": 11,
    "TransactionReviewTest": 40,
    "ScheduleAuditTest": 1,
    "SeededConcurrencyTest": 1,
}


def check_reports(run_id, backend=BACKEND, *, stack="spring5"):
    versions = {}
    executions = []
    required = dict(MINIMUM_CASES)
    sources = sorted(backend.glob("*/src/test/java/**/*Test.java"))
    if not sources:
        raise SystemExit("No test sources found")
    for source in sources:
        module = backend / source.relative_to(backend).parts[0]
        name = ".".join(source.relative_to(module / "src/test/java").with_suffix("").parts)
        report = module / "target/surefire-reports" / f"TEST-{name}.xml"
        if not report.is_file():
            raise SystemExit(f"Missing Surefire report for {name}")
        suite = ET.parse(report).getroot()
        marker = suite.find("./properties/property[@name='cacheEnhance.verificationId']")
        if marker is None or marker.get("value") != run_id:
            raise SystemExit(f"Stale or unidentified Surefire report for {name}")
        if any(int(suite.get(key, "0")) for key in ("errors", "failures", "skipped")):
            raise SystemExit(f"Unsuccessful or skipped tests in {name}")
        extra = ["spring-data-redis"] if module.name == "jetcache-cached-auto-refresh" else []
        versions.update(check_runtime(suite, stack, *extra))
        cases = suite.findall("testcase")
        if not cases or len(cases) != int(suite.get("tests", "-1")) or suite.get("name") != name:
            raise SystemExit(f"Empty or inconsistent Surefire report for {name}")
        for case in cases:
            if any(case.find(tag) is not None for tag in ("failure", "error", "skipped")):
                raise SystemExit(f"Test did not pass: {name}.{case.get('name')}")
        minimum = required.pop(source.stem, 1)
        if len(cases) < minimum:
            raise SystemExit(f"Only {len(cases)} executions in {name}, expected at least {minimum}")
        executions.extend(cases)
    if required:
        raise SystemExit(f"Missing required test classes: {sorted(required)}")
    print(f"Verified {len(executions)} test executions across {len(sources)} classes, none skipped", flush=True)
    return executions, versions


def run(*command):
    subprocess.run(command, cwd=ROOT, check=True)


def experiment(name, *args):
    result = subprocess.run([sys.executable, EXPERIMENTS / name, *args], cwd=ROOT,
                            stdout=subprocess.PIPE, text=True)
    print(result.stdout, end="", flush=True)
    result.check_returncode()
    return result.stdout.splitlines()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mutations", action="store_true", help="also check the curated Java and Lua mutations")
    parser.add_argument("--capabilities", action="store_true",
                        help="require levels 0-3, including mutations, MySQL and Redis failure controls")
    parser.add_argument("--stack", choices=RELEASE, default="spring5")
    args = parser.parse_args()
    run_id = uuid.uuid4().hex
    if args.capabilities:
        from capabilities import write_report
        evidence = ROOT / "labs/results" / ("capabilities-" + run_id)
        evidence.mkdir(parents=True, exist_ok=False)
        # These probes run Maven clean. Run them before creating the baseline and mutation reports.
        for mode in ("mysql", "transport"):
            run(sys.executable, ROOT / "scripts/lab.py", mode, "--out", evidence / mode, "--stack", args.stack)
    run("./scripts/test-with-redis.sh", *maven_args(args.stack), "-Dcache.case=-1",
        f"-DcacheEnhance.verificationId={run_id}", "clean", "verify")
    cases, versions = check_reports(run_id, stack=args.stack)
    model = experiment("cache_fill_model.py", MODULE / "target/schedule-audit.csv")
    probes = experiment("run-cross-jvm.py", "--release", RELEASE[args.stack])
    if args.mutations or args.capabilities:
        from mutations import run_mutations
        mutations = run_mutations(run_id, args.stack)
    if args.capabilities:
        write_report(evidence, run_id, cases, model, probes, mutations, args.stack, versions)
