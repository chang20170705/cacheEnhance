"""Curated protocol mutations. Launched by verify.py only after a clean baseline."""
import csv
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import uuid
import xml.etree.ElementTree as ET
from typing import NamedTuple, Tuple

from stacks import check_runtime, maven_args

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "src/main/java/com/qingteng/cacheenhance/jetcache"
BASE = f"backend/jetcache-redis-consistency-enhancer/{SOURCE}/consistency"
REFRESH = f"backend/jetcache-cached-auto-refresh/{SOURCE}/autorefresh"
LUA = BASE + "/redis/LettuceConsistencyRedisExecutor.java"
SERVICE = BASE + "/core/ConsistencyCacheOperationService.java"
TX = "TransactionReviewTest#"
SCHEDULE = "ScheduleAuditTest#oneReaderWithOneOrTwoWriters"
READ_CAS = "if redis.call('get', KEYS[2]) ~= ARGV[1] then return 0; end;"


class Mutation(NamedTuple):
    name: str
    source: str
    test: str
    expected: str
    edits: Tuple[Tuple[str, str], ...]
    executions: int = 1
    expected_failures: int = 1


# Match each edit once, then require a failure in the nominated test with the
# expected diagnostic. A stale edit, bad build, connection error or timeout fails CI.
MUTATIONS = (
    Mutation("C1", LUA, "RedisLuaIntegrationTest#casPutReadLoadConflictDoesNotWriteValue",
             "expected: <VERSION_CONFLICT> but was: <SUCCESS>",
             ((READ_CAS, "if false then return 0; end;"),)),
    Mutation("C2", SERVICE, SCHEDULE, "at t ==> expected: <FAIL> but was: <SUCCESS>",
             (("if (mode == CasPutMode.READ_LOAD && READ_DURING_WRITE_OWNER.equals(context.getOwnerId()))",
               "if (false)"),)),
    Mutation("C3", LUA, "RedisLuaIntegrationTest#expiredDirectPutDoesNotReplaceOrDeleteExistingValue",
             "expected: <VERSION_CONFLICT> but was: <SUCCESS>",
             (("if owned == 1 and redis.call('get', KEYS[2]) == ARGV[1] then ",
               "if redis.call('get', KEYS[2]) == ARGV[1] then "),)),
    Mutation("C4", SERVICE, "DirectPutInLoaderTest#explicitWriteTakesANewVersionAndRejectsTheOlderFill",
             "expected: <B> but was: <A>",
             (("&& !ReadLoadContext.isInvokingLoader() && !nestedWrite)", "&& !nestedWrite)"),)),
    Mutation("C5", LUA, SCHEDULE, "at t ==> expected: <SUCCESS> but was: <FAIL>",
             ((READ_CAS, "if true then return 0; end;"),)),
    Mutation("C6", SERVICE, SCHEDULE, "expected: <FAIL> but was: <SUCCESS>",
             (("if (mode == CasPutMode.WRITE_UPDATE && context.isWriteStartedWithActiveMarker())", "if (false)"),)),
    Mutation("C7", LUA, "MarkerTimeoutReviewTest#expiredOwnerMustNotLetOldReadOverwriteCommittedUpdate",
             "expected: <2> but was: <1>",
             (('''"redis.call('incr', KEYS[2]);" +
            REFRESH_CAS_VERSION_TTL''', "REFRESH_CAS_VERSION_TTL"),)),
    Mutation("T1", SERVICE, TX + "requiredJoiningOuterTxMustNotPublishRollback",
             "Ordinary rollback must preserve the original cache entry",
             (("return invalidateOrDefer(physicalKey, ttl, context, false);",
               "return invalidateOrDefer(physicalKey, ttl, context, true);"),)),
    Mutation("T2", SERVICE, TX + "requiredJoiningOuterTxMustNotPublishRollback",
             "Rolled-back owner is still active",
             (("releaseMarker(markerKey, context);", "/* Skip deferred owner cleanup. */"),)),
    Mutation("T3", BASE + "/autoconfigure/AfterCommitListenerFactory.java",
             TX + "afterRollbackListenerCannotEvictAsIfCommitted", "Only a confirmed commit permits eviction",
             (("listener != null && listener.phase() == TransactionPhase.AFTER_COMMIT", "listener != null"),)),
    Mutation("T4", BASE + "/autoconfigure/ConsistencyJetCacheMethodInterceptor.java",
             TX + "checkedFailureWithRollbackForEvictsAndReloadsOriginalValue", "expected: <null> but was: <A>",
             (("ConsistencyCacheOperationService.invalidateOnFailure(context);", "/* Keep stale value. */"),)),
    Mutation("L1", BASE + "/core/LocalLoadCoordinator.java",
             "SharedLoadIntegrationTest#committedInvalidationDoesNotShareAnOldLoad",
             "expected: <B> but was: <A>",
             (("final Thread owner =", "Object shared; final Thread owner ="),
              ("try {\n                    return doubleCheckAndLoad.get();",
               "try {\n                    V result = doubleCheckAndLoad.get(); mine.shared = result; return result;"),
              ("CacheGetResult<V> result = read.get();",
               "if (completed) return (V) current.shared; CacheGetResult<V> result = read.get();")),
             executions=5, expected_failures=5),
    Mutation("R1", REFRESH + "/PreAutoRefreshCache.java",
             "RedisCachedAutoRefreshIntegrationTest#refreshNowRemovesAndInvokesCachedProxyMethod",
             "refreshNow must invoke the loader",
             (("definition.getInvocationMethod().invoke(definition.getProxyBean(), entry.getArgs());",
               "if (entry.getArgs().length == 0) definition.getInvocationMethod().invoke(definition.getProxyBean(), entry.getArgs());"),)),
    Mutation("R2", REFRESH + "/CachedAutoRefreshManager.java",
             "CachedAutoRefreshManagerTest#manualRefreshCallbackMustNotCancelOrWaitForItsOwnCaller",
             "the caller still has a running load",
             (("if (!manualRefreshLock.tryLock()) {",
               "if (!manualRefreshLock.tryLock()) { synchronized (this) { cancelRefreshTasks(); }"),)),
    Mutation("F1", LUA, "RedisScriptFailureTransactionTest#failedBeginStopsBusinessAndReleasesOnlyItsOwner",
             "Failed beginWrite left its own owner behind",
             (("endWrite(writeMarkerKey, ownerId, nowMillis, writeMarkerTimeoutMillis, writeMarkerKeyTtlMillis);",
               "/* Abandon token after lost response. */"),), executions=2),
    Mutation("F2", LUA, "RedisScriptFailureTransactionTest#repeatedTimeoutsReportFailureEvenIfRedisExecutedTheScript",
             "Persistent faults must not cause unbounded retries",
             (("if (Thread.currentThread().isInterrupted())", "if (true)"),), executions=2, expected_failures=2),
    Mutation("F3", LUA, "RedisLuaIntegrationTest#invalidateRepairsAnActualLuaErrorBetweenDeleteAndIncrement",
             "Invalidation must fence the older fill",
             (('''"redis.call('incr', KEYS[2]);" +
            "if ARGV[1] == '-1' ''', '''"if ARGV[1] == '-1' '''),)),
    Mutation("F4", SERVICE, "RedisScriptFailureTransactionTest#directPutReportsTheOriginalFailureWhenBothCleanupAttemptsFail",
             "Cleanup masked the direct PUT failure",
             (('logger.error("Could not release the owner after a failed direct PUT", cleanupFailure);',
               "throw cleanupFailure;"),)),
)


def mutate(root, variant):
    path = root / variant.source
    source = path.read_text(encoding="utf-8")
    for before, after in variant.edits:
        if source.count(before) != 1 or before == after:
            raise ValueError(f"Expected one mutation site in {path.name}: {before!r}")
        source = source.replace(before, after)
    path.write_text(source, encoding="utf-8")


def cases_for(root, variant, run_id, stack, *, baseline=False):
    cls, method = variant.test.split("#")
    reports = list(root.glob(f"backend/*/target/surefire-reports/TEST-*.{cls}.xml"))
    if len(reports) != 1:
        raise ValueError(f"Expected one report for {cls}, got {len(reports)}")
    suite = ET.parse(reports[0]).getroot()
    marker = suite.find("./properties/property[@name='cacheEnhance.verificationId']")
    if marker is None or marker.get("value") != run_id:
        raise ValueError("Missing run ID or stale report")
    extra = ["spring-data-redis"] if "jetcache-cached-auto-refresh" in reports[0].parts else []
    check_runtime(suite, stack, *extra)
    tests = suite.findall("testcase")
    if (not suite.get("name", "").endswith("." + cls) or len(tests) != int(suite.get("tests", "-1"))
            or int(suite.get("errors", "-1")) or int(suite.get("skipped", "-1"))
            or any(c.find("error") is not None or c.find("skipped") is not None for c in tests)):
        raise ValueError(f"Invalid, errored or skipped suite for {cls}")
    cases = [c for c in tests if c.get("name", "").split("(")[0] == method]
    if not baseline and (len(tests) != len(cases)
                         or len(list(root.glob("backend/*/target/surefire-reports/TEST-*.xml"))) != 1):
        raise ValueError("Unexpected tests in the mutant build")
    count = sum(c.find("failure") is not None for c in cases)
    if count != int(suite.get("failures", "-1")) or (baseline and count):
        raise ValueError(f"Inconsistent failure count for {cls}")
    if len(cases) != variant.executions:
        raise ValueError(f"Expected {variant.executions} executions of {variant.test}, got {len(cases)}")
    return cases


def classify(variant, baseline, root, run_id, exit_code, stack):
    cases = cases_for(root, variant, run_id, stack)
    if sorted(c.get("name") for c in cases) != sorted(c.get("name") for c in baseline):
        raise ValueError("Test invocations differ from baseline")
    failures = [c.find("failure") for c in cases if c.find("failure") is not None]
    if exit_code == 0 and not failures:
        return "MISSED", len(cases), 0, "Test still passed"
    messages = [f.get("message", "") for f in failures]
    if (exit_code == 1 and len(failures) == variant.expected_failures and
            all(f.get("type") == "org.opentest4j.AssertionFailedError" for f in failures) and
            all(variant.expected in message for message in messages)):
        return "DETECTED", len(cases), len(failures), messages[0][:250]
    return "INCONCLUSIVE", len(cases), len(failures), (messages or [f"Exit code {exit_code}"])[0][:250]


def run_one(variant, baseline_id, stack):
    baseline = cases_for(ROOT, variant, baseline_id, stack, baseline=True)
    with tempfile.TemporaryDirectory(prefix=f"cache-{variant.name}-") as directory:
        root = Path(directory)
        shutil.copytree(ROOT / "backend", root / "backend", ignore=shutil.ignore_patterns("target", ".env*"))
        shutil.copytree(ROOT / "LICENSES", root / "LICENSES")
        (root / "scripts").mkdir()
        for path in ("LICENSE", "NOTICE", "scripts/test-with-redis.sh"):
            shutil.copy2(ROOT / path, root / path)
        mutate(root, variant)
        run_id = uuid.uuid4().hex
        command = ["./scripts/test-with-redis.sh", "-o", *maven_args(stack),
                   f"-Dtest={variant.test}", "-Dsurefire.failIfNoSpecifiedTests=false",
                   f"-DcacheEnhance.verificationId={run_id}", "-Dsurefire.timeout=120", "clean", "test"]
        env = dict(os.environ)
        env["JAVA_TOOL_OPTIONS"] = (env.get("JAVA_TOOL_OPTIONS", "") + " -XX:ActiveProcessorCount=4").strip()
        with tempfile.TemporaryFile() as log:
            with subprocess.Popen(command, cwd=root, stdout=log, stderr=subprocess.STDOUT,
                                  env=env, start_new_session=True) as result:
                try:
                    result.wait(timeout=240)
                except subprocess.TimeoutExpired:
                    # Give the shell's EXIT trap a chance to remove the disposable Redis.
                    os.killpg(result.pid, signal.SIGTERM)
                    try:
                        result.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        os.killpg(result.pid, signal.SIGKILL)
                    return "INCONCLUSIVE", 0, 0, "Mutation timed out"
            try:
                row = classify(variant, baseline, root, run_id, result.returncode, stack)
                if row[0] == "DETECTED":
                    return row
                detail = row[-1]
            except (ValueError, ET.ParseError) as exc:
                detail = str(exc)
                row = ("INCONCLUSIVE", 0, 0, detail)
            log.seek(max(0, log.tell() - 1800))
            print(f"{variant.name}: {detail}\n{log.read().decode(errors='replace')}", flush=True)
            return row


def run_mutations(baseline_id, stack):
    def check(variant):
        try:
            row = run_one(variant, baseline_id, stack)
        except (OSError, ValueError, ET.ParseError) as exc:
            row = ("INCONCLUSIVE", 0, 0, str(exc))
        print(f"MUTATION {variant.name} {row[0]} {variant.test} {row[-1][:120]}", flush=True)
        return (variant.name, variant.test, *row)

    output = ROOT / "backend/JetCacheEnhancerProject/target/mutations.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=2) as pool, output.open("w", encoding="utf-8", newline="") as report:
        writer = csv.writer(report)
        writer.writerow(("case", "test", "verdict", "executions", "assertion_failures", "detail"))
        rows = list(pool.map(check, MUTATIONS))
        writer.writerows(rows)
    detected = sum(row[2] == "DETECTED" for row in rows)
    print(f"Detected {detected}/{len(rows)} curated mutations. Report: {output}", flush=True)
    if not rows or detected != len(rows):
        raise SystemExit("Mutation verification failed")
    return rows
