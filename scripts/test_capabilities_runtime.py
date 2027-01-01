"""Negative controls for dependency evidence. The real JARs are checked during live runs."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import xml.etree.ElementTree as ET

from capabilities import verified_versions
from stacks import VERSIONS, check_runtime, maven_args


class RuntimeEvidenceTest(unittest.TestCase):
    def test_versions_must_come_from_the_requested_runtime(self):
        for stack in VERSIONS:
            suite = ET.Element("testsuite")
            properties = ET.SubElement(suite, "properties")
            cp = ET.SubElement(properties, "property", name="java.class.path")
            jars = [f"{k}-{v}.jar" for k, v in VERSIONS[stack].items()]
            cp.set("value", os.pathsep.join(jars))
            self.assertEqual(VERSIONS[stack], check_runtime(suite, stack))
            other = "spring5" if stack == "spring6" else "spring6"
            with self.assertRaises(ValueError):
                check_runtime(suite, other)
            for altered in (jars[1:], jars + [jars[0]], [s for s in jars if not s.startswith("spring-data-")]):
                cp.set("value", os.pathsep.join(altered))
                with self.assertRaises(ValueError):
                    check_runtime(suite, stack, "spring-data-redis")
        self.assertIn("-Dmaven.compiler.release=8", maven_args("spring5"))
        self.assertIn("-Dmaven.compiler.release=17", maven_args("spring6"))

    def test_incomplete_or_mixed_lab_versions_cannot_produce_a_grade(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            stack = "spring6"
            baseline = dict(VERSIONS[stack])
            del baseline["mybatis-spring"]
            versions = dict(VERSIONS[stack])
            del versions["spring-data-redis"]
            data = dict(stack=stack, versions=versions)
            for mode in ("mysql", "transport"):
                (root / mode).mkdir()
                (root / mode / "runtime.json").write_text(json.dumps(data))
            self.assertEqual(VERSIONS[stack], verified_versions(root, stack, baseline))
            with self.assertRaises(ValueError):
                verified_versions(root, stack, versions)
            for bad in (dict(data, stack="spring5"), dict(data, versions={}),
                        dict(data, versions=dict(versions, **{"spring-core": "5.3.23"}))):
                (root / "mysql/runtime.json").write_text(json.dumps(bad))
                with self.assertRaises(ValueError):
                    verified_versions(root, stack, baseline)
