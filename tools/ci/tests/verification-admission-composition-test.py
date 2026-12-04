#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Independent admission fixtures exercise membership, batches and failed inventory."""
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.admission import Enablement, compose_attempt, load_enablement, record_membership
from verification.compose import compose
from verification.materials import read_invocation
from verification.model import Attempt, Observation, Scope, UnitKey
from verification import run

SOURCE = {"commit": "a" * 40, "dirty": False, "porcelain": ""}
RUN = "attempt"
TARGET = {"run_id": RUN}
IDENTITY = {"platform": {"system": "Linux", "machine": "x86_64"}, "build": "actual"}
AGGREGATE = "stage:workspace nextest and doctests"


def document():
    return {"schema": 1, "enabled": {"stage": ["workspace nextest and doctests"], "rust-test": "all", "rust-doctest": "all", "sql-suite": [], "system-scenario": []},
            "pending": [], "enumeration_gaps": []}


def scope(key, **kwargs):
    return Scope(key, (UnitKey.parse(key),), initial_state="immutable", **kwargs)


def observation(key, result="pass", **kwargs):
    values = dict(unit=key, scope=key, attempt="current", lifecycle="L", run_id=RUN,
                  result=result, record_complete=True, terminated=True, cleanup="ok", ref=key, detail={"batch_root": "/actual/rust"})
    values.update(kwargs)
    return Observation(**values)


def batch():
    return {"schema": 2, "run_id": RUN, "attempt_id": "current", "batch_id": "rust", "complete": True, "cancelled": [], "exit_code": 1,
            "stages": {name: {"returncode": 100 if name == "nextest" else 0, "errors": []}
                       for name in ("prepare", "error_manifest", "nextest", "doctest")}}


def put(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value) + "\n")
    return path


class Admission(unittest.TestCase):
    def test_enablement_rejects_invalid_structures(self):
        values = []
        for key, value in (("schema", 2), ("enabled", {"unknown": []}), ("pending", [{"selector": {"kind": "stage"}}])):
            item = document(); item[key] = value; values.append(item)
        for kind in ("stage", "sql-suite", "system-scenario"):
            item = document(); item["enabled"][kind] = "all"; values.append(item)
        item = document(); item["pending"] = [{"selector": {"kind": "rust-test"}, "owner": "team", "enable_when": "fixed"}]; values.append(item)
        for value in values:
            with self.subTest(value=value), self.assertRaises(ValueError): Enablement(value)

    def test_enablement_names_and_closed_gap_require_native_declarations(self):
        declarations = [scope(AGGREGATE), scope("rust-test:p::a"), scope("rust-doctest:workspace")]
        Enablement(document()).validate(declarations)
        unknown = document(); unknown["enabled"]["stage"].append("missing")
        with self.assertRaisesRegex(ValueError, "unknown"): Enablement(unknown).validate(declarations)
        closed = document(); closed["enumeration_gaps"] = [{"kind": "rust-test", "name": "p::a", "reason": "binding", "closes_with": "TST-G5"}]
        with self.assertRaisesRegex(ValueError, "now natively"): Enablement(closed).validate(declarations)
        with tempfile.TemporaryDirectory() as directory:
            self.assertIsNone(load_enablement(Path(directory) / "missing.json"))

    def test_not_admitted_observations_remain_visible_and_cleanup_blocks(self):
        key = "system-scenario:pending"
        pending = document(); pending["pending"] = [{"selector": {"kind": "system-scenario"}, "owner": "system", "enable_when": "baseline"}]
        for cleanup in ("ok", "unknown"):
            attempt = Attempt("current", RUN, [observation(key, "fail", cleanup=cleanup)], current=True, formal=True, source=SOURCE)
            value = compose(TARGET, "admission", [attempt], [scope(key)], enablement=Enablement(pending))
            self.assertEqual(value["scopes"][0]["verdict"], "not_admitted")
            self.assertEqual(value["admission_gaps"]["not_admitted"], [{"key": key, "reason": "pending"}])
            self.assertEqual(value["scopes"][0]["observations"][0]["result"], "fail")
            self.assertEqual(value["layer_ok"], cleanup == "ok")
        no_plan = compose(TARGET, "admission", [attempt], [scope(key)], enablement=Enablement(document()))
        self.assertEqual(no_plan["scopes"][0]["reason"], "no_plan")
        default = compose(TARGET, "admission", [], [scope(key)])
        self.assertFalse(default["layer_ok"])

    def fixture(self, failed=True):
        declarations = [scope(AGGREGATE), scope("rust-test:p::a"), scope("rust-doctest:workspace")]
        observations = [observation(AGGREGATE, "fail", detail={"batch_root": "/actual/rust", "batch_index": batch(), "invocation": {"exit": {"code": 1}}}),
                        observation("rust-test:p::a", "fail" if failed else "pass"), observation("rust-doctest:workspace")]
        attempt = Attempt("current", RUN, observations, current=True, formal=True, source=SOURCE)
        quarantine = {"schema": 1, "known_failures": [], "quarantine": [{"unit": "rust-test:p::a", "reason": "flaky", "owner": "rust", "exit_condition": "fixed", "review_by": "2999-01-01"}]}
        return declarations, attempt, quarantine

    def test_member_quarantine_derives_aggregate_and_preserves_native_failure(self):
        declarations, attempt, disposition = self.fixture()
        before = copy.deepcopy(attempt)
        value = compose(TARGET, "admission", [attempt], declarations, disposition, enablement=Enablement(document()))
        self.assertTrue(value["layer_ok"])
        aggregate = next(item for item in value["scopes"] if item["key"] == AGGREGATE)
        self.assertEqual(aggregate["verdict"], "satisfied")
        self.assertEqual(aggregate["native_exit"][0]["code"], 1)
        self.assertEqual(aggregate["observations"][0]["result"], "fail")
        self.assertEqual(attempt, before)
        self.assertFalse(compose(TARGET, "admission", [attempt], declarations)["layer_ok"])

    def test_aggregate_requires_own_confirmed_batch_and_current_member_provenance(self):
        declarations, attempt, disposition = self.fixture(False)
        attempt.observations[0].detail.pop("batch_index")
        value = compose(TARGET, "full", [attempt], declarations)
        aggregate = next(item for item in value["scopes"] if item["key"] == AGGREGATE)
        self.assertFalse(value["layer_ok"])
        self.assertEqual(aggregate["verdict"], "not_run")
        declarations, attempt, _ = self.fixture(False)
        member = attempt.observations.pop(1)
        member.attempt = "historical"
        historical = Attempt("historical", RUN, [member], formal=True, source=SOURCE)
        value = compose(TARGET, "admission", [attempt, historical], declarations)
        self.assertFalse(value["layer_ok"])
        member.attempt = "current"
        member.detail = {"batch_root": "/other-targeted/rust"}
        attempt.observations.append(member)
        value = compose(TARGET, "admission", [attempt], declarations)
        self.assertFalse(value["layer_ok"])

    def test_aggregate_quarantine_keeps_excluded_verdict(self):
        declarations, attempt, disposition = self.fixture(False)
        disposition["quarantine"][0]["unit"] = AGGREGATE
        attempt.observations.pop(0)
        value = compose(TARGET, "admission", [attempt], declarations, disposition)
        self.assertEqual(next(item for item in value["scopes"] if item["key"] == AGGREGATE)["verdict"], "excluded")
        self.assertTrue(value["layer_ok"])

    def test_environment_cancellation_and_missing_batch_never_satisfy_aggregate(self):
        declarations, attempt, disposition = self.fixture(False)
        changes = [("nextest", 101), ("prepare", 1), ("doctest", 101)]
        for native, code in changes:
            current = copy.deepcopy(attempt); current.observations[0].detail["batch_index"]["stages"][native]["returncode"] = code
            value = compose(TARGET, "admission", [current], declarations, disposition)
            self.assertEqual(next(item for item in value["scopes"] if item["key"] == AGGREGATE)["verdict"], "not_run")
        for field, value in (("cancelled", [15]), ("error", "report error"), ("complete", False)):
            current = copy.deepcopy(attempt); current.observations[0].detail["batch_index"][field] = value
            self.assertFalse(compose(TARGET, "admission", [current], declarations, disposition)["layer_ok"])
        attempt.observations[0].detail = {}
        self.assertFalse(compose(TARGET, "admission", [attempt], declarations, disposition)["layer_ok"])

    def test_full_includes_heavy_members_and_ignores_admission_quarantine(self):
        declarations, attempt, disposition = self.fixture(False)
        declarations.append(scope("rust-test:p::heavy", tier="heavy"))
        attempt.observations.append(observation("rust-test:p::heavy", "fail"))
        value = compose(TARGET, "full", [attempt], declarations, disposition)
        self.assertEqual(next(item for item in value["scopes"] if item["key"] == AGGREGATE)["verdict"], "failed")
        attempt.observations[-1].result = "pass"
        attempt.observations[-1].detail = {"batch_root": "/actual/rust-heavy-1"}
        self.assertTrue(compose(TARGET, "full", [attempt], declarations, disposition)["layer_ok"])
        declarations, attempt, disposition = self.fixture()
        self.assertFalse(compose(TARGET, "full", [attempt], declarations, disposition)["layer_ok"])

    def test_development_aggregate_remains_deferred(self):
        declarations, attempt, _ = self.fixture(False)
        declarations[0].deferred = {"reason": "native full batch", "backstop": "admission"}
        attempt.observations = attempt.observations[1:]
        value = compose(TARGET, "dev", [attempt], declarations)
        self.assertEqual(next(item for item in value["scopes"] if item["key"] == AGGREGATE)["verdict"], "deferred")

    def test_internal_stage_exports_report_real_prepare_and_error_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            put(root / "tools/ci/baselines/dispositions.json", {"schema": 1, "known_failures": [], "quarantine": []})
            index = batch()
            index["stages"].pop("error_manifest")
            path = put(root / "invocations/0001.json", {"schema": 2, "run_id": RUN, "attempt_id": "current", "invocation_id": "0001", "kind": "stage", "seq": 1, "units": [AGGREGATE], "exit": {"code": 1}, "ended_at": "now",
                "platform": IDENTITY["platform"], "cleanup": {"summary": "ok"},
                "materials": {"execution_index": str(put(root / "rust/execution-index.json", index))}})
            observations, errors = read_invocation(path, "current")
            self.assertEqual(errors, [])
            by_key = {obs.scope: obs for obs in observations}
            self.assertEqual(by_key["stage:joint tests and binaries preparation"].result, "pass")
            self.assertEqual(by_key["stage:SQL error manifest freshness"].result, "not_run")
            self.assertEqual(by_key["stage:main binary build information"].result, "pass")
            self.assertEqual(by_key[AGGREGATE].detail["batch_index"], index)

    def test_formal_and_rehearsal_report_only_native_run(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            put(root / "tools/ci/baselines/dispositions.json", {"schema": 1, "known_failures": [], "quarantine": []})
            key = "stage:guard"
            attempt = Attempt("current", RUN, [observation(key)], current=True, source=SOURCE)
            put(root / "attempt/source-end.json", {"schema": 2, "source": SOURCE})
            original = put(root / "attempt/native.json", {"unchanged": "raw"})
            digest = hashlib.sha256(original.read_bytes()).hexdigest()
            declaration = scope(key)
            for evidence_class in ("formal-admission", "local-rehearsal", "diagnostic"):
                with mock.patch.object(run, "owned_attempt", return_value=copy.deepcopy(attempt)):
                    value = compose_attempt(root, root / "attempt", root / "missing.json", {"head_sha": "a" * 40}, root / evidence_class,
                                            evidence_class, declarations=[declaration])
                self.assertTrue(value["layer_ok"])
                self.assertEqual(value["evidence_class"], evidence_class)
                self.assertEqual(value["attempts"][0]["formal"], evidence_class == "formal-admission")
                self.assertEqual("formal_run" in value, evidence_class == "formal-admission")
            self.assertEqual(hashlib.sha256(original.read_bytes()).hexdigest(), digest)
    def test_formal_rejects_dirty_short_and_mismatched_source(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            put(root / "tools/ci/baselines/dispositions.json", {"schema": 1, "known_failures": [], "quarantine": []})
            for source in ({}, dict(SOURCE, dirty=True, porcelain=" M tracked\n"),
                           dict(SOURCE, dirty=True, porcelain="M  tracked\n"),
                           dict(SOURCE, dirty=True, porcelain="?? untracked\n"),
                           dict(SOURCE, commit="a123"), dict(SOURCE, commit="b" * 40)):
                with mock.patch.object(run, "owned_attempt", return_value=Attempt("current", RUN, source=source)):
                    with self.assertRaisesRegex(ValueError, "expected HEAD.*observed HEAD.*porcelain"):
                        compose_attempt(root, root / "attempt", root / "missing", {"head_sha": "a" * 40},
                                        root / "out", "formal-admission", declarations=[])

    def test_formal_source_end_is_diagnostic(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            put(root / "tools/ci/baselines/dispositions.json", {"schema": 1, "known_failures": [], "quarantine": []})
            key = "stage:guard"
            attempt = Attempt("current", RUN, [observation(key)], current=True, source=SOURCE)
            for tag, end in (("missing-end", None), ("different-end", dict(SOURCE, dirty=True))):
                if end is not None:
                    put(root / "attempt/source-end.json", {"schema": 2, "source": end})
                with mock.patch.object(run, "owned_attempt", return_value=attempt):
                    value = compose_attempt(root, root / "attempt", root / "missing", {"head_sha": "a" * 40},
                                            root / tag, "formal-admission", declarations=[scope(key)])
                    self.assertTrue(value["layer_ok"])

    def test_failed_native_before_batch_reports_without_building_and_retains_raw_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            put(root / "tools/ci/baselines/dispositions.json", {"schema": 1, "known_failures": [], "quarantine": []})
            key = "stage:Cargo dependency policy"
            path = put(root / "attempt/invocations/0001.json", {"schema": 2, "run_id": RUN, "attempt_id": RUN, "invocation_id": "0001",
                "kind": "stage", "seq": 1, "units": [key], "exit": {"code": 1}, "ended_at": "now",
                "platform": IDENTITY["platform"], "cleanup": {"summary": "ok"}})
            raw = path.read_bytes()
            with mock.patch.object(run, "prepare", side_effect=AssertionError("failure reporting must not build")) as preparation, mock.patch.object(run, "json_command", return_value={"stages": [{"name": "Cargo dependency policy", "tier": "admission"}]}):
                value = compose_attempt(root, root / "attempt", root / "missing", {}, root / "output", native_exit=1)
            preparation.assert_not_called()
            self.assertFalse(value["layer_ok"])
            self.assertIn("admission-members.json", value["enumeration_errors"][0])
            self.assertTrue(value["admission_gaps"]["unenumerated"])
            self.assertEqual(value["scopes"][0]["verdict"], "failed")
            self.assertEqual(value["scopes"][0]["observations"][0]["result"], "fail")
            self.assertEqual(path.read_bytes(), raw)
            self.assertTrue((root / "output/composition.json").is_file())

    def test_failed_preparation_and_runner_listing_still_save_blocking_native_observations(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            put(root / "tools/ci/baselines/dispositions.json", {"schema": 1, "known_failures": [], "quarantine": []})
            key = "stage:guard"
            attempt = Attempt("current", RUN, [observation(key)], current=True, source=SOURCE)
            for step in ("prepare", "inventory", "scopes", "sql"):
                location = root / step
                path = location / "attempt"
                with mock.patch('verification.run_store.verified_preparation',
                                return_value={"preparation_id": "prep"}) as preparation, \
                     mock.patch.object(run, "prepared_inventory", return_value={"receipt": {}}) as inventory, \
                     mock.patch.object(run, "rust_scopes", return_value=[scope("rust-test:p::a")]) as scopes, \
                     mock.patch.object(run, "runner_declarations", side_effect=[
                         {"suites": []}, {"scenarios": []}]) as runner, \
                     mock.patch.object(run, "stage_declarations", return_value={"stages": [
                         {"name": "guard", "tier": "admission"}]}):
                    error = subprocess.CalledProcessError(1, [step])
                    if step == "sql":
                        runner.side_effect = [error, {"scenarios": []}]
                    else:
                        {"prepare": preparation, "inventory": inventory, "scopes": scopes}[step].side_effect = error
                    record_membership(root, path, path / "rust/inputs")
                with mock.patch.object(run, "inventory", side_effect=AssertionError("no re-enumeration")), \
                     mock.patch.object(run, "owned_attempt", return_value=copy.deepcopy(attempt)):
                    value = compose_attempt(root, path, root / "missing", {}, location / "output")
                self.assertFalse(value["layer_ok"])
                unavailable = {row["kind"] for row in value["admission_gaps"]["unenumerated"]}
                expected = {"rust-test", "rust-doctest", "sql-suite", "system-scenario"}
                if step == "scopes":
                    expected = {"rust-test", "rust-doctest"}
                elif step == "sql":
                    expected = {"sql-suite"}
                self.assertEqual(unavailable, expected)
                guard = next(scope for scope in value["scopes"] if scope["key"] == "stage:guard")
                self.assertEqual(guard["observations"][0]["result"], "pass")
                self.assertTrue((location / "output/composition.json").is_file())


if __name__ == "__main__":
    unittest.main()
