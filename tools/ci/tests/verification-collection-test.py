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
"""Collection may continue after a real failure, never after missing safety facts."""
import importlib.util
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.collection import check
from verification.classification import classify

# Reuse native producer-format fixtures without collecting the owner's tests.
spec = importlib.util.spec_from_file_location("materials_fixture_owner", Path(__file__).with_name("verification-materials-test.py"))
owner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(owner)


class Collection(unittest.TestCase):
    def fixture(self):
        value = owner.Materials()
        value.setUp()
        self.addCleanup(value.doCleanups)
        return value

    def rust(self, fail=False):
        value = self.fixture()
        value.rust(doctest=True)
        index = json.loads((value.root / "execution-index.json").read_text())
        index.update(complete=True, cancelled=[], exit_code=int(fail))
        for name in ("prepare", "error_manifest", "nextest", "doctest"):
            index["stages"].setdefault(name, {"returncode": 0, "errors": []})
            index["stages"][name]["started"] = True
        if fail:
            index["stages"]["nextest"]["returncode"] = 100
            path = value.root / "nextest/default/junit.xml"
            path.write_text('<testsuites><testsuite name="pkg::integration"><testcase classname="pkg::integration" name="test_a"><failure message="original failure"/></testcase></testsuite></testsuites>')
        value.put("execution-index.json", index)
        return value

    def test_complete_pass_and_assertion_failure_continue_without_rewriting(self):
        for failed in (False, True):
            value = self.rust(failed)
            before = {str(path): path.read_bytes() for path in value.root.rglob("*") if path.is_file()}
            result = check("rust", value.root, int(failed))
            self.assertTrue(result["safe_to_continue"], result)
            self.assertEqual(result["observed_results"], {"pass": 1, "fail": 1} if failed else {"pass": 2})
            self.assertEqual(before, {str(path): path.read_bytes() for path in value.root.rglob("*") if path.is_file()})

    def test_quarantine_changes_only_a_safe_default_verdict(self):
        from verification.dispositions import Dispositions
        value = self.rust(True)
        entry = dict(unit="rust-test:pkg::integration::test_a", owner="owner", reason="assertion",
                     exit_condition="fixed", review_by="9999-01-01")
        policy = Dispositions(dict(schema=1, quarantine=[entry]))
        for scope in ("default", "full"):
            result = check("rust", value.root, 1, scope=scope, dispositions=policy)
            self.assertEqual(result["all_failures_quarantined"], scope == "default")
            self.assertEqual(result["raw_exit_code"], 1)
        (value.root / "rust-run/cleanup-summary.json").unlink()
        self.assertFalse(check("rust", value.root, 1, dispositions=policy)["all_failures_quarantined"])

    def test_complete_doctest_failure_remains_a_failure(self):
        value = self.rust()
        index = json.loads((value.root / "execution-index.json").read_text())
        index["exit_code"] = 1
        index["stages"]["doctest"]["returncode"] = 101
        value.put("execution-index.json", index)
        result = check("rust", value.root, 1)
        self.assertTrue(result["safe_to_continue"], result)
        self.assertEqual(result["observed_results"], {"pass": 1, "fail": 1})

    def test_rust_missing_cancelled_or_unsafe_facts_stop_even_when_passed(self):
        for fault in ("index", "cancel", "stage", "cleanup", "binding", "report", "selection", "bindings"):
            with self.subTest(fault=fault):
                value = self.rust()
                index = json.loads((value.root / "execution-index.json").read_text())
                if fault == "index": index["complete"] = False
                if fault == "cancel": index["cancelled"] = [15]
                if fault == "stage": index["stages"]["error_manifest"]["returncode"] = 1
                if fault == "report": (value.root / "nextest/default/junit.xml").unlink()
                if fault == "selection": value.put("inputs/selected-tests.json", {"rust-suites": {}})
                if fault == "bindings": value.put("inputs/test-artifacts.json", {"schema": 2, "binaries": {}})
                if fault == "cleanup": value.put("doctest-run/cleanup-summary.json", {"schema": 1, "complete": True, "ok": False, "errors": ["cleanup failed"]})
                if fault == "binding": index["batch_id"] = "another-batch"
                value.put("execution-index.json", index)
                self.assertFalse(check("rust", value.root, 0)["safe_to_continue"])

    def test_adopted_preparation_and_explicit_doctest_omission(self):
        value = self.rust()
        inputs = str(value.root / "inputs")
        index = json.loads((value.root / "execution-index.json").read_text())
        index["preparation"] = dict(inputs=inputs, id="original", adopted=True)
        index["stages"]["prepare"] = dict(adopted=True, started=False, returncode=0, preparation_id="original")
        value.put("inputs/preparation.json", dict(schema=1, preparation_id="original", inputs=inputs, exit_code=0))
        index["stages"]["doctest"] = dict(skipped=True, started=False, returncode=None)
        value.put("execution-index.json", index)
        expected = dict(members=["rust-test:pkg::integration::test_a"], prepared=inputs, preparation_id="original")
        self.assertFalse(check("rust", value.root, 0)["safe_to_continue"])
        facts = check("rust", value.root, 0, embedded=expected)
        self.assertTrue(facts["safe_to_continue"], facts)
        for change in (dict(members=[]), dict(members=expected["members"] + ["rust-test:other"]),
                       dict(preparation_id="other")):
            self.assertFalse(check("rust", value.root, 0, embedded={**expected, **change})["safe_to_continue"])
        index["stages"]["prepare"]["preparation_id"] = "other"
        value.put("execution-index.json", index)
        self.assertFalse(check("rust", value.root, 0, embedded=expected)["safe_to_continue"])

    def test_each_launch_needs_its_own_execution_and_cleanup_after_a_known_failure(self):
        value = self.fixture()
        plans = [dict(index=i, members=["sql-case:s/" + case]) for i, case in enumerate("ab", 1)]
        known = dict(schema=1, known_failures=[dict(unit="sql-case:s/a", reason="fixture", owner="test",
                     expires="9999-01-01", failure=dict(code="E", **{"class": "error_code"}))], quarantine=[])
        def launch(i, failure=False):
            _, selected, a, b, suite, server, fixture, _ = value.sql()
            case = (a, b)[i - 1]
            if failure:
                case.update(status="fail", failure={"class": "error_code", "source": "assertion", "error_code": "E"})
            selected["suites"][0]["cases"] = [selected["suites"][0]["cases"][i - 1]]
            suite.update(executed_cases=[case["case"]], lifecycle_id=str(i))
            case["lifecycle_id"] = str(i)
            return [dict(row, batch=i) for row in (dict(kind="batch_start", planned=plans[i - 1]),
                    selected, case, suite, server, fixture, dict(kind="batch_end", index=i, exit_code=int(failure)))]
        run = value.sql(selection=dict(batches=plans))[0]
        for fault in ("none", "setup", "unstarted", "missing", "cleanup", "unexplained", "error"):
            with self.subTest(fault=fault):
                second = launch(2)
                if fault == "setup": second = [second[0], dict(second[-1], exit_code=1, error="setup")]
                if fault == "missing": second = []
                if fault == "unstarted": second = [dict(kind="batch_unstarted", batch=2, planned=plans[1])]
                if fault == "cleanup": second[4]["cleanup"]["status"] = "failed"
                if fault == "unexplained": second[-1]["exit_code"] = 1
                if fault == "error": second[-1]["error"] = "fixture"
                for first_failed in (True, False):
                    code = int(first_failed or fault != "none")
                    end = dict(kind="end", completed=True, exit_code=code, scratch_cleanup=dict(status="ok"))
                    path = value.sql_file([run, *launch(1, first_failed), *second, end])
                    from verification.regression_report import sql_details
                    observed, batches, terminal, _ = sql_details(value.root, path)
                    self.assertTrue(terminal)
                    self.assertEqual(observed[0].result, 'fail' if first_failed else 'pass')
                    self.assertTrue(batches[0]['complete'])
                    self.assertEqual(batches[1]['complete'], fault == "none")
                    facts = check("sql", path, code)
                    self.assertEqual(facts["safe_to_continue"], fault == "none", facts)
                    policy = known if first_failed else None
                    result = classify(path, policy)
                    expected = "FAIL" if fault != "none" else ("KNOWN_FAIL" if first_failed else "PASS")
                    self.assertEqual(result["status"], expected, result["errors"])
                    self.assertEqual(classify(path, policy, "full")["status"], "FAIL" if code else "PASS")
                    self.assertEqual(result["rows"][0]["native_failure"], first_failed)

    def test_system_native_fail_and_pass_both_need_complete_cleanup(self):
        for failed in (False, True):
            value = self.fixture()
            path = value.system(code=int(failed), attempt_id=value.root.name, outcome="failed" if failed else "passed")
            invocation = json.loads(path.read_text())
            invocation["attempt_id"] = value.root.name
            value.put("invocations/0001-test.json", invocation)
            self.assertTrue(check("invocation", path, int(failed))["safe_to_continue"])
            value.put("scenario-teardown.json", {"schema": 1, "fixture": {"teardown": {"status": "failed"}}, "cluster": {"shutdown": "ok"}})
            self.assertFalse(check("invocation", path, int(failed))["safe_to_continue"])

    def test_system_collection_requires_only_assertions_and_independent_settlement(self):
        for sources in (['assertion'], [], ['assertion', 'service'], ['assertion', 'cleanup'],
                        ['preparation'], ['driver'], ['timeout'], ['observation'], ['unknown']):
            with self.subTest(sources=sources):
                value = self.fixture()
                path = value.system(code=1, outcome='failed', attempt_id=value.root.name, sources=sources)
                result = check('invocation', path, 1)
                self.assertEqual(result['safe_to_continue'], sources == ['assertion'], result)
                if not sources:
                    self.assertIn('System unknown failure: system-scenario:test', result['blockers'])
                data = json.loads(path.read_text())
                data['wrapper_exit'] = 2
                value.put(path, data)
                self.assertFalse(check('invocation', path, 1)['safe_to_continue'])

    def test_system_unknown_cancelled_and_contradictory_results_stop(self):
        for code, outcome in ((0, "Passed"), (1, "passed"), (0, "failed"), (137, "failed"), (23, "failed")):
            value = self.fixture()
            path = value.system(code=code, outcome=outcome)
            self.assertFalse(check("invocation", path, code)["safe_to_continue"])
        value = self.fixture()
        path = value.system()
        (value.root / "scenario-teardown.json").unlink()
        self.assertFalse(check("invocation", path, 0)["safe_to_continue"])

    def test_only_settled_assertions_allow_collection_after_exit_one(self):
        value = self.fixture()
        for source in ('assertion', 'service', 'preparation'):
            records = value.sql()
            records[2].update(status='fail', failure=dict(source=source, statement_index=7))
            records[2]['oracle'] = dict(records[2]['oracle'], executed=[dict(step=1,kind='expected_error',outcome='fail')])
            records[-1]['exit_code'] = 1
            result = check('sql', value.sql_file(records), 1)
            self.assertEqual(result['safe_to_continue'], source == 'assertion', result)
            if source == 'service':
                self.assertIn('SQL service failure: sql-case:s/a', result['blockers'])

    def test_a_comparison_run_never_allows_regression_collection(self):
        value = self.fixture()
        self.assertTrue(check('sql', value.sql_file(value.sql()), 0)['safe_to_continue'])
        for changes in (dict(mode='diff', engines=['novarocks', 'trino']),
                        dict(engines=['trino'], server=None, topology=None)):
            result = check('sql', value.sql_file(value.sql(**changes)), 0)
            self.assertFalse(result['safe_to_continue'], result)

    def test_sql_native_failure_continues_without_a_disposition(self):
        value = self.fixture()
        records = value.sql()
        records[2].update(status="fail", failure={"class": "error_code", "source": "assertion", "error_code": "unregistered"},
                          oracle={"required": [{"step": 1, "kind": "result_set"}], "executed": []})
        records[-1]["exit_code"] = 1
        path = value.sql_file(records)
        before = path.read_bytes()
        self.assertTrue(check("sql", path, 1)["safe_to_continue"])
        self.assertEqual(path.read_bytes(), before)
        # An independently failed negative oracle remains a failure for a later
        # layer's consumer; it does not prevent safe independent collection.
        records[2]["oracle"]["executed"] = [{"step": 1, "kind": "expected_error", "outcome": "fail"}]
        self.assertTrue(check("sql", value.sql_file(records), 1)["safe_to_continue"])

    def test_sql_iceberg_view_oracles_allow_continuation_after_another_case_fails(self):
        value = self.fixture()
        records = value.sql()
        required = [{"step": 1, "kind": "iceberg_view_fixture"},
                    {"step": 2, "kind": "iceberg_view_fixture_unchanged"}]
        oracle = {"required": required,
                  "executed": [dict(assertion, outcome="pass", policy={}) for assertion in required]}
        records[2]["oracle"] = oracle
        records[3].update(status="fail", failure={"class": "error_code", "source": "assertion", "error_code": "unregistered"})
        records[-1]["exit_code"] = 1
        result = check("sql", value.sql_file(records), 1)
        self.assertTrue(result["safe_to_continue"], result)

        oracle["executed"].pop()
        result = check("sql", value.sql_file(records), 1)
        self.assertFalse(result["safe_to_continue"], result)

    def test_sql_parent_invocation_binding_and_exact_material_are_required(self):
        value = self.fixture()
        records = value.sql()
        binding = {"run_id": "run", "attempt_id": value.root.name, "invocation_id": "0001"}
        records[0]["verification_run"] = binding
        sql = value.sql_file(records)
        invocation = dict(binding, schema=2, kind="sql-suite", units=[], ended_at="now",
                          exit={"code": 0}, materials={"sql_results": str(sql)})
        path = value.put("invocations/0001.json", invocation)
        self.assertTrue(check("sql", sql, 0, path)["safe_to_continue"])
        invocation["run_id"] = "another-run"
        value.put("invocations/0001.json", invocation)
        self.assertFalse(check("sql", sql, 0, path)["safe_to_continue"])
        invocation["run_id"] = binding["run_id"]
        invocation["materials"]["sql_results"] = "other.jsonl"
        value.put("invocations/0001.json", invocation)
        self.assertFalse(check("sql", sql, 0, path)["safe_to_continue"])

    def test_sql_missing_or_diagnostic_pass_is_not_collection_complete(self):
        for fault in ("end", "cleanup", "unknown", "identity", "diagnostic", "exit"):
            value = self.fixture()
            records = value.sql()
            if fault == "end": records.pop()
            if fault == "cleanup": records[4]["cleanup"]["status"] = "failed"
            if fault == "unknown": records[3]["status"] = "not_run"
            if fault == "identity": records[4]["inputs_stable"] = False
            if fault == "diagnostic": records[0]["verification"]["verify_enabled"] = False
            if fault == "exit": records[-1]["exit_code"] = 1
            path = value.sql_file(records)
            self.assertFalse(check("sql", path, 1 if fault == "exit" else 0)["safe_to_continue"], fault)


if __name__ == "__main__":
    unittest.main()
