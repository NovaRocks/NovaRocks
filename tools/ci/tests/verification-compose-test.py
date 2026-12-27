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
"""Independent fixtures protect composition against false positive conclusions."""
import copy
from pathlib import Path
import sys
import unittest
import json
import tempfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.compose import compose
from verification.materials import read_invocation
from verification.model import Attempt, Observation, Scope, UnitKey

A = UnitKey('sql-case', 's/a')
B = UnitKey('sql-case', 's/b')
RUN = 'verification-run'
SOURCE = {'commit': 'a' * 40, 'dirty': False}


def scope(**changes):
    values = dict(key='sql-suite:s', units=(A, B), initial_state='isolated')
    values.update(changes)
    return Scope(**values)


def obs(unit=A, attempt='current', result='pass', **changes):
    values = dict(unit=unit, scope='sql-suite:s', attempt=attempt, lifecycle='L', run_id=RUN,
                  result=result, record_complete=True,
                  terminated=result in {'pass', 'fail'}, cleanup='ok', ref=attempt + '/' + str(unit))
    values.update(changes)
    return Observation(**values)


def attempt(name='current', results=None):
    return Attempt(name, RUN, results if results is not None else [obs(A, name), obs(B, name)],
                   current=name == 'current', source=SOURCE)


def dispositions(quarantine=False):
    return {'schema': 1, 'known_failures': [{
        'unit': str(A), 'failure': {'class': 'error_code', 'code': 'NR-1'},
        'reason': 'tracked defect', 'owner': 'sql-owner', 'expires': '2999-01-01'}],
        'quarantine': [{'unit': str(B), 'reason': 'tracked instability', 'owner': 'sql-owner',
                        'exit_condition': 'fix flaky oracle', 'review_by': '2999-01-01'}] if quarantine else []}


class Composition(unittest.TestCase):
    def run_case(self, attempts, scopes=None, layer='dev', baseline=None, confirmations=(), source_valid=True):
        value = compose({'run_id': RUN, 'source_valid': source_valid}, layer, attempts, scopes or [scope()], baseline, confirmations)
        return value, value['scopes'][0]['verdict']

    def test_current_pass_and_failure_have_independent_source_and_result(self):
        value, verdict = self.run_case([attempt(results=[obs(result='fail', cleanup='unknown'), obs(B)])])
        self.assertEqual(verdict, 'failed')
        self.assertFalse(value['layer_ok'])
        record = value['scopes'][0]['observations'][0]
        self.assertEqual((record['source'], record['result']), ('current', 'fail'))
        self.assertEqual(len(value['scopes'][0]['cleanup_obligations']), 1)

    def test_old_pass_and_current_failure_are_inconsistent(self):
        old = attempt('old')
        current = attempt(results=[obs(result='fail'), obs(B)])
        for pool in ([old, current], [current, old]):
            value, verdict = self.run_case(pool)
            self.assertEqual(verdict, 'inconsistent')
            self.assertFalse(value['layer_ok'])

    def test_all_old_counterexamples_remain_visible_after_known_failure(self):
        old = attempt('old', [obs(A, 'old', 'fail', failure={'class': 'error_code', 'error_code': 'NR-2'})])
        current = attempt(results=[obs(result='fail', failure={'class': 'error_code', 'error_code': 'NR-1'}), obs(B)])
        _, verdict = self.run_case([old, current], baseline=dispositions())
        self.assertEqual(verdict, 'failed')

    def test_known_failure_does_not_supply_missing_case_coverage(self):
        current = attempt(results=[obs(result='fail', failure={'class': 'error_code', 'error_code': 'NR-1'}),
                                   obs(B, result='not_run', record_complete=False)])
        _, verdict = self.run_case([current], baseline=dispositions())
        self.assertEqual(verdict, 'not_run')

    def test_complete_known_failure_lifecycle_is_disposed(self):
        current = attempt(results=[obs(result='fail', failure={'class': 'error_code', 'error_code': 'NR-1'}), obs(B)])
        value, verdict = self.run_case([current], baseline=dispositions())
        self.assertEqual(verdict, 'known_failure')
        self.assertTrue(value['layer_ok'])


    def test_cancelled_gap_can_be_filled_without_deleting_cancelled_observation(self):
        old = attempt('old', [obs(A, 'old', 'cancelled', record_complete=False), obs(B, 'old', 'not_run')])
        value, verdict = self.run_case([old, attempt()])
        self.assertEqual(verdict, 'satisfied')
        self.assertEqual(sum(o['category'] == 'coverage_gap' for o in value['scopes'][0]['observations']), 2)

    def test_cleanup_unknown_remains_until_specific_confirmation(self):
        old = attempt('old', [obs(A, 'old', 'cancelled', cleanup='unknown')])
        value, verdict = self.run_case([old, attempt()])
        self.assertEqual(verdict, 'satisfied')
        self.assertFalse(value['layer_ok'])
        confirmation = {'schema': 1, 'attempt': 'old', 'scope': 'sql-suite:s', 'lifecycle': 'L',
                        'complete': True, 'summary': 'ok', 'checks': [{'ok': True, 'resource': 'actual owner record'}]}
        value, _ = self.run_case([old, attempt()], confirmations=[confirmation])
        self.assertTrue(value['layer_ok'])
        for changes in ({'attempt': 'other'}, {'checks': []}, {'complete': False}, {'summary': 'unknown'}):
            invalid = dict(confirmation, **changes)
            value, _ = self.run_case([old, attempt()], confirmations=[invalid])
            self.assertFalse(value['layer_ok'])

    def test_pass_with_cleanup_violation_is_diagnostic(self):
        value, verdict = self.run_case([attempt(results=[obs(cleanup='violation'), obs(B, cleanup='violation')])])
        self.assertEqual(verdict, 'diagnostic_only')
        self.assertFalse(value['layer_ok'])

    def test_partial_suite_lifecycles_cannot_be_spliced(self):
        old = attempt('old', [obs(A, 'old')])
        current = attempt(results=[obs(B)])
        _, verdict = self.run_case([old, current])
        self.assertEqual(verdict, 'diagnostic_only')

    def test_source_change_invalidates_every_case(self):
        value, verdict = self.run_case([attempt('old')], source_valid=False)
        self.assertEqual(verdict, 'not_run')
        self.assertFalse(value['layer_ok'])

    def test_other_run_cannot_contribute_coverage(self):
        other = Attempt('other', 'different-run')
        with self.assertRaisesRegex(ValueError, 'another verification run'):
            self.run_case([other])

    def test_same_run_complete_lifecycle_does_not_require_a_reuse_contract(self):
        value, verdict = self.run_case([attempt('old')], scopes=[scope(initial_state=None)])
        self.assertEqual(verdict, 'satisfied')
        self.assertTrue(value['layer_ok'])

    def test_per_scope_confirmation_survives_missing_attempt_end(self):
        # No source-end or batch completion appears in the model by design.
        value, verdict = self.run_case([attempt('old')])
        self.assertEqual(verdict, 'satisfied')
        self.assertEqual(value['scopes'][0]['accepted_execution']['attempt'], 'old')


    def test_full_ignores_historical_pass_and_dispositions(self):
        _, verdict = self.run_case([attempt('old')], layer='full')
        self.assertEqual(verdict, 'not_run')
        current = attempt(results=[obs(result='fail', failure={'class': 'error_code', 'error_code': 'NR-1'}), obs(B)])
        _, verdict = self.run_case([current], layer='full', baseline=dispositions())
        self.assertEqual(verdict, 'failed')

    def test_invalid_verification_is_diagnostic(self):
        _, verdict = self.run_case([attempt(results=[obs(applicability='diagnostic'), obs(B)])])
        self.assertEqual(verdict, 'diagnostic_only')

    def test_stale_known_failure_requires_applicable_canonical_pass(self):
        value, _ = self.run_case([attempt(results=[obs(applicability='diagnostic'), obs(B)])],
                                 baseline=dispositions())
        self.assertEqual(value['scopes'][0]['stale_known_failures'], [])
        value, _ = self.run_case([attempt()], baseline=dispositions(), source_valid=False)
        self.assertEqual(value['scopes'][0]['stale_known_failures'], [])
        value, _ = self.run_case([attempt()], baseline=dispositions())
        self.assertEqual(len(value['scopes'][0]['stale_known_failures']), 1)

    def test_scope_and_observation_inputs_are_not_mutated(self):
        current = attempt()
        before = copy.deepcopy(current)
        compose({'run_id': RUN}, 'dev', [current], [scope()])
        self.assertEqual(current, before)

    def test_deferred_and_modes_remain_explicit_gaps(self):
        loom = UnitKey('stage', 'memory-model:loom', 'loom')
        declaration = Scope(str(loom), (loom,))
        value = compose({'run_id': RUN}, 'dev', [], [declaration])
        self.assertEqual(value['scopes'], [])
        _, verdict = self.run_case([], scopes=[scope(deferred={'reason': 'heavy input missing', 'backstop': 'full run'})])
        self.assertEqual(verdict, 'deferred')


TARGET = {"run_id": RUN}
IDENTITY = {"platform": {"system": "Linux", "machine": "x86_64"}, "build": "actual"}
AGGREGATE = "stage:workspace nextest and doctests"

def native_scope(key, **kwargs):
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


class WorkspaceEvidence(unittest.TestCase):
    def fixture(self, failed=True):
        declarations = [native_scope(AGGREGATE), native_scope("rust-test:p::a"), native_scope("rust-doctest:workspace")]
        observations = [observation(AGGREGATE, "fail", detail={"batch_root": "/actual/rust", "batch_index": batch(), "invocation": {"exit": {"code": 1}}}),
                        observation("rust-test:p::a", "fail" if failed else "pass"), observation("rust-doctest:workspace")]
        attempt = Attempt("current", RUN, observations, current=True, source=SOURCE)
        quarantine = {"schema": 1, "known_failures": [], "quarantine": [{"unit": "rust-test:p::a", "reason": "flaky", "owner": "rust", "exit_condition": "fixed", "review_by": "2999-01-01"}]}
        return declarations, attempt, quarantine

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
        historical = Attempt("historical", RUN, [member], source=SOURCE)
        value = compose(TARGET, "full", [attempt, historical], declarations)
        self.assertFalse(value["layer_ok"])
        member.attempt = "current"
        member.detail = {"batch_root": "/other-targeted/rust"}
        attempt.observations.append(member)
        value = compose(TARGET, "full", [attempt], declarations)
        self.assertFalse(value["layer_ok"])

    def test_environment_cancellation_and_missing_batch_never_satisfy_aggregate(self):
        declarations, attempt, disposition = self.fixture(False)
        changes = [("nextest", 101), ("prepare", 1), ("doctest", 101)]
        for native, code in changes:
            current = copy.deepcopy(attempt); current.observations[0].detail["batch_index"]["stages"][native]["returncode"] = code
            value = compose(TARGET, "full", [current], declarations, disposition)
            self.assertEqual(next(item for item in value["scopes"] if item["key"] == AGGREGATE)["verdict"], "not_run")
        for field, value in (("cancelled", [15]), ("error", "report error"), ("complete", False)):
            current = copy.deepcopy(attempt); current.observations[0].detail["batch_index"][field] = value
            self.assertFalse(compose(TARGET, "full", [current], declarations, disposition)["layer_ok"])
        attempt.observations[0].detail = {}
        self.assertFalse(compose(TARGET, "full", [attempt], declarations, disposition)["layer_ok"])

    def test_full_includes_heavy_members_and_ignores_quarantine(self):
        declarations, attempt, disposition = self.fixture(False)
        declarations.append(native_scope("rust-test:p::heavy", tier="heavy"))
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
        declarations[0].deferred = {"reason": "native full batch", "backstop": "manual CI"}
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


if __name__ == '__main__':
    unittest.main()
