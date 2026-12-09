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
"""Check development and the native shell stage pass the same System inputs."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification import run

OWNER = Path(__file__).resolve().parents[3]


class SystemIdentity(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.repo = self.root / 'repo'
        self.template = self.repo / run.DEFAULT_SYSTEM_ROLE_TEMPLATE_DIR
        (self.template / 'fe').mkdir(parents=True)
        (self.template / 'be').mkdir()
        (self.template / 'fe/config.properties').write_text('coordinator=true\n')
        self.server = self.root / 'novarocks'
        self.server.write_text('primary Server')
        self.server.chmod(0o700)
        self.declaration = {'env_inputs': [], 'heavy': None}
        self.runner = self.root / 'runner'
        self.runner.write_text('#!' + sys.executable + '\nimport json,sys\n'
            'if "--list-declarations" in sys.argv:\n'
            ' print(json.dumps({"schema":1,"scenarios":[{"name":"fixture/one",'
            '"declaration":' + repr(self.declaration) + '}]}))\n')
        self.runner.chmod(0o700)
        self.native = {'repo': str(self.repo), 'receipt': {
            'novarocks': {'path': str(self.server)},
            'novarocks-system-tests': {'path': str(self.runner)}},
            'settings': {'system_role_template_dir': str(self.template), 'fixture_budget_secs': 3600,
                         'system_role_template_sha256': run.identity_snapshot.role_template_digest(self.template),
                         'system_arguments': ['--cluster-size', '3', '--timeout-secs', '900']}}
        self.item = {'name': 'fixture/one', 'declaration': self.declaration}
        self.chosen = {'system_scenarios': [self.item], 'functional_verification': {
            'system': {'arguments': ['--member', 'system-scenario:fixture/one'], 'batch_requirements': []}}}
        self.capture = self.root / 'capture.py'
        self.capture.write_text('import json,sys\n'
            'json.dump({"argv":sys.argv[5:],"spec":json.load(open(sys.argv[2]))},open(sys.argv[1],"w"))\n')
        self.selection = self.root / 'selected'
        self.selection.write_text('fixture/one\n')
    def shell_facts(self):
        output = self.root / 'shell'
        output.mkdir()
        capture = output / 'facts.json'
        script = r'''source "$OWNER/tools/ci/lib/system_scenarios.sh"
ci_invocation_start() {
  "$PYTHON" "$CAPTURE_SCRIPT" "$CAPTURE" "$CI_INVOCATION_SPEC" "$@"
  echo captured
}
ci_invocation_finish() { :; }
ci_epoch() { echo 1; }
ci_bound_binary() { case "$1" in novarocks) echo "$PRIMARY" ;; novarocks-system-tests) echo "$RUNNER" ;; esac; }
ci_run_logged() { : >"$1"; }
ci_record_system_scenario() { :; }
ci_render_summary() { :; }
ci_run_system_scenarios "$RUNNER" "$PRIMARY" "$ROLE_TEMPLATE" "$OUTPUT/artifacts" 3 900 "$SELECTION"
'''
        env = dict(os.environ, OWNER=str(OWNER), PYTHON=sys.executable,
            CAPTURE_SCRIPT=str(self.capture), CAPTURE=str(capture), CI_RUN_DIR=str(output),
            REPO_ROOT=str(self.repo), RUNNER=str(self.runner), PRIMARY=str(self.server),
            ROLE_TEMPLATE=str(self.template),
            OUTPUT=str(output), SELECTION=str(self.selection))
        subprocess.run(['bash', '-c', script], env=env, check=True, capture_output=True, text=True)
        return json.loads(capture.read_text())

    def test_native_owner_and_development_share_the_same_single_server(self):
        native = self.shell_facts()
        target_argv = run.functional_argv(self.native, self.chosen, 'system',
                                         output=self.root / 'different-output')
        target_spec = run.functional_spec(self.native, self.chosen, 'system')
        self.assertEqual(target_spec['env_inputs'], native['spec']['env_inputs'])
        for argv in (native['argv'], target_argv):
            self.assertEqual(argv[0], str(self.runner))
            self.assertEqual(argv.count('--binary'), 1)
            self.assertEqual(argv[argv.index('--binary') + 1], str(self.server))
        for option in ('--role-template-dir', '--cluster-size', '--timeout-secs'):
            self.assertEqual(target_argv[target_argv.index(option) + 1],
                             native['argv'][native['argv'].index(option) + 1])
        self.assertEqual(target_argv[target_argv.index('--member') + 1], 'system-scenario:fixture/one')
        started = run.invocation_record.start(self.root / 'records', self.repo,
            'system-scenario', self.item['name'], ['system-scenario:fixture/one'],
            native['argv'], native['spec'], {})
        receipt = json.loads(started.read_text())
        self.assertEqual(receipt['argv'], native['argv'])
        self.assertEqual(receipt['role_template'], {
            'path': str(self.template.resolve()),
            'sha256': 'd1c31bf0e1fe83e4d60b08866a9f1acd39e70940e0f6199616c489f81ffcfab3',
        })

    def test_paused_input_discovery_is_retained_but_filtered_from_dispatch(self):
        active = 'system-scenario:fixture/one'
        paused = 'system-scenario:fixture/paused'
        active_row = {'id': active, 'explicit': True,
                      'reasons': [{'feature': 'limit', 'role': 'primary'}]}
        paused_row = {'id': paused, 'explicit': True, 'reasons': []}
        batch = [{'launch_profile': 'performance', 'members': [active]}]
        original = {'selection': {'members': [active_row, paused_row],
                                  'paused': [{'id': paused, 'reason': 'provider disabled'}]},
                    'batch_requirements': batch}
        def list_dispatch(side, argv):
            self.assertEqual(side, 'system')
            self.assertEqual(argv, ['--feature', 'limit', '--member', active])
            return {'selection': {'members': [active_row], 'paused': []},
                    'batch_requirements': batch}

        argv, members = run.functional.system_execution_selection(
            ['limit'], {active: [], paused: []}, original, list_dispatch)
        self.assertEqual(members, [active])
        self.assertEqual(original['selection']['paused'][0]['id'], paused)
        side = self.chosen['functional_verification']['system']
        side['arguments'] = ['--feature', 'limit', '--member', active, '--member', paused]
        side['execution_arguments'] = argv
        side['batch_requirements'] = batch
        for output in (None, self.root / 'artifacts'):
            dispatch = run.functional_argv(self.native, self.chosen, 'system', output=output)
            self.assertNotIn(paused, dispatch)
            self.assertIn(active, dispatch)

        def changed_profile(side, argv):
            result = list_dispatch(side, argv)
            result['batch_requirements'] = [dict(batch[0], launch_profile='fault-scenario')]
            return result
        with self.assertRaisesRegex(ValueError, 'differs from the original discovery'):
            run.functional.system_execution_selection(
                ['limit'], {active: [], paused: []}, original, changed_profile)

    def test_loads_v5_and_v6_without_rewriting_frozen_argv(self):
        path = self.root / 'selection.json'
        argument_sets = {5: ['--member', 'system-scenario:fixture/one'],
                         6: ['--feature', 'limit']}
        for schema, expected in argument_sets.items():
            side = dict(self.chosen['functional_verification']['system'])
            if schema == 6:
                side['execution_arguments'] = expected
            choice = dict(self.chosen, functional_verification={'system': side})
            serialized = json.dumps({'schema': schema, 'selection': choice})
            path.write_text(serialized)
            saved = run.read_json(path, run.READABLE_FROZEN_SELECTION_SCHEMAS)
            argv = run.functional_argv(self.native, saved['selection'], 'system')
            self.assertEqual(argv[-3:-1], expected)
            self.assertEqual(path.read_text(), serialized)

    def test_template_override_is_bound_to_frozen_directory_content(self):
        custom = self.root / 'custom template'
        custom.mkdir()
        path = custom / 'fe.properties'
        path.write_text('initial')
        self.native['settings'].update(
            system_role_template_dir=str(custom),
            system_role_template_sha256=run.identity_snapshot.role_template_digest(custom))
        argv = run.functional_argv(self.native, self.chosen, 'system', output=self.root / 'output')
        self.assertEqual(argv[3:5], ['--role-template-dir', str(custom)])
        spec = run.functional_spec(self.native, self.chosen, 'system')
        path.write_text('changed')
        with self.assertRaisesRegex(ValueError, 'role template differs'):
            run.invocation_record.start(self.root / 'records', self.repo, 'functional-system',
                                        self.item['name'], [], argv, spec)

    def test_missing_and_empty_owner_environment_declarations_stay_distinct(self):
        item = dict(self.item, declaration=dict(self.declaration, env_inputs=None))
        chosen = dict(self.chosen, system_scenarios=[item])
        self.assertEqual(run.functional_spec(self.native, chosen, 'system')['env_inputs_by_owner'], {'fixture/one': None})
        self.assertEqual(run.functional_spec(self.native, self.chosen, 'system')['env_inputs_by_owner'], {'fixture/one': []})


if __name__ == '__main__':
    unittest.main()
