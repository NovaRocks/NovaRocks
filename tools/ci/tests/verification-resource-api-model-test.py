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

"""Check native model selection and require actual execution of all stop models."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / 'tools/ci'))
from verification import run
from verification.select import select


class StopModels(unittest.TestCase):
    def test_only_complete_model_execution_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            cargo = Path(tmp) / 'cargo'
            cargo.write_text("""#!/usr/bin/env python3
import os, sys
assert '--cfg loom' in os.environ['RUSTFLAGS']
assert sys.argv[1:4] == ['test', '-p', 'novarocks-resource-api']
case = os.environ['TEST_CASE']
names = ['stop::loom_tests::' + s + '_and_stop' for s in ['register','replace','unregister']]
if case == 'empty': names.clear()
if case == 'missing': names.pop()
if sys.argv[-1] == '--list':
    for name in names: print(name + ': test')
else:
    if case == 'skipped': names.pop()
    for name in names: print('test ' + name + ' ... ok')
    print(f'test result: ok. {len(names)} passed; 0 failed; 0 ignored;')
    if case == 'failed': sys.exit(1)
""")
            cargo.chmod(0o755)
            env = {k: v for k, v in os.environ.items()
                   if not k.startswith('LOOM_') and k != 'CARGO_ENCODED_RUSTFLAGS'}
            env['PATH'] = tmp + os.pathsep + env['PATH']
            for case in ['ok', 'empty', 'missing', 'skipped', 'failed', 'override']:
                with self.subTest(case=case):
                    extra = {'CARGO_ENCODED_RUSTFLAGS': '-Copt-level=0'} if case == 'override' else {}
                    result = subprocess.run(['bash', 'tools/ci/resource-api-model-checks.sh'],
                                            cwd=REPO, env=dict(env, TEST_CASE=case, **extra),
                                            text=True, capture_output=True)
                    self.assertEqual(result.returncode == 0, case == 'ok', result.stderr)

    def test_changes_select_independent_loom_and_require_a_receipt(self):
        stages = json.loads(subprocess.check_output(
            ['bash', 'tools/ci/local-full-ci.sh', '--list-stages'], cwd=REPO))
        for path in ['novarocks/resource/api/src/stop.rs', 'tools/ci/resource-api-model-checks.sh']:
            selection = select([path], {'version': 1, 'workspace_members': [], 'packages': []},
                               stages, {'rules': []}, REPO)
            stage = next(row for row in selection['stages'] if row['name'] == 'resource-api:loom')
            self.assertEqual((stage['tier'], stage['mode']), ('full', 'loom'))
            delivery = run.independent_delivery({
                'layer_ok': True, 'independent_obligations': [{'key': 'stage:resource-api:loom#loom'}]
            }, {}, [])
            self.assertEqual(delivery['status'], 'incomplete')


if __name__ == '__main__':
    unittest.main()
