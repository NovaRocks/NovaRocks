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
"""Native stage descriptions share the real command boundary with execution."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

REPO=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(REPO/'tools/ci'))
from verification import run
import invocation_record as record


class Stages(unittest.TestCase):
    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='stage-identity-')
        self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)
        self.native={'inputs':str(self.root/'inputs')}

    def test_real_describe_boundary_does_not_execute_or_create_runtime(self):
        marker=self.root/'executed';bin_dir=self.root/'bin';bin_dir.mkdir()
        cargo=bin_dir/'cargo';cargo.write_text('#!/bin/sh\necho executed >"$STAGE_EXECUTION_MARKER"\nexit 91\n');cargo.chmod(0o755)
        environment=dict(os.environ,PATH=str(bin_dir)+os.pathsep+os.environ['PATH'],STAGE_EXECUTION_MARKER=str(marker))
        for name in ('CI build inputs','locked Cargo metadata','cargo fmt','cargo clippy','Cargo dependency policy','unused dependencies','workspace nextest and doctests','memory-model:loom','control-runtime:loom','resource-api:loom'):
            output=self.root/('runtime-'+name.replace('/','-'))
            result=subprocess.run(['bash',str(REPO/'tools/ci/local-full-ci.sh'),'--describe-stage',name,str(self.root/'absent-receipt'),str(output)],cwd=REPO,env=environment,text=True,capture_output=True)
            self.assertEqual(result.returncode,0,result.stderr)
            value=json.loads(result.stdout)
            self.assertEqual(value['name'],name)
            self.assertEqual(value['argv'],value['spec']['native_command'])
            self.assertFalse(output.exists())
        self.assertFalse(marker.exists())

    def test_real_default_stage_and_target_keep_the_native_argv(self):
        output=self.root/'native';output.mkdir()
        shell="""source tools/ci/local-full-ci.sh --source-only
CI_RUN_DIR="$1"
ci_record_stage() { :; }
ci_render_summary() { :; }
run_fail_fast_stage 'CI build inputs' stage.log ci_validate_build_inputs dev
"""
        # This fixture exercises the standalone fallback inside the enclosing CI run.
        environment = {key: value for key, value in os.environ.items() if key not in record.VERIFICATION_ENV.values()}
        result=subprocess.run(['bash','-c',shell,'fixture',str(output)],cwd=REPO,env=environment,text=True,capture_output=True)
        self.assertEqual(result.returncode,0,result.stderr)
        path=next(p for p in (output/'invocations').glob('*.json') if not p.name.endswith('.started.json'))
        actual=json.loads(path.read_text())
        item={'name':'CI build inputs'}
        spec=run.stage_spec(REPO,self.native,item,self.root/'wrapper-output')
        self.assertEqual(actual['argv'], spec['native_command'])
        self.assertEqual(actual['argv'], ['ci_validate_build_inputs', 'dev'])
        self.assertEqual(actual['run_id'], output.name)
        self.assertEqual(actual['exit']['code'], 0)

    def test_selected_middle_stage_preserves_native_failure_and_runs_no_other_commands(self):
        marker=self.root/'cargo-args';bin_dir=self.root/'bin';bin_dir.mkdir()
        cargo=bin_dir/'cargo'
        cargo.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >>"$STAGE_EXECUTION_MARKER"\nexit 23\n')
        cargo.chmod(0o755)
        env=dict(os.environ,PATH=str(bin_dir)+os.pathsep+os.environ['PATH'],STAGE_EXECUTION_MARKER=str(marker))
        result=subprocess.run(['bash',str(REPO/'tools/ci/local-full-ci.sh'),'--run-stage','Cargo dependency policy',
            str(self.root/'unused-receipt'),str(self.root/'output')],cwd=REPO,env=env,text=True,capture_output=True)
        self.assertEqual(marker.read_text().splitlines(),['deny --locked check bans licenses sources'])
        self.assertEqual(result.returncode,23,result.stderr)
        self.assertEqual(result.stderr,'')

    def test_engineering_steps_propagate_their_own_failure(self):
        marker = self.root / 'commands'
        cargo = self.root / 'cargo'
        cargo.write_text("""#!/bin/sh
echo "$*" >> "$TRACE"
if [ "$*" = "metadata --locked --no-deps --format-version 1" ]; then
    echo '{"packages":[{"id":"a","name":"a","manifest_path":"/tmp/a/Cargo.toml"}],"workspace_members":["a"]}'
    exit 0
fi
exit 23
""")
        cargo.chmod(0o755)
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ["PATH"], TRACE=str(marker))
        for stage, commands in (("cargo fmt", ["metadata --locked --no-deps --format-version 1",
                                               "fmt --package a --check"]),
                                ("locked Cargo metadata", ["metadata --locked --format-version 1"]),
                                ("cargo clippy", [f"clippy --workspace --profile dev --locked --target-dir {REPO}/target --all-targets -- -D warnings"])):
            with self.subTest(stage=stage):
                marker.write_text("")
                result = subprocess.run(run.stage_argv(REPO, self.native, {"name":stage}, self.root/stage),
                                        cwd=REPO, env=env, text=True, capture_output=True)
                self.assertEqual(result.returncode, 23, result.stderr)
                self.assertEqual(marker.read_text().splitlines(), commands)

    def test_record_keeps_native_and_dispatcher_commands(self):
        script = self.root / 'native'
        script.write_text('#!/bin/sh\nexit 0\n')
        script.chmod(0o100)
        config = self.root / 'config'
        config.write_text('config-one')
        argv = [str(script), '--config', str(config)]
        spec = record.stage_descriptor('fixture', argv)['spec']
        wrapper = ['bash', str(REPO/'tools/ci/local-full-ci.sh'), '--run-stage',
                   'fixture', 'receipt', 'output-one']
        path = record.start(self.root, self.root, 'stage', 'fixture', ['stage:fixture'],
                            wrapper, spec)
        saved = json.loads(path.read_text())
        self.assertEqual(saved['argv'], wrapper)
        self.assertEqual(saved['native_argv'], argv)

    def test_unknown_stage_description_fails_and_cannot_bootstrap(self):
        output=self.root/'runtime'
        value=subprocess.run(['bash',str(REPO/'tools/ci/local-full-ci.sh'),'--describe-stage','unknown-stage',str(self.root/'absent-receipt'),str(output)],cwd=REPO,text=True,capture_output=True)
        self.assertNotEqual(value.returncode,0)
        self.assertFalse(output.exists())


if __name__=='__main__':unittest.main()
