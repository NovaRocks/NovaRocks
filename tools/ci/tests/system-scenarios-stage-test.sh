#!/usr/bin/env bash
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

# Behaviour tests exercise native selection and Cargo orchestration with fakes.
set -euo pipefail
# Each synthetic run derives its identity from its own output directory.
unset NOVA_VERIFY_RUN_ID NOVA_VERIFY_ATTEMPT_ID NOVA_VERIFY_INVOCATION_ID
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
source "$REPO_ROOT/tools/ci/lib/logging.sh"
source "$REPO_ROOT/tools/ci/lib/command.sh"
source "$REPO_ROOT/tools/ci/lib/system_scenarios.sh"
source "$REPO_ROOT/tools/ci/lib/sql_suites.sh"
tmpdir="$(mktemp -d)"
tmpdir="$(cd "$tmpdir" && pwd -P)"
trap 'rm -rf "$tmpdir"' EXIT
real_repo="$REPO_ROOT"
mkdir -p "$tmpdir/bin" "$tmpdir/repo/tools" "$tmpdir/base/be" "$tmpdir/base/fe"
printf 'coordinator=true\n' >"$tmpdir/base/fe/config.properties"
ln -s "$REPO_ROOT/tools/ci" "$tmpdir/repo/tools/ci"
REPO_ROOT="$tmpdir/repo"
export FAKE_CARGO_CALLS="$tmpdir/cargo.calls" FAKE_SCENARIO_CALLS="$tmpdir/scenario.calls"
cat >"$tmpdir/bin/cargo" <<'CARGO'
#!/usr/bin/env bash
set -euo pipefail
if [ "${1:-}" = --version ]; then echo "cargo fixture"; exit 0; fi
printf '%s\n' "$*" >>"$FAKE_CARGO_CALLS"
if [ -n "${FAKE_CARGO_FAILURE:-}" ]; then exit "$FAKE_CARGO_FAILURE"; fi
python3 - "$@" <<'ARTIFACTS'
from pathlib import Path
import json, os, sys
args=sys.argv[1:]
target=Path(args[args.index('--target-dir')+1]) / 'debug'
target.mkdir(parents=True, exist_ok=True)
if args[0] != 'build':
    sys.exit(0)
names=['novarocks','novarocks-sql-test','novarocks-system-tests','novarocks-error-manifest']
for name in names:
    if name == os.environ.get('FAKE_CARGO_OMIT'): continue
    path=target/name
    if name == 'novarocks-system-tests':
        text=Path(os.environ['FAKE_RUNNER_TEMPLATE']).read_text()
    else:
        info=dict(schema_version=1, actual_cfg=dict(debug_assertions=True), capabilities=[dict(owner='fixture',compiled_capabilities=['test-controls'])])
        text='#!/usr/bin/env python3\nimport json, sys\n' + ("if '--list-suites' in sys.argv:\n print('filter\\nssb' if '--include-explicit' in sys.argv else 'filter')\n sys.exit(0)\n" if name == 'novarocks-sql-test' else '') + 'print(' + repr(json.dumps(info)) + ')\n'
    path.write_text(text); path.chmod(0o755)
    print(json.dumps(dict(reason='compiler-artifact', target=dict(name=name, kind=['bin']),profile=dict(test=False), executable=str(path))))
ARTIFACTS
CARGO
cat >"$tmpdir/runner" <<'RUNNER'
#!/usr/bin/env bash
set -euo pipefail
if [ "${1:-}" = --build-info ]; then
  echo '{"schema_version":1,"actual_cfg":{"debug_assertions":true},"capabilities":[{"owner":"runner","compiled_capabilities":["test-controls"]}]}'
  exit 0
fi
mode="${1:-}"; shift || true
case "$mode" in
  --list-default) [ -z "${FAKE_EMPTY_REGISTRY:-}" ] || exit 0; [ -z "${FAKE_REGISTRY_FAILURE:-}" ] || exit 19; printf 'alpha/one\nbeta/two\n'; exit ;;
  --list-declarations|--binary)
    if [ "$mode" = --list-declarations ] || [[ "$*" == *--check-run-inputs* ]]; then
      python3 - "$mode" "$@" <<'DECLARATIONS'
import json, os, sys
args = sys.argv[1:]
names = [args[i+1] for i, arg in enumerate(args) if arg == '--only']
if not names:
    names = ['alpha/one','beta/two','gamma/three','delta/paused']
units = ['system-scenario:' + name for name in names]
rows, groups = [], {}
for unit, name in zip(units, names):
    profile = 'performance' if name == 'beta/two' else 'fault-scenario'
    groups.setdefault(profile, []).append(unit)
    rows.append(dict(id=unit, name=name, paused=name == 'delta/paused', default=name in ('alpha/one','beta/two'),
                     launch_profile=profile, declaration=dict(env_inputs=[], heavy=None)))
selection=dict(empty=[], paused=[], features=[], explicit_members=units, members=[dict(id=u) for u in units])
if '--check-run-inputs' in args:
    with open(os.environ['FAKE_SCENARIO_CALLS'] + '.checks', 'a') as f:
        print(*names, file=f)
    if os.getenv('FAKE_MISSING_INPUT'):
        print(json.dumps(dict(selection=selection, issue=dict(unit=units[-1], input='missing'))))
        sys.exit(1)
    print(json.dumps(dict(selection=selection, bindings={u:dict(name=n) for u,n in zip(units,names)})))
else:
    batches = [dict(launch_profile=p, members=members) for p,members in groups.items()]
    if os.getenv('FAKE_BAD_PROFILE'):
        batches[0]['launch_profile']='other'
    print(json.dumps(dict(schema=1, scenarios=rows, selection=selection, batch_requirements=batches)))
DECLARATIONS
      exit
    fi ;;
esac
set -- "$mode" "$@"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --only) scenario="$2"; shift 2 ;;
    --artifact-root) artifact_root="$2"; shift 2 ;;
    --binary) [ -z "${server:-}" ] && [ -x "$2" ] || exit 4; server="$2"; shift 2 ;;
    --role-template-dir) template="$2"; shift 2 ;;
    --cluster-size) cluster_size="$2"; shift 2 ;;
    --timeout-secs) shift 2 ;;
    *) exit 2 ;;
  esac
done
[ -n "${server:-}" ] && [ -d "${template:-}" ] || exit 4
python3 - "$artifact_root/${scenario//\//-}" "${FAKE_SCENARIO_CLEANUP:-ok}" "$scenario" "${FAKE_COLLECTION_EVIDENCE:-}" "${FAKE_SCENARIO_FAILURE:-}" "$template" "$cluster_size" <<'TEARDOWN'
import hashlib,json,sys,os
from pathlib import Path
root=Path(sys.argv[1]);root.mkdir(parents=True,exist_ok=True)
name = sys.argv[3]
unit = 'system-scenario:' + name
owner = Path(os.environ['NOVAROCKS_TEST_RUN_ROOT'])
profile = 'performance' if name == 'beta/two' else 'fault-scenario'
status = 'failed' if name == sys.argv[5] else 'passed'
bindings = json.loads(Path(os.environ['NOVA_SYSTEM_INPUT_BINDINGS']).read_text())
assert bindings == {unit:dict(name=name)}
run = {k:os.environ['NOVA_VERIFY_' + k.upper()] for k in ('run_id','attempt_id','invocation_id')}
failures = [dict(source=src, phase='body') for src in os.getenv('FAKE_SOURCES','assertion').split(',')] if status=='failed' else []
row = dict(id=unit, name=name, state='finished', dispatch=status, inputs=bindings[unit], failures=failures,
           deadline_reached=False, artifact_root=root.name, fixture_registrations=[],
           evidence=root.name+'/scenario-evidence.json', teardown=root.name+'/scenario-teardown.json')
(root.parent/'system-invocation.json').write_text(json.dumps(dict(schema=1, verification_run=run,
    status=status, failure_phase='scenario' if status=='failed' else None, members=[row],
    batches=[dict(launch_profile=profile,members=[unit])],process_owner_root=str(owner),
    process_exit=str(owner/'executor.json'),process_cleanup=str(owner/'cleanup-summary.json'))))
if sys.argv[2]!='missing':
    resource=[] if sys.argv[2] in ('ok','mismatch') else [{"state":sys.argv[2]}]
    (root/'scenario-teardown.json').write_text(json.dumps({"schema":1,"scenario":name,"fixture":{"launch_config":"ok","teardown":{"status":"ok"},"resources":resource},"cluster":{"launch":"ok","shutdown":"ok","partial_cleanup":None}}))
cluster_size = int(sys.argv[7])
roles = [
    {'role': role, 'backend_index': index,
     'effective_config': {'schema_version': 2, 'outcome': 'prepared', 'roles': [{'role': role}]}}
    for role, index in [('coordinator', None)] + [('worker', i) for i in range(cluster_size)]
]
config = {'schema_version': 4, 'semantics': {
    'launch_profile': profile, 'cluster_size': cluster_size, 'roles': roles}}
raw = json.dumps(config).encode()
digest = hashlib.sha256(raw).hexdigest()
(root/'scenario-effective-launch-config.json').write_bytes(raw)
(root/'scenario-evidence.json').write_text(json.dumps({
    'schema_version': 6, 'scenario': 'wrong' if sys.argv[2]=='mismatch' else sys.argv[3],
    'outcome': 'failed' if sys.argv[3] == sys.argv[5] else 'passed',
    'role_template_dir': str(Path(sys.argv[6]).resolve()),
    'role_template_sha256': 'd1c31bf0e1fe83e4d60b08866a9f1acd39e70940e0f6199616c489f81ffcfab3',
    'launch_profile': profile, 'cluster_size': cluster_size,
    'effective_launch_config_sha256': digest, 'effective_launch_config_semantics_sha256': digest,
    'effective_launch_config': config,
}))
TEARDOWN
printf '%s\n' "$scenario" >>"$FAKE_SCENARIO_CALLS"
if [ "$scenario" = "${FAKE_SCENARIO_FAILURE:-}" ]; then echo 'original scenario error --rerun fake_scenario_secret' >&2; exit "${FAKE_SCENARIO_EXIT:-23}"; fi
RUNNER
chmod +x "$tmpdir/bin/cargo" "$tmpdir/runner"
export FAKE_RUNNER_TEMPLATE="$tmpdir/runner"
export PATH="$tmpdir/bin:$PATH"
export NOVA_CI_ARTIFACT_RECEIPT="$tmpdir/artifacts.json"
ci_prepare_main "$NOVA_CI_ARTIFACT_RECEIPT" --registered
[ "$(wc -l <"$FAKE_CARGO_CALLS" | tr -d ' ')" = 1 ]
grep -F -- 'build --workspace --profile dev --locked' "$FAKE_CARGO_CALLS" >/dev/null
# Cargo options remain before libtest's separator.
ci_main_cargo test --tests narrowed -- --exact
python3 - "$FAKE_CARGO_CALLS" <<'ARGS'
import sys
args=open(sys.argv[1]).read().splitlines()[-1].split()
assert args[:4] == ['test','--workspace','--profile','dev']
assert args[args.index('--')+1:] == ['--exact']
ARGS
binary="$(ci_bound_binary novarocks)"
runner="$(ci_bound_binary novarocks-system-tests)"
ci_capture_main_builds "$NOVA_CI_ARTIFACT_RECEIPT" "$tmpdir/info"
[ "$(ci_discover_sql_suites "$REPO_ROOT" default)" = filter ]
[ "$(ci_discover_sql_suites "$REPO_ROOT")" = $'filter\nssb' ]
CI_RUN_DIR="$tmpdir/run"; mkdir -p "$CI_RUN_DIR"
CI_SUMMARY="$CI_RUN_DIR/summary.md"
ci_init_summary_state
ci_select_system_scenarios "$runner" "$tmpdir/default"
ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/runtime" 3 30 "$tmpdir/default"
[ "$(cat "$FAKE_SCENARIO_CALLS")" = $'alpha/one\nbeta/two' ]

(
  source "$real_repo/tools/ci/local-full-ci.sh" --source-only
  CI_RUN_DIR="$tmpdir/full-selection"
  CI_SUMMARY="$CI_RUN_DIR/summary.md"
  CI_STARTED_EPOCH="$(ci_epoch)"
  SYSTEM_SCENARIO_ROLE_TEMPLATE_DIR="$tmpdir/base"
  mkdir -p "$CI_RUN_DIR"
  ci_init_summary_state
  ci_list_stages >"$CI_RUN_DIR/stages.json"
  bash "$real_repo/tools/ci/local-full-ci.sh" --describe-stage \
    "functional default scenario selection" "$NOVA_CI_ARTIFACT_RECEIPT" "$CI_RUN_DIR" >"$CI_RUN_DIR/stage.json"
  python3 - "$runner" "$CI_RUN_DIR" <<'STAGE'
import json, sys
from pathlib import Path
runner, output = sys.argv[1], Path(sys.argv[2])
stages = {stage['name'] for stage in json.loads((output/'stages.json').read_text())['stages']}
assert 'functional default scenario selection' in stages
assert not {'native-compatibility', 'selected system program preparation'} & stages
descriptor = json.loads((output/'stage.json').read_text())
assert descriptor['argv'] == ['ci_select_system_scenarios', runner, str(output/'system/selected.txt')]
STAGE
  bash "$real_repo/tools/ci/local-full-ci.sh" --run-stage \
    "functional default scenario selection" "$NOVA_CI_ARTIFACT_RECEIPT" "$CI_RUN_DIR"
  [ "$(cat "$CI_RUN_DIR/system/selected.txt")" = $'alpha/one\nbeta/two' ]
  : >"$FAKE_SCENARIO_CALLS"
  SYSTEM_SCENARIO_SELECTION="$CI_RUN_DIR/system/selected.txt"
  CI_SCOPE=partial
  run_system_scenarios_stage
  [ "$(cat "$FAKE_SCENARIO_CALLS")" = $'alpha/one\nbeta/two' ]
  python3 - "$runner" "$binary" "$CI_RUN_DIR" <<'ARGUMENTS'
import json, sys
from pathlib import Path
runner, server, output = sys.argv[1], sys.argv[2], Path(sys.argv[3])
scenes = [json.loads(path.read_text()) for path in (output/'invocations').glob('*.json')
          if not path.name.endswith('.started.json')]
scenes = [scene for scene in scenes if scene['kind'] == 'system-scenario']
assert len(scenes) == 2
for scene in scenes:
    args = scene['native_argv']
    assert scene['argv'][2:4] == ['functional-side','--output']
    assert scene['argv'][6:] == args
    assert scene['wrapper_exit'] == scene['exit']['code'] == 0
    assert args[:3] == [runner, '--binary', server]
    assert args.count('--binary') == 1
    assert args[3] == '--role-template-dir'
    assert '--config' not in args
    assert scene['role_template']['path'] == str(Path(args[4]).resolve())
    assert scene['role_template']['sha256'] == 'd1c31bf0e1fe83e4d60b08866a9f1acd39e70940e0f6199616c489f81ffcfab3'
    assert scene['programs']['primary'] == server
ARGUMENTS
)
[ "$(grep -c '^build ' "$FAKE_CARGO_CALLS")" = 1 ]

CI_RUN_DIR="$tmpdir/failure"; mkdir -p "$CI_RUN_DIR"
CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
export FAKE_SCENARIO_FAILURE=beta/two
code=0
ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/failure" 3 30 "$tmpdir/default" || code=$?
[ "$code" = 23 ]
grep -q 'original scenario error' "$CI_RUN_DIR/system/beta-two.log"
unset FAKE_SCENARIO_FAILURE

# Registry failures and empty sets must not disappear as successful work.
export FAKE_REGISTRY_FAILURE=1
code=0; ci_select_system_scenarios "$runner" "$tmpdir/selected" || code=$?
[ "$code" = 19 ]
unset FAKE_REGISTRY_FAILURE
export FAKE_EMPTY_REGISTRY=1
code=0; ci_select_system_scenarios "$runner" "$tmpdir/selected" || code=$?
[ "$code" = 2 ]
unset FAKE_EMPTY_REGISTRY
cat >"$tmpdir/failed-info" <<'INFO'
#!/usr/bin/env bash
echo 'actual report failure' >&2
exit 9
INFO
chmod +x "$tmpdir/failed-info"
code=0; ci_capture_build_info "$tmpdir/failed-info" "$tmpdir/failed-report" || code=$?
[ "$code" = 9 ] && [ "$(cat "$tmpdir/failed-report.exit")" = 9 ]
grep -qx 'actual report failure' "$tmpdir/failed-report.stderr.log"
cat >"$tmpdir/false-capability" <<'INFO'
#!/usr/bin/env bash
echo '{"schema_version":1,"actual_cfg":{"debug_assertions":true},"capabilities":[{"owner":"runner","compiled_capabilities":[]}]}'
INFO
chmod +x "$tmpdir/false-capability"
if ci_capture_build_info "$tmpdir/false-capability" "$tmpdir/false-report"; then exit 1; fi

# Missing programs and the actual Cargo exit remain failures.
export FAKE_CARGO_OMIT=novarocks-sql-test
if ci_prepare_main "$tmpdir/missing" --registered 2>/dev/null; then exit 1; fi
unset FAKE_CARGO_OMIT
export FAKE_CARGO_FAILURE=7
code=0; ci_prepare_main "$tmpdir/failed" --registered || code=$?
[ "$code" = 7 ] && [ "$(cat "$tmpdir/failed.cargo.exit")" = 7 ]
unset FAKE_CARGO_FAILURE
ci_prepare_main "$NOVA_CI_ARTIFACT_RECEIPT" --registered
# The full stage may execute the runner and observe both executable paths.
# It must not read the primary program's contents for evidence.
chmod 100 "$binary"
[ "$(ci_bound_binary novarocks)" = "$binary" ]
CI_RUN_DIR="$tmpdir/execute-only"; mkdir -p "$CI_RUN_DIR"
CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
: >"$FAKE_SCENARIO_CALLS"
ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/artifacts" 3 30 "$tmpdir/default"
[ "$(cat "$FAKE_SCENARIO_CALLS")" = $'alpha/one\nbeta/two' ]
if RUSTFLAGS=invalid ci_validate_build_environment 2>/dev/null; then exit 1; fi

# Invocation facts preserve native failures, panic exits, inferred signals and
# producer cleanup independently. A zero exit cannot replace valid evidence.
runner="$(ci_bound_binary novarocks-system-tests)"
binary="$(ci_bound_binary novarocks)"
printf 'alpha/one\nbeta/two\n' >"$tmpdir/invocation-selection"
for native_exit in 0 1 101 143; do
  for cleanup_state in ok missing cleanup_failed unsettled mismatch; do
    CI_RUN_DIR="$tmpdir/invocation-$native_exit-$cleanup_state"
    mkdir -p "$CI_RUN_DIR"
    CI_SUMMARY="$CI_RUN_DIR/summary.md"
    ci_init_summary_state
    export FAKE_SCENARIO_EXIT="$native_exit" FAKE_SCENARIO_CLEANUP="$cleanup_state"
    if [ "$native_exit" = 0 ]; then unset FAKE_SCENARIO_FAILURE; else export FAKE_SCENARIO_FAILURE=alpha/one; fi
    code=0
    ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/artifacts" 3 30 "$tmpdir/invocation-selection" || code=$?
    expected="$native_exit"
    if [ "$native_exit" = 0 ] && [ "$cleanup_state" != ok ]; then expected=1; fi
    [ "$code" = "$expected" ]
    python3 - "$CI_RUN_DIR" "$native_exit" "$cleanup_state" <<'ASSERT_INVOCATION'
import json,sys
from pathlib import Path
root=Path(sys.argv[1]);code=int(sys.argv[2]);state=sys.argv[3]
files=sorted(p for p in (root/'invocations').glob('*.json') if not p.name.endswith('.started.json'))
assert len(files)==(2 if code==0 and state=="ok" else 1)
value=json.loads(files[0].read_text())
assert value['exit']['code']==code
assert value['exit']['signal_inferred']==('SIGTERM' if code==143 else None)
assert value['cleanup']['summary']=={'mismatch':'ok','ok':'ok','missing':'unknown','cleanup_failed':'violation','unsettled':'unknown'}[state]
assert value['run_id'] == root.name and value['attempt_id'] == root.name
assert value['programs']['primary'] == value['argv'][value['argv'].index('--binary')+1]
assert len(json.loads((root/'selection.json').read_text())['units'])==2
assert Path(value['materials']['evidence']).is_file()
ASSERT_INVOCATION
  done
done
unset FAKE_SCENARIO_FAILURE FAKE_SCENARIO_EXIT FAKE_SCENARIO_CLEANUP
# Explicit collection retains the original failure and visits later independent
# scenarios only after native run ownership, terminal and cleanup facts are complete.
export FAKE_COLLECTION_EVIDENCE=1 FAKE_SCENARIO_FAILURE=alpha/one FAKE_SCENARIO_EXIT=1
CI_COLLECT_ALL=true
CI_RUN_DIR="$tmpdir/collection-complete"; mkdir -p "$CI_RUN_DIR"
CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
: >"$FAKE_SCENARIO_CALLS"
code=0
ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/artifacts" 3 30 "$tmpdir/invocation-selection" collect-all || code=$?
[ "$code" = 1 ] && [ "$CI_SYSTEM_COLLECTION_COMPLETE" = true ]
[ "$(cat "$FAKE_SCENARIO_CALLS")" = $'alpha/one\nbeta/two' ]
ci_render_summary FAIL
grep -q fake_scenario_secret "$CI_RUN_DIR/system/alpha-one.log"
if grep -q fake_scenario_secret "$CI_SUMMARY"; then exit 1; fi
python3 -B - "$CI_RUN_DIR" "$real_repo/tools/ci" <<'ASSERT_COLLECTION'
import json,sys
from pathlib import Path
root=Path(sys.argv[1])
records=[json.loads(p.read_text()) for p in sorted((root/'invocations').glob('*.json')) if not p.name.endswith('.started.json')]
assert [row['exit']['code'] for row in records]==[1,0]
assert all(json.loads(p.read_text())['safe_to_continue'] for p in (root/'collection/system').glob('*.json'))
sys.path.insert(0, sys.argv[2])
from verification.regression_report import build, local_file
(root/'request.json').write_text(json.dumps(dict(schema=1, scope='default', collect_all=True)))
(root/'outcome.json').write_text(json.dumps(dict(schema=1, status=1, stop='collection-finished')))
report = build(root)
assert 'fake_scenario_secret' not in json.dumps(report)
assert report['outcome']['status'] == 1
assert report['first_faults'][0]['unit'] == 'system-scenario:alpha/one'
moved = root.rename(root.with_name('moved-collection'))
for call in report['calls'].values():
    for key in ('log', 'evidence', 'teardown', 'effective_launch_config', 'collection'):
        assert local_file(moved, call['refs'][key]).is_file()
ASSERT_COLLECTION
# PASS without cleanup is not safe, and a real failure with unknown cleanup
# cannot let a later scenario run. The default still stops at its first error.
for mode in missing cleanup_failed unsettled mismatch; do
  for first_exit in 0 1; do
    export FAKE_SCENARIO_CLEANUP="$mode" FAKE_SCENARIO_EXIT="$first_exit"
    if [ "$first_exit" = 0 ]; then unset FAKE_SCENARIO_FAILURE; else export FAKE_SCENARIO_FAILURE=alpha/one; fi
    CI_RUN_DIR="$tmpdir/collection-$mode-$first_exit"; mkdir -p "$CI_RUN_DIR"
    CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
    : >"$FAKE_SCENARIO_CALLS"
    code=0
    ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/artifacts" 3 30 "$tmpdir/invocation-selection" collect-all || code=$?
    [ "$code" != 0 ] && [ "$CI_SYSTEM_COLLECTION_COMPLETE" = false ]
    [ "$(cat "$FAKE_SCENARIO_CALLS")" = alpha/one ]
  done
done
# A caller without the explicit policy keeps fail-fast even with a similarly
# named inherited variable.
CI_COLLECT_ALL=true
unset FAKE_SCENARIO_CLEANUP
export FAKE_SCENARIO_FAILURE=alpha/one FAKE_SCENARIO_EXIT=23
CI_RUN_DIR="$tmpdir/default-still-failfast"; mkdir -p "$CI_RUN_DIR"
CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
: >"$FAKE_SCENARIO_CALLS"
code=0
ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/artifacts" 3 30 "$tmpdir/invocation-selection" || code=$?
[ "$code" = 23 ] && [ "$(cat "$FAKE_SCENARIO_CALLS")" = alpha/one ]
unset FAKE_COLLECTION_EVIDENCE FAKE_SCENARIO_FAILURE FAKE_SCENARIO_EXIT

# Complete scopes use the unfiltered declaration. Native preflight batches
# follow A,B,A grouping while actual invocations retain registration order.
"$runner" --list-declarations >"$tmpdir/registry"
for CI_SCOPE in default full; do
  for policy in fail-fast collect-all; do
    CI_RUN_DIR="$tmpdir/$CI_SCOPE-$policy"; mkdir -p "$CI_RUN_DIR"
    CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
    : >"$FAKE_SCENARIO_CALLS"; : >"$FAKE_SCENARIO_CALLS.checks"
    python3 - "$tmpdir/registry" "$CI_RUN_DIR/declarations.json" <<'SCOPE'
import json, sys
with open(sys.argv[2], 'w') as output:
    json.dump(dict(ok=True,system_scope=json.load(open(sys.argv[1]))['scenarios']), output)
SCOPE
    ci_select_system_scenarios "$runner" "$CI_RUN_DIR/selected"
    ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/artifacts" 3 30 "$CI_RUN_DIR/selected" "$policy"
    expected=$'alpha/one\nbeta/two'
    if [ "$CI_SCOPE" = full ]; then expected+=$'\ngamma/three'; fi
    [ "$(cat "$FAKE_SCENARIO_CALLS")" = "$expected" ]
    [ "$(cat "$FAKE_SCENARIO_CALLS.checks")" = "${expected//$'\n'/ }" ]
    python3 - "$CI_RUN_DIR" "$CI_SCOPE" <<'CHECK'
import json, sys
from pathlib import Path
root = Path(sys.argv[1])
plan = json.loads((root/'system/dispatch.json').read_text())
expected = ['system-scenario:alpha/one','system-scenario:beta/two']
if sys.argv[2] == 'full':
    expected.append('system-scenario:gamma/three')
assert plan['units'] == expected
assert [b['members'] for b in plan['batch_requirements']] == [expected[::2], expected[1::2]]
assert [c['units'] for c in plan['calls']] == [[unit] for unit in expected]
for call in plan['calls']:
    invocation = json.loads((root/'invocations'/(call['invocation_id']+'.json')).read_text())
    journal = json.loads(Path(invocation['materials']['system_invocation']).read_text())
    assert invocation['units'] == call['units']
    assert journal['verification_run'] == {k:invocation[k] for k in ('run_id','attempt_id','invocation_id')}
    assert journal['members'][0]['inputs']['name'] == invocation['name']
CHECK
  done
done

for mode in duplicate omitted reordered profile missing; do
  CI_RUN_DIR="$tmpdir/preflight-$mode"; mkdir -p "$CI_RUN_DIR"
  CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
  cp "$tmpdir/full-fail-fast/declarations.json" "$CI_RUN_DIR/declarations.json"
  ci_select_system_scenarios "$runner" "$CI_RUN_DIR/selected"
  : >"$FAKE_SCENARIO_CALLS"; : >"$FAKE_SCENARIO_CALLS.checks"
  case "$mode" in
    duplicate) echo 'alpha/one' >>"$CI_RUN_DIR/selected" ;;
    omitted) cp "$tmpdir/default" "$CI_RUN_DIR/selected" ;;
    reordered) printf 'alpha/one\ngamma/three\nbeta/two\n' >"$CI_RUN_DIR/selected" ;;
    profile) export FAKE_BAD_PROFILE=1 ;;
    missing) export FAKE_MISSING_INPUT=1 ;;
  esac
  code=0
  ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/artifacts" 3 30 "$CI_RUN_DIR/selected" collect-all || code=$?
  [ "$code" != 0 ] && [ "$CI_SYSTEM_COLLECTION_COMPLETE" = false ]
  [ ! -s "$FAKE_SCENARIO_CALLS" ]
  if [ "$mode" = missing ]; then
    grep -q 'system-scenario:gamma/three' "$CI_RUN_DIR/system/input-issues.json"
  else
    [ ! -s "$FAKE_SCENARIO_CALLS.checks" ]
  fi
  unset FAKE_BAD_PROFILE FAKE_MISSING_INPUT
done

CI_SCOPE=partial
export FAKE_SCENARIO_FAILURE=alpha/one FAKE_SCENARIO_EXIT=1 FAKE_SOURCES=assertion,service
CI_RUN_DIR="$tmpdir/mixed"; mkdir -p "$CI_RUN_DIR"
CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
: >"$FAKE_SCENARIO_CALLS"
code=0
ci_run_system_scenarios "$runner" "$binary" "$tmpdir/base" "$CI_RUN_DIR/artifacts" 3 30 "$tmpdir/default" collect-all || code=$?
[ "$code" = 1 ] && [ "$CI_SYSTEM_COLLECTION_COMPLETE" = false ]
[ "$(cat "$FAKE_SCENARIO_CALLS")" = alpha/one ]
grep -q 'System service failure' "$CI_RUN_DIR/collection/system/alpha-one.json"
unset FAKE_SCENARIO_FAILURE FAKE_SCENARIO_EXIT FAKE_SOURCES
echo 'system-scenarios-stage-test: PASS'
