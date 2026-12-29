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

set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
source "$REPO_ROOT/tools/ci/local-full-ci.sh" --source-only
if [ "${1:-}" = --candidate-system ]; then
  cd "$REPO_ROOT"
  export NOVA_CI_ARTIFACT_RECEIPT="$(cd "$2" && pwd -P)/artifacts.json"
  runner="$(ci_bound_binary novarocks-system-tests)"
  server="$(ci_bound_binary novarocks)"
  shift 2
  if [ "$#" = 0 ]; then
    exec python3 -B "$SCRIPT_DIR/tests/candidate-system.py" "$NOVA_CI_ARTIFACT_RECEIPT" "$runner"
  fi
  [ "$#" = 4 ] && [ "$1" = --live-member ] && [ "$3" = --output ] || exit 2
  CI_RUN_DIR="$(cd "$4" && pwd -P)"
  CI_SCOPE=partial
  CI_SUMMARY="$CI_RUN_DIR/summary.md"
  mkdir "$CI_RUN_DIR/system"
  export NOVA_VERIFY_RUN_ID="${CI_RUN_DIR##*/}" NOVA_VERIFY_ATTEMPT_ID="${CI_RUN_DIR##*/}"
  ci_init_summary_state
  ci_set_repo_context "$REPO_ROOT" "$(git branch --show-current)" "$(git rev-parse HEAD)"
  printf '%s\n' "$2" > "$CI_RUN_DIR/selected.txt"
  ci_run_system_scenarios "$runner" "$server" "$SYSTEM_SCENARIO_ROLE_TEMPLATE_DIR" \
    "$CI_RUN_DIR/system/artifacts" 3 900 "$CI_RUN_DIR/selected.txt" fail-fast || exit $?
  exit 0
fi
if [ "${1:-}" = --candidate-sql ]; then
  cd "$REPO_ROOT"
  export NOVA_CI_ARTIFACT_RECEIPT="$(cd "$2" && pwd -P)/artifacts.json"
  runner="$(ci_bound_binary novarocks-sql-test)"
  server="$(ci_bound_binary novarocks)"
  exec python3 -B "$SCRIPT_DIR/tests/candidate-sql.py" "$NOVA_CI_ARTIFACT_RECEIPT" "$runner" "$server"
fi
test_root="$(mktemp -d)"
test_root="$(cd "$test_root" && pwd -P)"
trap 'rm -rf "$test_root"' EXIT
# Keep parsing, initialization, finalization, coverage and status propagation.
# Expensive dispatchers below are controlled and cannot recursively invoke CI.
controlled_run() (
  destination="$1"; fault="$2"; inventory="$3"; shift 3
  source "$REPO_ROOT/tools/ci/local-full-ci.sh" --source-only
  mktemp() {
    case "${2:-}" in
      "$REPO_ROOT"/logs/ci-full/*) mkdir "$destination" && printf '%s\n' "$destination" ;;
      *) command mktemp "$@" ;;
    esac
  }
  prepare_runtime() { echo runtime >>"$CI_RUN_DIR/dispatch"; }
  run_cargo_gates() {
    echo rust >>"$CI_RUN_DIR/dispatch"
    if [ -n "$inventory" ]; then
      cp -R "$inventory/inventory" "$CI_RUN_DIR/" || return 92
      cp "$inventory/declarations.json" "$CI_RUN_DIR/" || return 93
    fi
    if [ "$fault" = detail ]; then mkdir "$CI_RUN_DIR/coverage.json"; fi
    if [ "$fault" = archive ]; then CI_REPORT_ISSUE=sql-archive; fi
    if [ "$fault" = summary ]; then
      # One failed mandatory write, with a writable retry in the exit trap.
      eval "$(declare -f ci_render_summary | sed '1s/ci_render_summary/original_summary/')"
      ci_render_summary() {
        if [ "$1" = PASS ]; then return 31; fi
        original_summary "$@"
      }
    fi
    if [ -z "$inventory" ]; then
      local code=0
      case "$fault" in native|native-detail) code=23 ;; esac
      if [ "$fault" = native-detail ]; then mkdir "$CI_RUN_DIR/coverage.json"; fi
      run_fail_fast_stage "controlled dispatch" "controlled.log" bash -c '
        echo "FAKE_SECRET_2389 --rerun SELECT private_row_18"
        echo "case timings (all):"
        echo "  [fixture] private_row_18 FAIL 1.0s"
        exit "$1"
      ' fixture "$code"
      cp "$CI_SUMMARY" "$CI_RUN_DIR/running.md"
    fi
  }
  python3() {
    if [ "${3:-}" = verification.models ]; then echo models >>"$CI_RUN_DIR/dispatch"; return 0; fi
    command python3 "$@"
  }
  mv() {
    if [ "$fault" = presentation ] && [ "$2" = "$CI_SUMMARY" ]; then return 29; fi
    command mv "$@"
  }
  run_system_scenario_selection_stage() { echo selection >>"$CI_RUN_DIR/dispatch"; }
  run_system_scenarios_stage() { echo system >>"$CI_RUN_DIR/dispatch"; }
  run_sql_suites() { echo sql >>"$CI_RUN_DIR/dispatch"; [ "$fault" != later-sql ]; }
  main "$@"
)

# Independent acceptance mode. Never run the real child inside the self-test
# used by regular verification or during generation of a coverage report.
if [ "${1:-}" = --candidate-inventory ]; then
  manual="$(cd "$2" && pwd -P)"
  attempt="$(cd "$3" && pwd -P)"
  for scope in default full; do
    code=0
    controlled_run "$attempt/controlled-$scope" none "$manual" --scope "$scope" || code=$?
    test "$code" = 0
  done
  python3 -B - "$SCRIPT_DIR" "$manual" "$attempt" <<'CANDIDATE'
import json
import os
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, sys.argv[1])
from verification.regression_report import local_file, sql_details

manual, attempt = map(Path, sys.argv[2:])
def read(path):
    return json.loads(path.read_text())

def sql(name):
    return {case['id'] for suite in read(attempt / name)['suites']
            for case in suite['cases'] if not case['disabled_reason']}

regular_sql, all_sql = sql('sql-default.json'), sql('sql-all.json')
regular_system = {'system-scenario:' + name for name in (attempt / 'system-default.txt').read_text().splitlines() if name}
all_system = {item['id'] for item in read(attempt / 'system-all.json')['scenarios'] if not item['paused']}
unfiltered = [case for suite in read(attempt / 'sql-unfiltered.json')['suites']
              for case in suite['cases'] if not case['disabled_reason']]
assert regular_sql == {case['id'] for case in unfiltered if not case['explicit_only']}
assert all_sql == {case['id'] for case in unfiltered}
declarations = read(manual / 'declarations.json')
embedded = {row['unit'] + '#loom' for row in declarations['coverage'] if row['mode'] == 'loom'}
dedicated = {'stage:' + stage['name'] + '#' + stage['mode'] for stage in declarations['stages']
             if stage.get('mode', 'default') != 'default'}
regular_rust = {'rust-test:' + binary + '::' + name
                for binary, suite in read(manual / 'rust/selected-tests.json')['rust-suites'].items()
                for name, test in suite['testcases'].items() if test['filter-match']['status'] == 'matches'}
assert regular_rust and embedded and dedicated
for scope in ('default', 'full'):
    root = attempt / ('controlled-' + scope)
    report = read(root / 'coverage.json')
    assert report['request']['scope'] == scope
    assert report['outcome']['status'] == 0
    for domain, regular, complete in [('sql', regular_sql, all_sql), ('system', regular_system, all_system),
                                      ('rust', regular_rust, regular_rust | embedded)]:
        selected = {unit for unit, item in report['members'].items()
                    if item['domain'] == domain and item['required']}
        expected = regular if scope == 'default' else complete
        assert selected == expected, (scope, domain, sorted(selected ^ expected)[:10])
        assert report['domains'][domain]['counts']['increment'] == len(complete - regular)
        print('controlled', scope, domain, 'required', len(selected), 'increment', len(complete - regular))
    assert report['members']['rust-doctest:workspace']['required']
    assert all(report['members'][unit]['required'] == (scope == 'full') for unit in dedicated)
    assert (root / 'dispatch').read_text().splitlines() == (
        ['runtime', 'rust'] + (['models'] if scope == 'full' else []) + ['selection', 'system', 'sql'])

# The test child calls the real CLI twice (pass, mismatch). It is an independent
# writer observation, with no enclosing manual verification invocation.
binding = read(manual / 'rust/inputs/test-artifacts.json')['binaries']['novarocks-sql-test-library']
assert binding['kind'] == 'lib'
binary = binding['binary-path']
test = 'results_record::tests::lifecycle::cli_float_epsilon_records_effective_policy_and_still_compares'
for index in (1, 2):
    root = attempt / ('sql-writer-' + str(index))
    root.mkdir()
    env = dict(os.environ, NOVAROCKS_RESULTS_RECORD_TEST_CHILD=test,
               NOVAROCKS_RESULTS_RECORD_TEST_ROOT=str(root), NOVAROCKS_BIN=binary)
    for field in ('RUN_ID', 'ATTEMPT_ID', 'INVOCATION_ID'):
        env.pop('NOVA_VERIFY_' + field, None)
    command = [binary, '--exact', test, '--nocapture']
    with (root / 'stdout').open('xb') as out, (root / 'stderr').open('xb') as err:
        code = subprocess.run(command, env=env, stdout=out, stderr=err).returncode
    (root / 'child.json').write_text(json.dumps(dict(argv=command, exit=code)) + '\n')
    assert code == 0 and (root / 'child-completed').read_text() == test
    observations, batches, terminal, errors = sql_details(root, root / 'outside.jsonl')
    assert terminal and len(observations) == 1, errors
    obs = observations[0]
    assert obs.result == 'fail' and obs.failure['statement_index'] == 1
    assert json.loads((root / 'outside.jsonl').read_text().splitlines()[-1])['exit_code'] == 1
    assert json.loads((root / 'within.jsonl').read_text().splitlines()[-1])['exit_code'] == 0
    difference, = (a for a in obs.detail['attachments'] if a['status'] == 'difference')
    (root / 'reference.json').write_text(json.dumps(difference) + '\n')
    moved = root.rename(attempt / ('moved-writer-' + str(index)))
    assert not root.exists()
    ref = read(moved / 'reference.json')['path']
    for name, value in [('actual.result', '1.05'), ('expected.result', '1.0'), ('diff.txt', None)]:
        text = local_file(moved, Path(ref) / name).read_text()
        assert text.strip() and (not value or value in text.splitlines())
    print('independent writer', index, 'child exit', code, 'SQL mismatch exit 1', ref)
CANDIDATE
  exit 0
fi

# A raw command carries fake credentials, output rows and a rerun line. All
# mandatory writes and report-only failures must preserve the original status.
for variant in default default-collect full full-collect shorthand cargo later-sql native native-detail detail presentation summary archive; do
  destination="$test_root/controlled-$variant"
  expected=0
  args=()
  case "$variant" in
    default) args=(--scope default) ;;
    default-collect) args=(--scope default --collect-all) ;;
    full) args=(--scope full) ;;
    full-collect) args=(--scope full --collect-all) ;;
    cargo) args=(--cargo-only) ;;
    later-sql) args=(--scope full --collect-all); expected=1 ;;
    summary) args=(--collect-all); expected=1 ;;
    native|native-detail) expected=23 ;;
  esac
  code=0
  controlled_run "$destination" "$variant" "" ${args[@]+"${args[@]}"} >"$destination.stdout" 2>"$destination.stderr" || code=$?
  test "$code" = "$expected"
  grep -q FAKE_SECRET_2389 "$destination/controlled.log"
  grep -q 'controlled.log' "$destination/summary.md"
  case "$variant" in
    detail|native-detail|presentation)
      grep -q 'coverage report unavailable' "$destination.stderr"
      grep -q 'Coverage report unavailable' "$destination/summary.md"
      if [ "$variant" = presentation ]; then test -s "$destination/coverage.json"; fi ;;
    archive)
      grep -q sql-archive "$destination.stderr"
      grep -q sql-archive "$destination/summary.md" ;;
    *) grep -q 'coverage.json' "$destination/summary.md" ;;
  esac
  python3 -B - "$destination" "$variant" "$code" <<'CONTROL'
import json, sys
from pathlib import Path

root, variant, code = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
for name in ('summary.md', 'running.md', 'coverage.json'):
    path = root / name
    if path.is_file():
        text = path.read_text()
        assert all(token not in text for token in ('FAKE_SECRET_2389', '--rerun', 'private_row_18'))
request = json.loads((root / 'request.json').read_text())
outcome = json.loads((root / 'outcome.json').read_text())
assert outcome['status'] == code
assert request['collect_all'] == (variant.endswith('-collect') or variant in ('summary', 'later-sql'))
assert request['scope'] == ('full' if (variant.startswith('full') or variant == 'later-sql') else 'partial' if variant == 'cargo' else 'default')
steps = ['runtime', 'rust', 'selection', 'system', 'sql']
if variant == 'cargo':
    steps = ['rust']
if variant.startswith('native'):
    steps = steps[:2]
    assert outcome['first_error'] == 'engineering-stage'
if variant == 'later-sql':
    steps.insert(2, 'models')
    assert not outcome['run_reached_end'] and outcome['last_step'] == 'sql-selection'
if variant.startswith('full'):
    steps.insert(2, 'models')
    assert request['connected']['system']
    assert outcome['stop'] == ('collection-finished' if variant.endswith('collect') else 'finished')
if variant == 'summary':
    assert json.loads((root / 'collection.json').read_text())['summary_write_exit'] == 31
    assert outcome['stop'] == 'persistence'
assert (root / 'dispatch').read_text().splitlines() == steps
if (root / 'coverage.json').is_file():
    report = json.loads((root / 'coverage.json').read_text())
    assert report['outcome'] == outcome
    assert report['domains']['sql']['counts']['required'] is None
    assert report['calls']['0001-controlled-dispatch']['exit'] == (23 if variant.startswith('native') else 0)
CONTROL
done

# Verify field names, exact child identity and the advertised Control endpoint.
coordinator_ready='NOVAROCKS_READY process_id=019b0000-0000-7000-8000-000000000001 environment=fixture role=coordinator pid=421 node_id=coordinator-main http_port=8300'
worker_ready='NOVAROCKS_READY role=worker node_id=worker-1 http_port=8400 control_endpoint=[2001:db8::1]:19081 environment=fixture grpc_port=9080 pid=421 control_grpc_port=9081 advertise_host=2001:db8::1 process_id=019b0000-0000-7000-8000-000000000002'
ready_log="$test_root/launcher-ready.log"
printf '%s\n' "$coordinator_ready" "$worker_ready" > "$ready_log"
[[ "$(ci_read_all_in_one_ready "$ready_log" 421)" == '8300 8300 coordinator-main 019b0000-0000-7000-8000-000000000001' ]]
if ci_read_all_in_one_ready "$ready_log" 422; then
  echo "Accepted READY from another process" >&2
  exit 1
fi
printf '%s\n' "$coordinator_ready trino_port=8600" "$worker_ready" > "$ready_log"
if ci_read_all_in_one_ready "$ready_log" 421; then
  echo "Accepted a retired SQL listener in READY" >&2
  exit 1
fi
for malformed in \
  "${worker_ready% process_id=*}" \
  "${worker_ready/7000-8000/4000-8000}" \
  "${worker_ready/000000000002/000000000001}" \
  "${worker_ready/19081/65536}" \
  "${worker_ready/grpc_port=9080/grpc_port=0}" \
  "$worker_ready node_id=duplicate"
do
  printf '%s\n' "$coordinator_ready" "$malformed" > "$ready_log"
  if ci_read_all_in_one_ready "$ready_log" 421; then
    echo "Accepted an invalid worker READY marker" >&2
    exit 1
  fi
done

python3 - "$test_root" <<'FIXTURES'
import copy,json,sys
from pathlib import Path
root=Path(sys.argv[1])
def records(status='pass',code=0):
    return [
      {'kind':'run','schema':2,'sql_evidence_version':2,'attempt_id':'sql-native-fixture','verification_run':None,'mode':'verify','engines':['novarocks'],'verify_profile':None,'ad_hoc':False,'verification':{'verify_enabled':True,'record_from':'reference'},'platform':{'system':'fixture','machine':'fixture','release':'fixture'}},
      {'kind':'selection','suites':[{'suite':'s','inputs_sha256':'inputs','verify_enabled':True,'query_timeout_secs':60,'declaration':{'scope':'suite','initial_state':'isolated','env_inputs':[]},'cases':[{'case':'a'}]}]},
      {'kind':'case','suite':'s','case':'a','lifecycle_id':'L','status':status,'oracle':{'required':[{'step':1,'kind':'result_set'}],'executed':[]} if status=='fail' else {'required':[{'step':1,'kind':'expected_error'}],'executed':[{'step':1,'kind':'expected_error','outcome':'pass','policy':{}}]},'failure':{'class':'error_code','source':'assertion','error_code':'NR-FAIL','statement_index':1,'actual_digest':None} if status=='fail' else None},
      {'kind':'suite','suite':'s','lifecycle_id':'L','inputs_end_sha256':'inputs','inputs_stable':True,'executed_cases':['a'],'cleanup':{'status':'ok'}},
      {'kind':'server','cleanup':{'status':'ok'}},{'kind':'fixture','shutdown':{'status':'ok'},'resources':[]},
      {'kind':'end','completed':True,'exit_code':code}]
def put(name,rows):
    (root/(name+'.results.jsonl')).write_text(''.join(json.dumps(row)+'\n' for row in rows))
put('pass',records());put('fail',records('fail',1));put('truncated',records()[:-1])
violation=records();violation[4]['cleanup']['status']='failed';put('cleanup',violation)
# Port upstream strict-refusal cases as independent native records. Code text
# in a diagnostic or expected PASS never supplies a failure feature.
negative=records('fail',1);negative[2]['oracle']={'required':[{'step':1,'kind':'expected_error'}],'executed':[{'step':1,'kind':'expected_error','outcome':'fail'}]};put('negative',negative)
verify=records('fail',1);verify[2]['failure'].update({'class':'mismatch','actual_digest':'actual'});put('verify',verify)
diagnostic=records('fail',1);diagnostic[2]['failure']['class']='error';diagnostic[2]['reason']='VERIFY FAILED: expected PASS NR-FAIL';put('diagnostic',diagnostic)
for name,additional in [('case-cleanup',[{'class':'error','source':'cleanup','cleanup':True,'error':'database busy'}]), ('multiple-refusals',[{'class':'error_code','source':'assertion','error_code':'NR-OTHER','statement_index':2}])]:
    aggregate=records('fail',1)
    primary=copy.deepcopy(aggregate[2]['failure'])
    aggregate[2]['failure']={'class':'error','primary_failure':primary,'additional_failures':additional}
    put(name,aggregate)
for code in ('NR-FAIL.extra','UnknownEngineCode'):
    unknown=records('fail',1);unknown[2]['failure']['error_code']=code;put(code,unknown)
expected=records();expected[2]['reason']='expected error matched: UnknownEngineCode NR-FAIL';put('expected',expected)
direct=records('fail',1);direct[2]['reason']='target execute failed; diagnostic quotes PASS and UnknownEngineCode';put('direct',direct)
secondary=records('fail',1)
secondary[2]['oracle']={'required':[{'step':1,'kind':'result_set'},{'step':2,'kind':'expected_error'}], 'executed':[{'step':2,'kind':'expected_error','outcome':'fail'}]}
put('secondary',secondary)
for phase in ('init','cleanup'):
    hook=records('fail',1);hook[3][phase]={'status':'failed','errors':['suite hook failed']};put('suite-'+phase,hook)
empty={'schema':1,'known_failures':[],'quarantine':[]}
(root/'empty.json').write_text(json.dumps(empty))
known=copy.deepcopy(empty);known['known_failures']=[{'unit':'sql-case:s/a','failure':{'class':'error_code','code':'NR-FAIL'},'reason':'independent failing fixture','owner':'test owner','expires':'9999-12-31'}]
(root/'known.json').write_text(json.dumps(known));known['known_failures'][0]['expires']='2000-01-01';(root/'expired.json').write_text(json.dumps(known))
FIXTURES
# A duplicate explicit suite uses the same exclusive result path. The second
# process exits before writing, while both declarations and logs are retained.
cat >"$test_root/repeat-sql" <<'REPEAT'
#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
def arg(name):
    return args[args.index(name) + 1]

assert arg('--suite') == 'analytic' and '--include-explicit' in args
result = Path(arg('--results-file'))
assert Path(arg('--failure-artifact-dir')) == result.parent / 'failures'
plan = dict(index=1, profile='fault-scenario', fixture='private-rest', storage='minio',
            members=['sql-case:analytic/a'])
if '--list-declarations' in args:
    print(json.dumps(dict(
        suites=[dict(cases=[dict(id='sql-case:analytic/a', disabled_reason=None,
                                conditions=dict(env_inputs=[]))])],
        batch_requirements=[dict(suite='analytic', cases=['a'], profile='fault-scenario', fixture='private-rest')])))
    sys.exit(0)
owner = {key: os.environ['NOVA_VERIFY_' + key.upper()] for key in ('run_id', 'attempt_id', 'invocation_id')}
print('native call', owner['invocation_id'])
try:
    output = result.open('x')
except FileExistsError:
    sys.exit(19)
with output:
    template = Path(__file__).with_name('pass.results.jsonl')
    rows = [json.loads(line) for line in template.read_text().splitlines()]
    rows[0].update(schema=3, verification_run=owner, selection=dict(batches=[plan]))
    rows[1]['suites'][0]['suite'] = rows[2]['suite'] = rows[3]['suite'] = 'analytic'
    for row in rows[1:-1]:
        row['batch'] = 1
    rows.insert(1, dict(kind='batch_start', batch=1, planned=plan))
    rows.insert(-1, dict(kind='batch_end', batch=1, index=1, exit_code=0))
    output.writelines(json.dumps(row) + '\n' for row in rows)
REPEAT
chmod +x "$test_root/repeat-sql"
code=0
(
  unset NOVAROCKS_SQL_TEST_FAILURE_ARTIFACT_DIR
  DISPOSITIONS_FILE="$test_root/empty.json"
  mktemp() {
    case "${2:-}" in
      "$REPO_ROOT"/logs/ci-full/*) mkdir "$test_root/repeat" && printf '%s\n' "$test_root/repeat" ;;
      *) command mktemp "$@" ;;
    esac
  }
  prepare_runtime() { NOVAROCKS_SQL_TEST_CONFIG=fixture; NOVA_ENV_REST_ENV_FILE=fixture; }
  run_cargo_gates() { :; }
  run_system_scenario_selection_stage() { :; }
  run_system_scenarios_stage() { :; }
  ci_bound_binary() { printf '%s\n' "$test_root/repeat-sql"; }
  ci_novarocks_binary_path() { printf '%s\n' "$test_root/repeat-sql"; }
  main --suite analytic --suite analytic
) || code=$?
test "$code" = 1
python3 -B - "$test_root/repeat" <<'ASSERT_REPEAT'
import json, sys
from pathlib import Path
root = Path(sys.argv[1])
report = json.loads((root / 'coverage.json').read_text())
assert report['request']['suites'] == ['analytic', 'analytic']
first, second = (report['calls'][f'{number:04}-analytic'] for number in (1, 2))
assert (first['exit'], second['exit']) == (0, 19), report['calls']
assert first['classification'] == 'PASS'
assert 'ownership conflict' in second['issues']
assert len(report['members']['sql-case:analytic/a']['observations']) == 1
for call in (first, second):
    assert ('native call ' + call['invocation_id']) in (root / call['refs']['log']).read_text()
ASSERT_REPEAT
before="$(shasum -a 256 "$test_root/repeat/coverage.json")"
(
  DISPOSITIONS_FILE="$test_root/empty.json"
  main --from "$test_root/repeat"
  test ! -e "$CI_RUN_DIR/coverage.json"
)
test "$before" = "$(shasum -a 256 "$test_root/repeat/coverage.json")"

ci_init_summary_state
check() {
  local file="$1" dispositions="$2" expected="$3" expected_code="$4" code=0
  CI_KNOWN_FAILURE_ROWS=""
  DISPOSITIONS_FILE="$test_root/$dispositions.json"
  ci_classify_sql_results s "$test_root/$file.results.jsonl" || code=$?
  test "$CI_SQL_RESULT_STATUS" = "$expected"
  test "$code" -eq "$expected_code"
}
check pass empty PASS 0
ci_sql_native_exit_acceptable 0
if ci_sql_native_exit_acceptable 1; then echo 'unexplained invocation exit accepted' >&2; exit 1; fi
check fail known KNOWN_FAIL 0
ci_sql_native_exit_acceptable 1
if ci_sql_native_exit_acceptable 0; then echo 'contradictory invocation exit accepted' >&2; exit 1; fi
if ci_sql_native_exit_acceptable 143; then echo 'cancelled invocation accepted' >&2; exit 1; fi
check fail expired FAIL 1
[[ "$CI_KNOWN_FAILURE_ROWS" == *EXPIRED_KNOWN_FAILURE* ]]
check fail empty FAIL 1
[[ "$CI_KNOWN_FAILURE_ROWS" == *NEW_FAILURE* ]]
check pass known UNEXPECTED_PASS 1
[[ "$CI_KNOWN_FAILURE_ROWS" == *STALE_KNOWN_FAILURE* ]]
check cleanup empty FAIL 1
check truncated empty FAIL 1
check expected empty PASS 0
check direct known KNOWN_FAIL 0
test "$(printf '%s\n' "$CI_KNOWN_FAILURE_ROWS" | rg -c KNOWN_FAIL)" = 1
for fixture in negative verify diagnostic NR-FAIL.extra UnknownEngineCode case-cleanup multiple-refusals; do
  check "$fixture" known FAIL 1
  [[ "$CI_KNOWN_FAILURE_ROWS" != *KNOWN_FAIL* ]]
done
check secondary known FAIL 1
[[ "$CI_KNOWN_FAILURE_ROWS" == *NEW_FAILURE* ]]
check suite-init known FAIL 1
[[ "$CI_KNOWN_FAILURE_ROWS" == *KNOWN_FAIL* ]]
# No disposition covers a failure whose cleanup is not proven.
check suite-cleanup known FAIL 1
[[ "$CI_KNOWN_FAILURE_ROWS" == *NEW_FAILURE* ]]

# Terminal text is deliberately false. Reclassification must use native records.
mkdir -p "$test_root/reclassify/sql"
cp "$test_root/pass.results.jsonl" "$test_root/reclassify/sql/s.results.jsonl"
printf 'fail=99\n    [s] a FAIL 1s\n' >"$test_root/reclassify/sql/s.log"
DISPOSITIONS_FILE="$test_root/empty.json"
CI_FROM_RUN_DIR="$test_root/reclassify"
raw_before="$(shasum -a 256 "$test_root/reclassify/sql/s.results.jsonl")"
printf 'Rust failed; cleanup unresolved\n' > "$CI_FROM_RUN_DIR/summary.md"
for n in 1 2; do
  reclassify_existing_run >"$test_root/reclassify-$n.log"
  grep -F '| s | PASS |' "$CI_SUMMARY" >/dev/null
  grep -F 'Original commit: unknown' "$CI_SUMMARY" >/dev/null
  grep -Fx 'Rust failed; cleanup unresolved' "$CI_FROM_RUN_DIR/summary.md" >/dev/null
  test "$raw_before" = "$(shasum -a 256 "$test_root/reclassify/sql/s.results.jsonl")"
done
! cmp -s "$test_root/reclassify-1.log" "$test_root/reclassify-2.log"
CI_FROM_RUN_DIR=""
CI_RUN_DIR="$test_root"

(
  mkdir -p "$test_root/no-results/sql"
  CI_FROM_RUN_DIR="$test_root/no-results"
  if (reclassify_existing_run) >"$test_root/empty-report"; then exit 1; fi
  cp "$test_root/fail.results.jsonl" "$CI_FROM_RUN_DIR/sql/s.results.jsonl"
  if (reclassify_existing_run) >"$test_root/failed-report"; then exit 1; fi
  cp "$test_root/pass.results.jsonl" "$CI_FROM_RUN_DIR/sql/s.results.jsonl"
  ci_render_summary() { return 17; }
  if (reclassify_existing_run) >"$test_root/broken-report"; then exit 1; fi
  true
)

# Native discovery distinguishes the requested group from full-suite eligibility.
cat >"$test_root/sql-runner" <<'RUNNER'
#!/usr/bin/env bash
set -e
if [[ " $* " = *" --list-declarations "* ]]; then
  printf '%s\n' "$@" >"$DECLARATION_ARGV"
  printf '%s\n' "$MOCK_SQL_DECLARATIONS"
  exit
fi
if [ -n "${DISCOVERY_ARGV:-}" ]; then
  printf '%s\n' "$@" >"$DISCOVERY_ARGV"
fi
[ "$1" = --list-suites ] && [ "$2" = --suite ] && [ "$3" = all ] || exit 2
shift 3
case "$*" in
  '') printf '%s\n' analytic decimal materialized-view mv-rewrite runtime-filter sql-reject subquery ;;
  --include-explicit) printf '%s\n' filter ssb ;;
  '--selection-group smoke') printf '%s\n' sort ;;
  '--selection-group targeted') printf '%s\n' optimizer ;;
  '--selection-group cross-process-core') printf '%s\n' runtime-filter ;;
  *) exit 2 ;;
esac
RUNNER
chmod +x "$test_root/sql-runner"
ci_bound_binary() { printf '%s\n' "$test_root/sql-runner"; }
defaults="$(ci_discover_sql_suites "$REPO_ROOT" default)"
for name in decimal materialized-view mv-rewrite runtime-filter sql-reject subquery; do
  grep -Fx "$name" <<<"$defaults" >/dev/null
done

python3 - "$test_root" <<'QUARANTINE'
import json,sys
from pathlib import Path
root=Path(sys.argv[1]); value=json.loads((root/'empty.json').read_text())
value['quarantine']=[{'unit':'sql-case:s/a','reason':'fixture capability','owner':'fixture owner','exit_condition':'restore capability','review_by':'9999-12-31'}]
(root/'quarantine.json').write_text(json.dumps(value))
QUARANTINE
for CI_COLLECT_ALL in true false; do
  CI_SCOPE=full
  check fail quarantine FAIL 1
  check fail known FAIL 1
  CI_SCOPE=default
  check fail quarantine PASS 0
  check fail known KNOWN_FAIL 0
  check fail expired FAIL 1
  check secondary known FAIL 1
  check secondary quarantine FAIL 1
  check cleanup empty FAIL 1
done

# Native batch fixtures exercise the shell continuation decision without Cargo.
python3 - "$SCRIPT_DIR" "$test_root/batch" <<'RUST_FIXTURE'
import importlib.util,shutil,sys
from pathlib import Path
spec=importlib.util.spec_from_file_location('collection_fixture',Path(sys.argv[1])/'tests/verification-collection-test.py')
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
case=module.Collection();fixture=case.rust(True)
import json
index = json.loads((fixture.root/'execution-index.json').read_text())
index.update(batch_id='rust', run_id='batch', attempt_id='batch')
fixture.put('execution-index.json', index)
shutil.copytree(fixture.root,Path(sys.argv[2])/'rust')
case.doCleanups()
RUST_FIXTURE
CI_RUN_DIR="$test_root/batch"; CI_SUMMARY="$CI_RUN_DIR/summary.md"
ci_init_summary_state
ci_invocation_start() { printf '%s\n' "$CI_RUN_DIR/raw.started.json"; }
ci_invocation_finish() { return 0; }
ci_check_declarations() { [ "$1" = "$CI_RUN_DIR/rust/inputs" ]; }
python3() {
  if [ "${1:-}" = tools/ci/test-run.py ] && [ "${2:-}" = batch ]; then return 1; fi
  command python3 "$@"
}
code=0; run_rust_batch_stage >/dev/null || code=$?
[ "$code" = 1 ]
CI_COLLECT_ALL=true; CI_COLLECTION_RESULT=0
code=0; run_rust_batch_stage >/dev/null || code=$?
[ "$code" = 0 ] && [ "$CI_COLLECTION_RESULT" = 1 ]
grep -q '^wrapper_exit=1$' "$CI_RUN_DIR/rust-batch.log"
[[ "$CI_STAGE_ROWS" == *'| workspace nextest and doctests | FAIL |'* ]]
[[ "$CI_STAGE_ROWS" != *'| workspace nextest and doctests | PASS |'* ]]
# An all-failure batch is still unsafe if its cleanup record is missing.
rm "$CI_RUN_DIR/rust/doctest-run/cleanup-summary.json"
code=0; run_rust_batch_stage >/dev/null || code=$?
[ "$code" = 1 ]
unset -f python3 ci_check_declarations

# Collection refuses partial-membership and skip modes before execution.
for option in '--skip-cargo-test' '--skip-system-scenarios' '--suite s' '--tier smoke' '--cargo-only'; do
  code=0
  (parse_args --collect-all $option) >/dev/null 2>&1 || code=$?
  [ "$code" = 2 ]
done
# Exercise each whole-run spelling with harmless dispatchers. Keep the
# real argument parser and final scope decision.
for selection in '' '--scope default' '--scope full'; do
  for policy in '' '--collect-all'; do
    code=0
    (
      CI_SCOPE=default; CI_SCOPE_EXPLICIT=false; CI_COLLECT_ALL=false; CI_COLLECTION_RESULT=0
      CI_FROM_RUN_DIR=""; CI_FIRST_ERROR=""; CI_RUN_DIR="$test_root/whole"
      CARGO_ONLY=false; CI_TIER=full; SQL_CLUSTER_MODE=cross-process; SQL_CLUSTER_SIZE=3; SYSTEM_SCENARIO_CLUSTER_SIZE=3
      mkdir -p "$CI_RUN_DIR"
      init_run_dir() { ci_init_summary_state; CI_SUMMARY="$CI_RUN_DIR/summary.md"; }
      cleanup() { :; }
      prepare_runtime() { echo runtime; }
      validate_explicit_suites_early() { :; }
      run_cargo_gates() { echo rust; }
      python3() {
        if [ "${3:-}" = verification.models ]; then echo models; return 0; fi
        command python3 "$@"
      }
      run_system_scenario_selection_stage() { :; }
      run_system_scenarios_stage() { echo system; }
      run_sql_suites() { echo sql; }
      ci_render_summary() { :; }
      main $selection $policy
    ) >"$test_root/dispatch" || code=$?
    if [ "$selection" = '--scope full' ]; then
      test "$code" = 0
      test "$(grep -cx models "$test_root/whole/models.log")" = 1
    else
      test "$code" = 0
      test ! -f "$test_root/whole/models.log"
    fi
    test "$(grep -Ex 'runtime|rust|system|sql' "$test_root/dispatch")" = "$(printf 'runtime\nrust\nsystem\nsql\n')"
  done
done
for option in '--scope' '--scope other' '--scope default --scope full' '--scope full --cargo-only' \
  '--scope full --tier smoke' '--scope default --suite s' '--scope full --skip-cargo-test' \
  '--scope full --from x' '--scope default --cluster-size 2' '--scope full --cluster-mode all-in-one' \
  '--scope full --cluster-launch-profile performance' '--collect-all --cluster-size 2'; do
  code=0
  (CI_COLLECT_ALL=false; parse_args $option) >/dev/null 2>&1 || code=$?
  test "$code" = 2
done
for assignment in SQL_CLUSTER_MODE=all-in-one SQL_CLUSTER_SIZE=2 NOVA_CI_SYSTEM_CLUSTER_SIZE=4; do
  code=0
  env "$assignment" bash -c 'source "$1" --source-only; parse_args --scope default' test "$SCRIPT_DIR/local-full-ci.sh"  >/dev/null 2>&1 || code=$?
  test "$code" = 2
done
(
  CI_COLLECT_ALL=false; SQL_CLUSTER_SIZE=4
  parse_args --scope default --cluster-mode cross-process --cluster-size 3
  test "$CI_SCOPE" = default
)
# All original stages pass, but only actual EXIT finalization may publish PASS.
# Each failure uses the real cleanup function with bounded local owner fakes.
cleanup_root="$test_root/cleanup-runtime"
mkdir -p "$cleanup_root/docker/iceberg-rest"
cat >"$cleanup_root/docker/iceberg-rest/down.sh" <<'RUNTIME'
#!/usr/bin/env bash
exit 91
RUNTIME
chmod +x "$cleanup_root/docker/iceberg-rest/down.sh"
ci_stop_all_in_one_server() { return "${FAKE_STOP_EXIT:-0}"; }
python3() {
  if [[ "${1:-}" == */identity_snapshot.py ]] && [ "${2:-}" = source ]; then
    [ "${FAKE_SOURCE_EXIT:-0}" -eq 0 ] || return "$FAKE_SOURCE_EXIT"
    cp "${6%/*}/source-start.json" "$6"
    return $?
  fi
  if [ "${FAKE_COLLECTION_WRITE_FAILURE:-false}" = true ] && [ "${1:-}" = - ] &&
     [[ "${2:-}" == */collection.json ]]; then return 13; fi
  command python3 "$@"
}
for mode in default collect-all; do
  for failure in success stop external-stop source incomplete early-failure; do
    CI_RUN_DIR="$test_root/cleanup-$mode-$failure"; mkdir -p "$CI_RUN_DIR"
    CI_SUMMARY="$CI_RUN_DIR/summary.md"
    printf '%s\n' '{"schema":2,"source":{"commit":"fixture","dirty":false,"porcelain":""}}' >"$CI_RUN_DIR/source-start.json"
    ci_init_summary_state
    CI_COLLECT_ALL=false; [ "$mode" != collect-all ] || CI_COLLECT_ALL=true
    CI_COLLECTION_REACHED_END=true; CI_RUN_REACHED_END=true; CI_COLLECTION_RESULT=0
    ci_record_request
    ci_record_stage "all original stages" "PASS" "0" ""
    ci_render_summary "PASS"
    export FAKE_STOP_EXIT=0 FAKE_RUNTIME_EXIT=0 FAKE_SOURCE_EXIT=0 FAKE_COLLECTION_WRITE_FAILURE=false
    expected=0; entry=0
    CI_EXTERNAL_PREPARED=""
    case "$failure" in
      stop) FAKE_STOP_EXIT=7; expected=1 ;;
      external-stop)
        FAKE_STOP_EXIT=7; expected=1
        CI_EXTERNAL_PREPARED="$CI_RUN_DIR/external/prepared.json"
        mkdir -p "${CI_EXTERNAL_PREPARED%/*}"
        ;;
      source) FAKE_SOURCE_EXIT=11; expected=1 ;;
      incomplete) CI_RUN_REACHED_END=false; expected=1 ;;
      early-failure) CI_RUN_REACHED_END=false; entry=23; expected=23 ;;
    esac
    ci_fake_entry_status() { return "$entry"; }
    code=0
    (cd "$cleanup_root" && ci_fake_entry_status; cleanup) >"$CI_RUN_DIR/finalization.log" 2>&1 || code=$?
    [ "$code" = "$expected" ]
    status=PASS; [ "$expected" = 0 ] || status=FAIL
    grep -Fx -- "- Status: $status" "$CI_SUMMARY" >/dev/null
    grep -Fx "$status: $CI_SUMMARY" "$CI_RUN_DIR/finalization.log" >/dev/null
    if [ "$status" = FAIL ]; then ! grep -Fx "PASS: $CI_SUMMARY" "$CI_RUN_DIR/finalization.log" >/dev/null; fi
    if [ "$mode" = default ]; then
      [ ! -f "$CI_RUN_DIR/collection.json" ]
    else
      command python3 - "$CI_RUN_DIR/collection.json" "$failure" "$expected" <<'CLEANUP'
import json,sys
value=json.load(open(sys.argv[1]));failure=sys.argv[2];code=int(sys.argv[3])
assert value['collection_complete']==(code==0)
assert value['exit_handler_status']==code
assert value['run_reached_end']==(failure not in ('incomplete','early-failure'))
assert value['cleanup']['server_stop_exit']==(7 if failure in ('stop','external-stop') else 0)
assert value['cleanup']['runtime_cleanup_exit'] is None
assert value['cleanup']['source_end_exit']==(11 if failure=='source' else 0)
assert value['cleanup']['runtime_cleanup_attempted'] is False
assert value['summary_write_exit']==0
assert value['invocation_exit']=='caller-must-observe'
CLEANUP
    fi
    grep -F "| run terminal and cleanup facts (source=$FAKE_SOURCE_EXIT stop=$FAKE_STOP_EXIT runtime=$FAKE_RUNTIME_EXIT) | $status |" "$CI_SUMMARY" >/dev/null
  done
done
# The external owner must settle before finalizing the runner's invocation.
for exits in "0 0 0" "0 7 7" "3 7 3"; do
  IFS=" " read -r runner_exit stop_exit expected <<<"$exits"
  logs="$test_root/recorded-external-$runner_exit-$stop_exit"
  mkdir "$logs"
  code=0
  (
    ci_invocation_start() { printf '%s\n' "$logs/case.started.json"; }
    ci_run_logged() { printf 'raw runner output\n' >"$1"; return "$runner_exit"; }
    ci_stop_external_sql_fixture() {
      printf '%s\n' "$stop_exit" >"$logs/stop"
      return "$stop_exit"
    }
    ci_invocation_finish() {
      [ -f "$logs/stop" ] && [ "$2" -eq "$runner_exit" ] || return 99
      printf '%s\n' "$2" >"$logs/final"
    }
    ci_run_recorded_external_sql "$logs/payload.log" sample '{}' true
  ) || code=$?
  [ "$code" -eq "$expected" ]
  [ "$(cat "$logs/final")" -eq "$runner_exit" ]
  if [ "$stop_exit" -ne 0 ]; then
    grep -F "cleanup failed with status $stop_exit (runner exit $runner_exit)" "$logs/payload.log"
  fi
done
# Failing the extra collector record is not a successful invocation either.
CI_RUN_DIR="$test_root/cleanup-record-failure"; mkdir -p "$CI_RUN_DIR"
printf '%s\n' '{"schema":2,"source":{"commit":"fixture","dirty":false,"porcelain":""}}' >"$CI_RUN_DIR/source-start.json"
CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
CI_COLLECT_ALL=true; CI_COLLECTION_REACHED_END=true; CI_RUN_REACHED_END=true
export FAKE_SOURCE_EXIT=0 FAKE_STOP_EXIT=0 FAKE_RUNTIME_EXIT=0 FAKE_COLLECTION_WRITE_FAILURE=true
ci_record_request
code=0; (cd "$cleanup_root" && cleanup) >"$CI_RUN_DIR/finalization.log" 2>&1 || code=$?
[ "$code" = 1 ] && [ ! -f "$CI_RUN_DIR/collection.json" ]
grep -Fx -- '- Status: FAIL' "$CI_SUMMARY" >/dev/null
grep -F '| collection record persistence | FAIL |' "$CI_SUMMARY" >/dev/null
# A failed source-start/init returns its original code before any fixture or
# Cargo stage. The installed EXIT trap can render the initialized state as FAIL.
init_failure_marker="$test_root/unexpected-init-fixture"
code=0
(
  CI_COLLECT_ALL=false; CI_FROM_RUN_DIR=""; CARGO_ONLY=false
  CI_RUN_REACHED_END=false; CI_RUNTIME_PREPARED=false
  export FAKE_SOURCE_EXIT=0 FAKE_STOP_EXIT=0 FAKE_RUNTIME_EXIT=0 FAKE_COLLECTION_WRITE_FAILURE=false
  init_run_dir() {
    CI_RUN_DIR="$test_root/init-failure"; mkdir -p "$CI_RUN_DIR"
    CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
    ci_render_summary "RUNNING"
    return 17
  }
  prepare_runtime() { printf 'unexpected fixture\n' >"$init_failure_marker"; exit 72; }
  main
) >"$test_root/init-failure.log" 2>&1 || code=$?
[ "$code" = 17 ] && [ ! -f "$init_failure_marker" ]
grep -Fx -- '- Status: FAIL' "$test_root/init-failure/summary.md" >/dev/null
! grep -Fx "PASS: $test_root/init-failure/summary.md" "$test_root/init-failure.log" >/dev/null
# Read-only / stage-description dispatch never installs the normal-run cleanup
# trap or starts a fixture, including --from's existing SQL-only classifier.
readonly_marker="$test_root/unexpected-readonly-cleanup"
for operation in from list; do
  code=0
  (
    CI_COLLECT_ALL=false; CI_FROM_RUN_DIR=""; CARGO_ONLY=false
    DISPOSITIONS_FILE="$test_root/empty.json"
    cleanup() { printf 'unexpected cleanup\n' >"$readonly_marker"; exit 71; }
    prepare_runtime() { printf 'unexpected fixture\n' >"$readonly_marker"; exit 72; }
    if [ "$operation" = from ]; then main --from "$test_root/reclassify"; else main --list-stages; fi
  ) >"$test_root/readonly-$operation.log" 2>&1 || code=$?
  [ "$code" = 0 ] && [ ! -f "$readonly_marker" ]
done

unset -f python3
unset FAKE_SOURCE_EXIT FAKE_STOP_EXIT FAKE_RUNTIME_EXIT FAKE_COLLECTION_WRITE_FAILURE

# Runtime preparation delegates to provisioning and ordinary Compose commands.
prepare_root="$test_root/prepare-owner"
mkdir -p "$prepare_root/docker/fixture-inputs" "$prepare_root/docker/iceberg-rest/runtime/local"
cat >"$prepare_root/docker/fixture-inputs/provision.sh" <<'PROVISION'
#!/usr/bin/env bash
printf 'provision %s\n' "$2${5:+ $5}" >>"$PREPARE_CALLS"
exit 0
PROVISION
chmod +x "$prepare_root/docker/fixture-inputs/provision.sh"
cat >"$prepare_root/docker/iceberg-rest/runtime/local/env.sh" <<'ENVIRONMENT'
NOVAROCKS_COORDINATOR_ETC_DIR=fe
NOVAROCKS_WORKER_ETC_DIR=be
NOVAROCKS_SQL_TEST_CONFIG=sql
NOVA_ENV_RUNTIME_DIR=runtime/local
NOVA_ENV_TRINO_PORT=8080
NOVA_ENV_FE_HTTP_PORT=8080
NOVAROCKS_ICEBERG_REST_URI=rest
NOVAROCKS_ICEBERG_REST_MV_URI=mv
NOVA_ENV_REST_ENV_FILE=env
AWS_S3_ENDPOINT=s3
ENVIRONMENT
# Only the default scope leaves Spark out of the images and the services.
for prepared in 'default 0' 'default 75' 'default 23' 'full 0' 'partial 0'; do
  scope="${prepared% *}"; expected="${prepared#* }"
  if [ "$scope" = default ]; then image=' --without-spark'; services=' rest rest-mv'; else image=; services=; fi
  code=0
  (
    CI_SCOPE="$scope"
    CI_RUN_DIR="$test_root/prepare-$scope-$expected"; mkdir -p "$CI_RUN_DIR"
    CI_SUMMARY="$CI_RUN_DIR/summary.md"; ci_init_summary_state
    export PREPARE_CALLS="$CI_RUN_DIR/calls" PREPARE_EXIT="$expected"
    REPO_ROOT="$prepare_root"
    python3() { printf 'config\n' >>"$PREPARE_CALLS"; }
    docker() {
      [[ "$*" = *" up -d --wait --no-recreate$services" ]] || return 91
      printf 'up\n' >>"$PREPARE_CALLS"
      return "$PREPARE_EXIT"
    }
    cd "$prepare_root"
    prepare_runtime
  ) >"$test_root/prepare-$scope-$expected.log" 2>&1 || code=$?
  [ "$code" = "$expected" ]
  calls="$(cat "$test_root/prepare-$scope-$expected/calls")"
  provisions="provision iceberg-rest$image"$'\n'"provision iceberg-rest-exclusive$image"
  if [ "$expected" = 0 ]; then
    [ "$calls" = "$provisions"$'\nup\nconfig' ]
    grep -F '| prepare runtime | PASS |' "$test_root/prepare-$scope-$expected/summary.md" >/dev/null
  else
    [ "$calls" = "$provisions"$'\nup' ]
    grep -F '| prepare runtime | FAIL |' "$test_root/prepare-$scope-$expected/summary.md" >/dev/null
    ! grep -F 'BLOCKED' "$test_root/prepare-$scope-$expected/summary.md" >/dev/null
  fi
done
# Cargo-only reaches its original gates without creating or diagnosing a fixture.
(
  CI_FROM_RUN_DIR=""; CI_COLLECT_ALL=false; CARGO_ONLY=false
  cleanup() { :; }
  init_run_dir() { :; }
  validate_explicit_suites_early() { :; }
  prepare_runtime() { echo 'unexpected fixture' >&2; exit 94; }
  run_cargo_gates() { printf 'cargo\n' >"$test_root/cargo-only"; }
  ci_render_summary() { :; }
  main --cargo-only
  [ "$CI_RUN_REACHED_END" = true ]
)
[ "$(cat "$test_root/cargo-only")" = cargo ]

# A caller-selected file belongs exclusively to the full SQL lane.
for options in '--sql-config file' '--scope default --sql-config file' '--scope full --sql-config' \
  '--scope full --sql-config a --sql-config b' '--from old --sql-config f' \
  '--suite analytic --sql-config f' '--scope full --skip-system-scenarios --sql-config f'; do
  code=0; (parse_args $options) >/dev/null 2>&1 || code=$?
  test "$code" = 2
done
(
  source "$REPO_ROOT/tools/ci/local-full-ci.sh" --source-only
  code=0; (parse_args --scope full --sql-config "") || code=$?
  test "$code" = 2
  cd "$test_root"
  parse_args --scope full --sql-config "folder/input file.toml"
  test "$SQL_CONFIG_PATH" = "$PWD/folder/input file.toml"
)

# Capture both SQL lanes through the actual shell entry points.
(
  CI_SCOPE=partial
  CI_RUN_DIR="$test_root/sql-commands"
  mkdir -p "$CI_RUN_DIR/sql"
  CI_COLLECT_ALL=false
  NOVAROCKS_SQL_TEST_CONFIG=fixture.toml
  NOVA_ENV_REST_ENV_FILE=fixture.env
  NOVAROCKS_COORDINATOR_ETC_DIR=fixture-fe
  NOVAROCKS_WORKER_ETC_DIR=fixture-be
  ci_novarocks_binary_path() { printf '/fixture/novarocks\n'; }
  ci_bound_binary() {
    case "$1" in
      novarocks-sql-test) printf '%s\n' "$test_root/sql-runner" ;;
      *) printf '/fixture/%s\n' "$1" ;;
    esac
  }
  export DISCOVERY_ARGV="$CI_RUN_DIR/discovery.argv"
  ci_run_recorded_logged() {
    shift 4
    printf '%s\n' "$@" >> "$CI_RUN_DIR/native.argv"
  }
  python3() {
    if [ "${3:-}" = verification.collection ]; then return 0; fi
    command python3 "$@"
  }
  ci_classify_sql_results() {
    CI_SQL_RESULT_STATUS=PASS
    CI_SQL_RECORDED_EXIT_CODE=0
  }
  ci_record_sql_suite() { :; }
  ci_record_stage() { :; }
  ci_render_summary() { :; }
  ci_mark_failure() { :; }
  arg_value() { awk -v option="$2" '$0 == option { getline; print }' "$1"; }
  RUN_MODE=explicit
  CI_TIER=smoke
  REQUESTED_SUITES=(optimizer)
  SQL_CLUSTER_MODE=cross-process
  SQL_CLUSTER_SIZE=5
  unset SQL_QUERY_TIMEOUT_SECONDS NOVAROCKS_SQL_TEST_FAILURE_ARTIFACT_DIR
  run_sql_suites
  grep -Fqx -- --include-explicit "$CI_RUN_DIR/native.argv"
  [ "$(arg_value "$CI_RUN_DIR/native.argv" --failure-artifact-dir)" = "$CI_RUN_DIR/sql/failures" ]
  [ "$(arg_value "$CI_RUN_DIR/native.argv" --suite)" = optimizer ]
  [ "$(arg_value "$CI_RUN_DIR/native.argv" --cluster-size)" = 5 ]
  [ "$(arg_value "$CI_RUN_DIR/native.argv" --mode)" = verify ]
  [ ! -e "$DISCOVERY_ARGV" ]
  if grep -Fqx -- --selection-group "$CI_RUN_DIR/native.argv"; then exit 1; fi
  if grep -Fqx -- -j "$CI_RUN_DIR/native.argv"; then exit 1; fi
  if grep -Fqx -- --query-timeout "$CI_RUN_DIR/native.argv"; then exit 1; fi
  mv "$CI_RUN_DIR/native.argv" "$CI_RUN_DIR/explicit.argv"

  RUN_MODE=all-discovered
  NOVAROCKS_SQL_TEST_FAILURE_ARTIFACT_DIR="$test_root/external" run_sql_suites
  if grep -Fqx -- --failure-artifact-dir "$CI_RUN_DIR/native.argv"; then exit 1; fi
  grep -Fqx -- --include-explicit "$DISCOVERY_ARGV"
  grep -Fqx -- --include-explicit "$CI_RUN_DIR/native.argv"
  if grep -Fqx -- --selection-group "$CI_RUN_DIR/native.argv"; then exit 1; fi
  mv "$CI_RUN_DIR/native.argv" "$CI_RUN_DIR/all-discovered.argv"

  RUN_MODE=stable
  CI_TIER=full
  run_sql_suites
  [ "$(arg_value "$DISCOVERY_ARGV" --suite)" = all ]
  if grep -Eq '^--(selection-group|include-explicit)$' "$CI_RUN_DIR/native.argv"; then exit 1; fi
  mv "$CI_RUN_DIR/native.argv" "$CI_RUN_DIR/full.argv"

  for CI_TIER in smoke targeted; do
    run_sql_suites
    [ "$(arg_value "$DISCOVERY_ARGV" --suite)" = all ]
    [ "$(arg_value "$DISCOVERY_ARGV" --selection-group)" = "$CI_TIER" ]
    [ "$(arg_value "$CI_RUN_DIR/native.argv" --selection-group)" = "$CI_TIER" ]
    [ "$(arg_value "$CI_RUN_DIR/native.argv" --cluster-mode)" = cross-process ]
    [ "$(arg_value "$CI_RUN_DIR/native.argv" --cluster-size)" = 5 ]
    [ "$(arg_value "$CI_RUN_DIR/native.argv" --mode)" = verify ]
    if grep -Fqx -- --include-explicit "$CI_RUN_DIR/native.argv"; then exit 1; fi
    mv "$CI_RUN_DIR/native.argv" "$CI_RUN_DIR/$CI_TIER.argv"
  done
  [ "$(arg_value "$CI_RUN_DIR/smoke.argv" --suite)" = sort ]
  [ "$(arg_value "$CI_RUN_DIR/targeted.argv" --suite)" = optimizer ]

  export DECLARATION_ARGV="$CI_RUN_DIR/declaration.argv" MOCK_SQL_DECLARATIONS
  docker() { printf '%s\n' "$*" >> "$CI_RUN_DIR/compose.argv"; }
  rm -f "$CI_RUN_DIR/native.argv"
  REQUESTED_SUITES=(optimizer)
  RUN_MODE=explicit
  RESET_EXCLUSIVE_FIXTURE=false
  MOCK_SQL_DECLARATIONS='{"schema":1,"suites":[{"cases":[{"conditions":{"rest_isolation":"mv"}}]}]}'
  run_sql_suites
  [ ! -e "$DECLARATION_ARGV" ]
  [ ! -e "$CI_RUN_DIR/compose.argv" ]

  RESET_EXCLUSIVE_FIXTURE=true
  MOCK_SQL_DECLARATIONS='{"schema":1,"suites":[{"cases":[{"conditions":{}}]}]}'
  run_sql_suites
  [ ! -e "$CI_RUN_DIR/compose.argv" ]

  MOCK_SQL_DECLARATIONS='{"schema":1,"suites":[{"cases":[{"conditions":{"rest_isolation":"mv"}},{"conditions":{"rest_isolation":"mv"}}]}]}'
  run_sql_suites
  [ "$(wc -l < "$CI_RUN_DIR/compose.argv")" -eq 2 ]
  grep -Fqx -- --include-explicit "$DECLARATION_ARGV"
  [ "$(arg_value "$DECLARATION_ARGV" --suite)" = optimizer ]
  RESET_EXCLUSIVE_FIXTURE=false

  ci_start_external_sql_fixture() {
    printf '%s\n' "$@" > "$CI_RUN_DIR/external-check.argv"
    CI_EXTERNAL_PROOF=proof
    return "$external_status"
  }
  ci_run_recorded_external_sql() {
    shift 3
    printf '%s\n' "$@" > "$CI_RUN_DIR/native.argv"
    CI_EXTERNAL_STOP_FAILED=0
  }
  RUN_MODE=stable
  CI_TIER=smoke
  SQL_CLUSTER_MODE=all-in-one
  SQL_CLUSTER_SIZE=1
  CI_SERVER_PORT=8080
  external_status=0
  run_sql_suites
  [ "$(arg_value "$DISCOVERY_ARGV" --selection-group)" = smoke ]
  for argv in "$CI_RUN_DIR/external-check.argv" "$CI_RUN_DIR/native.argv"; do
    [ "$(arg_value "$argv" --suite)" = sort ]
    [ "$(arg_value "$argv" --mode)" = verify ]
    [ "$(arg_value "$argv" --selection-group)" = smoke ]
    [ "$(arg_value "$argv" --cluster-mode)" = all-in-one ]
    [ "$(arg_value "$argv" --cluster-size)" = 1 ]
  done
  [ "$(arg_value "$CI_RUN_DIR/native.argv" --external-fixture-proof)" = proof ]
  mv "$CI_RUN_DIR/native.argv" "$CI_RUN_DIR/external-run.argv"

  external_status=75
  code=0
  run_sql_suites || code=$?
  [ "$code" = 75 ]
  [ ! -e "$CI_RUN_DIR/native.argv" ]
)

echo 'local-full-ci-classification-test: PASS'
