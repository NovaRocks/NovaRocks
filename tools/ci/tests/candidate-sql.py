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
"""Opt-in candidate checks. No provisioning, product execution or real Docker access."""
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification.declarations import sql_scope
from verification.regression_report import sql_details

RECEIPT, RUNNER, SERVER = sys.argv[1:]
ATTEMPT = Path(RECEIPT).parent
ROOT = Path(tempfile.mkdtemp(dir=ATTEMPT, prefix='controlled-sql-'))
print('Controlled SQL checks:', ROOT, flush=True)
FIXTURE = ROOT / 'fixture'
CONFIG = FIXTURE / 'sql-test.toml'
OTHER = ROOT / 'other directory' / 'current.toml'
OPERATIONS = ROOT / 'operations'
IMAGE = ROOT / 'image'
CTAS = 'iceberg-publication/ctas_contracts'
TRINO = 'trino-reference/iceberg_table_changes_window'
HMS = 'iceberg-hms/iceberg_hms_read_only_compatibility'
FILTER = 'filter/filter_basic_comparison'
Q2 = 'tpc-h/q2'


def read(path):
    return json.loads(path.read_text())


def write(path, data):
    path.write_text(json.dumps(data) + '\n')


def run(name, args, env, code=0):
    log = ROOT / name
    with Path(str(log) + '.log').open('xb') as output:
        result = subprocess.run(args, stdout=output, stderr=subprocess.STDOUT, env=env)
    write(Path(str(log) + '.json'), dict(argv=args, exit=result.returncode))
    assert result.returncode == code, (log, result.returncode, code)


def receipt(env, warehouse=None):
    namespace = 'iru7_sample'
    warehouse = warehouse or env['NOVAROCKS_ICEBERG_HMS_WAREHOUSE']
    locations = {key: f'{warehouse}/iru7/{namespace}/{key}' for key in ('v1', 'v2', 'v3')}
    first = dict(snapshot_id=1, timestamp_ms=1, table_uuid='example')
    return dict(schema='hms-case-input-prepared-v2', namespace=namespace, new_namespace=namespace + '_new',
                hms_uri=env['NOVAROCKS_ICEBERG_HMS_URI'], warehouse=warehouse,
                facts=dict(prepared=namespace, first_append=first, v2_table_uuid='example',
                           final_snapshots=[first], actual_locations=locations,
                           v2_metadata_location=locations['v2'] + '/metadata/current'))


def prepare():
    FIXTURE.mkdir()
    OTHER.parent.mkdir()
    OPERATIONS.touch()
    IMAGE.write_text('a')
    docker = ROOT / 'docker'
    docker.write_text("""#!/bin/bash
set -eu
dir=$(dirname "$0")
echo "$*" >> "$dir/operations"
case "$1 $2" in
  'image inspect')
    case "$(cat "$dir/image")" in
      absent) echo 'No such image' >&2; exit 1 ;;
      error) exit 1 ;;
      *) printf '{"Id":"sha256:%s","Config":{"Entrypoint":["trino"]}}' "$(printf '%064d' 0 | tr 0 "$(cat "$dir/image")")" ;;
    esac ;;
  'compose --env-file') exit 0 ;;
  *) exit 97 ;;
esac
""")
    docker.chmod(0o700)
    sentinel = ROOT / 'unexpected-server'
    sentinel.write_text('#!/bin/bash\necho unexpected-server >> "$OPERATIONS"\nexit 97\n')
    sentinel.chmod(0o700)
    for name in ('compose.env', 'compose-exclusive.env'):
        (FIXTURE / name).write_text('MC_IMAGE=local-mc\n')
    clean = dict(PATH=str(ROOT) + os.pathsep + os.environ['PATH'], HOME=os.environ['HOME'],
                 NOVA_CI_ARTIFACT_RECEIPT=RECEIPT, NOVAROCKS_BIN=SERVER, OPERATIONS=str(OPERATIONS))
    script = """
set -eu
python3 -B docker/iceberg-rest/generate-config.py --output "$1" --with-exclusive >/dev/null
source "$1/env.sh"
python3 -B docker/iceberg-hive/generate-config.py --output "$1/hive" --image local-hms >/dev/null
source "$1/hive/env.sh"
python3 -B -c 'import json,os; print(json.dumps(dict(os.environ)))'
"""
    env = json.loads(subprocess.check_output(['bash', '-c', script, 'fixture', str(FIXTURE)], env=clean))
    env['ORIGINAL_CONFIG'] = str(CONFIG)
    assert env['NOVAROCKS_SQL_TEST_CONFIG'] == str(CONFIG)
    text = CONFIG.read_text().replace('[env]', '[env]\nhms_prepared_input = "receipt.json"')
    for path in CONFIG, OTHER:
        path.write_text(text)
        write(path.with_name('receipt.json'), receipt(env))
    return env


def check(env, name, member, problem=None, config=OTHER, **overrides):
    env = dict(env, NOVAROCKS_BIN=str(ROOT / 'unexpected-server'))
    args = [RUNNER, '--config', str(config), '--mode', 'verify', '--cluster-mode', 'cross-process',
            '--cluster-size', '3', '--member', 'sql-case:' + member, '-j', '1']
    for suffix in (['check', 'run'] if problem else ['check']):
        label = name + '-' + suffix
        result = ROOT / (label + '.jsonl')
        errors = ROOT / (label + '.issues')
        before = len(OPERATIONS.read_text())
        run(label, args + ['--results-file', str(result)] + (['--check-run-inputs'] if suffix == 'check' else []),
            dict(env, NOVA_SQL_INPUT_ISSUES=str(errors), **overrides), int(bool(problem)))
        assert not result.exists() and not result.with_suffix('.effective-config.json').exists()
        for operation in OPERATIONS.read_text()[before:].splitlines():
            assert operation.startswith('image inspect '), operation
        if problem:
            assert dict(unit='sql-case:' + member, category=problem[0], input=problem[1]) in read(errors)['issues'], label
        else:
            assert not errors.exists()


def inputs(env):
    check(env, 'original', HMS, config=CONFIG)
    write(CONFIG.with_name('receipt.json'), receipt(env, 's3://other/root'))
    checked = OTHER.read_text()
    for name, member, key, value, category, dependency in [
            ('wrong-project', HMS, 'spark_compose_project', 'foreign', 'target_mismatch', 'HMS'),
            ('missing-receipt', HMS, 'hms_prepared_input', 'absent', 'missing_input', 'HMS'),
            ('bad-defaults', CTAS, 'spark_defaults', '/absent', 'missing_input', 'Spark'),
            ('bad-compose', CTAS, 'spark_compose_file', '/absent', 'missing_input', 'Spark'),
            ('bad-env', CTAS, 'spark_env_file', '/absent', 'missing_input', 'Spark'),
            ('bad-compose-env', CTAS, 'spark_compose_env', '/absent', 'missing_input', 'Spark')]:
        check(env, name + '-control', member)
        line = next(line for line in checked.splitlines() if line.startswith((key + ' =', json.dumps(key) + ' =')))
        OTHER.write_text(checked.replace(line, f'{key} = "{value}"', 1))
        check(env, name, member, (category, dependency))
        OTHER.write_text(checked)
    for key in ('NOVAROCKS_SPARK_DEFAULTS', 'NOVAROCKS_SPARK_HMS_DEFAULTS'):
        path = Path(env[key])
        check(env, key + '-control', HMS)
        saved = path.rename(path.with_suffix('.save'))
        check(env, key, HMS, ('missing_input', 'HMS'))
        saved.rename(path)
    path = OTHER.with_name('receipt.json')
    for name, bad in [('warehouse', receipt(env, 's3://wrong/root')),
                      ('uri', dict(receipt(env), hms_uri='thrift://127.0.0.1:1'))]:
        check(env, name + '-control', HMS)
        write(path, bad)
        check(env, name, HMS, ('target_mismatch', 'HMS'))
        write(path, receipt(env))
    for name, key in [('extra', 'NOVAROCKS_SPARK_EXTRA_DEFAULTS'), ('reloaded', 'NOVAROCKS_SPARK_DEFAULTS')]:
        path = FIXTURE / 'env.sh'
        original = path.read_text()
        check(env, name + '-control', CTAS)
        path.write_text(original + f'export {key}=/absent\n')
        check(env, name, CTAS, ('missing_input', 'Spark'))
        check(env, name + '-independent', FILTER)
        path.write_text(original)
    for state, category in [('absent', 'missing_input'), ('error', 'service')]:
        check(env, state + '-control', TRINO)
        IMAGE.write_text(state)
        check(env, state, TRINO, (category, 'Trino'))
        check(env, state + '-independent', FILTER)
        IMAGE.write_text('a')
    print('Checked selected HMS, Spark and Trino inputs and corresponding startup refusals', flush=True)


def writer():
    binaries = set()
    with open(RECEIPT + '.cargo.jsonl') as source:
        for line in source:
            row = json.loads(line)
            if (row.get('target', {}).get('name') == 'novarocks_sql_test_library'
                    and row['profile']['test'] and row['executable']):
                binaries.add(row['executable'])
    binary, = binaries

    def native(name, test):
        test = 'results_record::tests::lifecycle::' + test
        root = ROOT / name
        root.mkdir()
        run(name, [binary, '--exact', test, '--nocapture'],
            dict(PATH=os.environ['PATH'], HOME=os.environ['HOME'], NOVAROCKS_BIN=binary,
                 NOVAROCKS_RESULTS_RECORD_TEST_CHILD=test, NOVAROCKS_RESULTS_RECORD_TEST_ROOT=str(root)))
        assert (root / 'child-completed').read_text() == test
        return root.rename(ROOT / ('moved-' + name))

    moved = native('trino', 'a_trino_only_run_records_the_reference_and_no_target')
    (obs,), _, terminal, errors = sql_details(moved, moved / 'trino.jsonl')
    assert terminal and not errors and (obs.result, obs.cleanup) == ('pass', 'ok'), errors
    assert obs.applicability == 'diagnostic' and 'NovaRocks' in obs.detail['conditions']['unknown']
    rounds = []
    for name in ('first', 'second'):
        moved = native(name, 'cli_float_epsilon_records_effective_policy_and_still_compares')
        conditions = {}
        for result, expected in [('within', 'pass'), ('outside', 'fail')]:
            observed, _, terminal, errors = sql_details(moved, moved / (result + '.jsonl'))
            obs, = observed
            assert terminal and not errors and obs.result == expected, (name, result, errors)
            conditions[result] = obs.detail['conditions']
            assert not conditions[result]['unknown'], conditions
        for result, source in [('outside', 'assertion'), ('transport', 'service')]:
            path = moved / (result + '.jsonl')
            rows, _, terminal, errors = sql_details(moved, path)
            obs, = rows
            assert terminal and not errors and obs.cleanup == 'ok', (result, errors, obs.cleanup)
            assert obs.detail['failure_sources'] == [source]
            assert json.loads(path.read_text().splitlines()[-1])['exit_code'] == 1
        assert conditions['within']['verification'] != conditions['outside']['verification']
        write(moved / 'conditions.json', conditions)
        rounds.append(conditions)
    assert rounds[0] == rounds[1], rounds
    print('Re-read two moved native writer rounds including changed tolerance', flush=True)


def ready(env):
    uri = 's3://fixture/tpc-h'
    warehouse = uri + '/staging/current'
    data = dict(dataset_key=dict(suite='tpc-h', scale='1', fixture_contract_id='contract'),
                producer_fingerprint=dict(version=1))
    contract = dict(tables=['lineitem'])
    resolved = dict(data, schema_version=1, contract=contract, ready_uri=uri + '/READY',
                    dataset_root=uri, staging_parent=uri + '/staging')
    marker = dict(data, schema_version=1, contract=contract, state='ReadyValid',
                  publication=dict(ready_uri=resolved['ready_uri'], identity='current'),
                  exact_warehouse=warehouse, manifest_uri=warehouse + '/manifest')
    part = dict(data, fixture_contract=contract, tables=[dict(name='lineitem', metadata_uri=warehouse + '/m.json')])
    write(OTHER.parent / 'dataset.json', resolved)
    requests = []

    class Storage(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            requests.append(fmt % args)

        def do_GET(self):
            if self.path.endswith('/READY'):
                if state == 'missing':
                    self.send_error(404)
                    return
                body = json.dumps(marker)
            elif self.path.endswith('/part-0'):
                body = json.dumps(part)
            elif 'list-type=' in self.path or 'prefix=' in self.path:
                body = ('<ListBucketResult><IsTruncated>false</IsTruncated><Contents>'
                        '<Key>tpc-h/staging/current/manifest/part-0</Key><Size>100</Size>'
                        '<LastModified>2020-01-01T00:00:00Z</LastModified></Contents></ListBucketResult>')
            else:
                self.send_error(400)
                return
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body.encode())

    original = OTHER.read_text()
    with ThreadingHTTPServer(('127.0.0.1', 0), Storage) as http:
        thread = threading.Thread(target=http.serve_forever, daemon=True)
        thread.start()
        try:
            OTHER.write_text(original.replace('127.0.0.1:28000', f'127.0.0.1:{http.server_port}') +
                             '\n[prepared_datasets."tpc-h"]\n"1" = "dataset.json"\n')
            for failure in ('missing', 'identity'):
                state = 'valid'
                check(env, failure + '-ready-control', Q2)
                state = failure
                if state == 'identity':
                    marker['publication']['ready_uri'] = uri + '/OTHER'
                check(env, failure + '-ready', Q2, ('preparation', 'READY'))
        finally:
            http.shutdown()
            thread.join()
            write(ROOT / 'storage.json', requests)
            OTHER.write_text(original)
    assert len([r for r in requests if 'GET /fixture/tpc-h/READY ' in r]) == 6, requests
    print('Validated READY binding and rejected absent and mismatched publications', flush=True)


def manual(env, name, scope='full', collect=False, focus='', authorize=True, reset=False, refused=None):
    declarations = sql_scope(read(ATTEMPT / 'sql-unfiltered.json'))
    if focus:
        declarations = {focus: declarations[focus]}
    source = ROOT / (name + '-declarations.json')
    write(source, dict(ok=True, sql_scope=declarations))
    root = ROOT / name
    args = ['bash', 'tools/ci/tests/candidate-sql-entry.sh', str(root), str(source), focus, '--scope', scope]
    if collect:
        args.append('--collect-all')
    if reset:
        args.append('--reset-exclusive-fixture')
    config = OTHER if scope == 'full' and authorize else CONFIG
    if config == OTHER:
        args.extend(['--sql-config', str(OTHER)])
    original = config.read_bytes()
    before = len(OPERATIONS.read_text())
    run(name, args, env, int(bool(refused)))
    operations = OPERATIONS.read_text()[before:].splitlines()
    assert config.read_bytes() == original
    outcome = read(root / 'outcome.json')
    assert not any(outcome['cleanup'].values()) and outcome['summary_write_exit'] == 0, outcome
    dispatch = read(root / 'sql/dispatch.json')
    if refused:
        assert outcome['last_step'] == 'sql-preparation' and not outcome['run_reached_end'], outcome
        assert not dispatch['calls'] and all(op.startswith('image inspect ') for op in operations)
        record = read(root / f'sql/input-issues/{focus}.json')
        assert any(i['category'] == refused for i in record['issues']), record
        if not authorize:
            assert not operations and record['issues'][0]['unit'] == 'sql-case:' + HMS
        return
    assert outcome['run_reached_end'], outcome
    assert (root / 'collection.json').exists() == collect
    listing = read(ATTEMPT / ('sql-all.json' if scope == 'full' else 'sql-default.json'))
    expected = {s['name']: [c['id'] for c in s['cases']] for s in listing['suites']
                if s['cases'] and (not focus or s['name'] == focus)}
    calls = dispatch['calls']
    assert Counter(call['suite'] for call in calls) == Counter(expected.keys())
    assert operations.count('product-double') == len(calls)
    for call in calls:
        suite = call['suite']
        assert Counter(call['units']) == Counter(expected[suite])
        argv = (root / f'sql/{suite}.log').read_text().splitlines()
        assert argv == read(root / f'sql/{suite}.bound.json')['bound_argv']
        assert RUNNER in argv and 'NOVAROCKS_BIN=' + SERVER in argv
        for flag, value in [('--suite', suite), ('--cluster-mode', 'cross-process'), ('--cluster-size', '3'),
                            ('--mode', 'verify'), ('--config', str(config))]:
            assert argv[argv.index(flag) + 1] == value, flag
        assert ('--include-explicit' in argv) == (scope == 'full')
        if 'sql-case:' + HMS in call['units']:
            assert argv[argv.index('-j') + 1] == '1'
    if not reset:
        assert operations == ['product-double'] * len(calls)
    else:
        binding = read(root / f'sql/{focus}.reset.json')
        assert binding['members'][TRINO]['trino'] == 'sha256:' + 'a' * 64
        compose = [op for op in operations if op.startswith('compose ')]
        assert len(compose) == 2 and compose[0].endswith(' down -v') and compose[1].endswith(' up -d --wait')
        assert all(str(FIXTURE / 'compose-exclusive.env') in cmd for cmd in compose)
        assert operations[0].startswith('image inspect ') and operations[-1] == 'product-double'
    print(name, len(calls), 'controlled calls,', sum(map(len, expected.values())), 'members', flush=True)


def reset_checks(env):
    manual(env, 'unauthorized', focus='iceberg-hms', authorize=False, refused='authorization')
    suite = 'trino-reference'
    for name, category in [('foreign', 'target_mismatch'), ('absent', 'missing_input'), ('error', 'service')]:
        manual(env, name + '-positive', focus=suite, reset=True)
        original = OTHER.read_text()
        if name == 'foreign':
            OTHER.write_text(original.replace('"nr-fixture-exclusive"', '"external"'))
        else:
            IMAGE.write_text(name)
        manual(env, name + '-negative', focus=suite, reset=True, refused=category)
        IMAGE.write_text('a')
        OTHER.write_text(original)
    binding = ROOT / 'error-positive/sql/trino-reference.reset.json'
    IMAGE.write_text('b')
    run('image-changed', [RUNNER, '--config', str(OTHER), '--mode', 'verify', '--cluster-mode', 'cross-process',
                          '--cluster-size', '3', '--suite', suite, '--include-explicit',
                          '--results-file', str(ROOT / 'changed.jsonl')],
        dict(env, NOVA_SQL_RESET_BINDINGS=str(binding), NOVA_SQL_INPUT_ISSUES=str(ROOT / 'changed.issues')), 1)
    assert not (ROOT / 'changed.jsonl').exists()
    assert 'unexpected-server' not in OPERATIONS.read_text()
    assert any(issue['input'] == 'binding' for issue in read(ROOT / 'changed.issues')['issues'])
    IMAGE.write_text('a')


environment = prepare()
reset_checks(environment)
writer()
inputs(environment)
ready(environment)
for scope in ('default', 'full'):
    for collect in (False, True):
        manual(environment, scope + ('-collect' if collect else ''), scope, collect)
