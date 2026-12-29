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
"""Read the same local inputs as SQL fixture clients, without starting services."""
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys

import trino_fixture
import trino_run

HERE = Path(__file__).resolve().parent
PROJECT = ('NOVA_ENV_COMPOSE_PROJECT', 'NOVA_ENV_COMPOSE_NETWORK')
FILES = ('NOVA_ENV_COMPOSE_ENV', 'NOVA_ENV_COMPOSE_FILE', 'NOVAROCKS_SPARK_DEFAULTS')
REST = ('NOVAROCKS_ICEBERG_REST_URI', 'NOVAROCKS_ICEBERG_REST_WAREHOUSE',
        'NOVAROCKS_ICEBERG_REST_MV_URI', 'NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE')
STORE = ('AWS_S3_ENDPOINT', 'AWS_S3_ACCESS_KEY_ID', 'AWS_S3_SECRET_ACCESS_KEY')


class Mismatch(ValueError):
    pass


def match(name, actual, expected):
    if not expected or actual != expected:
        raise Mismatch(f'{name} differs from the selected fixture')


def file(key):
    path = Path(os.environ[key])
    if not path.is_file():
        raise FileNotFoundError(f'missing {key}')
    return path


def props(text):
    return dict(line.split(None, 1) for line in text.splitlines()
                if line.strip() and not line.lstrip().startswith(('#', '!')))


def fingerprint(*values):
    return hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()


def spark_environment():
    # The client sources the selected environment after applying the SQL projection.
    # Keep the reloaded environment private to this pipe.
    command = r'''set -eu
SCRIPT_DIR=$1
source "$SCRIPT_DIR/spark-client.sh"
spark_fixture_load
exec "$2" -B -c 'import json,os; print(json.dumps(dict(os.environ)))'
'''
    result = subprocess.run(['bash', '-c', command, 'spark-check', str(HERE), sys.executable],
                            stdout=subprocess.PIPE, check=True)
    return json.loads(result.stdout)


def fixture(kind, exclusive, args):
    env = os.environ
    project = 'nr-fixture-exclusive' if exclusive else 'nr-fixture-shared'
    match('Compose project', env[PROJECT[0]], project)
    match('Compose network', env[PROJECT[1]], project + '_iceberg_net')
    compose = file(FILES[1])
    compose_env = file(FILES[0])
    inputs = [compose.read_text(), compose_env.read_text()]
    if kind == 'reset':
        match('exclusive Compose file', compose.resolve(), HERE / 'compose-exclusive.yml')
        # Resolve the exact --env-file and the operator's port overrides with
        # the fixture owner's projection. Do not render files during preflight.
        generator = runpy.run_path(str(HERE / 'generate-config.py'))
        _, owner, _ = generator['fixture_inputs'](compose_env.parent, HERE, '', exclusive=True, render=False)
        match('exclusive Compose environment', compose_env.resolve(), Path(owner[FILES[0]]).resolve())
        for key in STORE + REST:
            projected = key.replace('REST_', 'REST_STOCK_') if key in REST[:2] else key
            match(key, env[projected], owner[key])
    if kind == 'hms':
        helper = runpy.run_path(str(HERE.parents[1] / 'tests/sql/fixtures/iceberg-hms/fixture.py'))
        receipt, namespace, sibling = args
        try:
            helper['verify_prepared'](Path(receipt), namespace, sibling)
        except RuntimeError as error:
            raise Mismatch(str(error)) from error
        defaults, _ = helper['spark_inputs']()
        values = env
        hive = dict(line.split('=', 1) for line in file('NOVA_ENV_HIVE_COMPOSE_ENV').read_text().splitlines()
                    if line.strip() and not line.startswith('#'))
        hive = {key: json.loads(value) for key, value in hive.items()}
        match('HMS network', hive['NOVA_HMS_SHARED_NETWORK'], env[PROJECT[1]])
        match('HMS host URI', env['NOVAROCKS_ICEBERG_HMS_URI'], 'thrift://127.0.0.1:' + hive['NOVA_ENV_HMS_PORT'])
        warehouse = env['NOVA_ENV_REST_SERVER_WAREHOUSE_URI'].rstrip('/') + '/hms'
        match('HMS warehouse', env['NOVAROCKS_ICEBERG_HMS_WAREHOUSE'], warehouse)
        match('Hive warehouse', hive['NOVA_HMS_WAREHOUSE'], warehouse.replace('s3://', 's3a://', 1))
        actual = props(defaults)
        for suffix, expected in {'uri': 'thrift://hms:9083', 'warehouse': warehouse,
                                 's3.endpoint': env['NOVAROCKS_SPARK_S3_ENDPOINT'],
                                 's3.access-key-id': env[STORE[1]], 's3.secret-access-key': env[STORE[2]]}.items():
            match('HMS ' + suffix, actual['spark.sql.catalog.hms_catalog.' + suffix], expected)
    else:
        values = spark_environment() if kind == 'spark' else trino_fixture.env_values(file('NOVA_ENV_REST_ENV_FILE'))
        for key in PROJECT:
            match(key, values[key], env[key])
        for key in FILES[:3 if kind == 'spark' else 2]:
            match(key, Path(values[key]).resolve(strict=True), file(key).resolve())
        for key in STORE + REST:
            if key in STORE[1:] and key not in env:
                continue
            expected = env[key.replace('REST_', 'REST_STOCK_')] if exclusive and key in REST[:2] else env[key]
            match(key, values[key], expected)
        if kind == 'reset':
            return json.dumps(dict(compose_env=str(compose_env.resolve()),
                                   digest=fingerprint(inputs, [values[key] for key in REST + STORE])))
        defaults = file('NOVAROCKS_SPARK_DEFAULTS').read_text()
        extras = values.get('NOVAROCKS_SPARK_EXTRA_DEFAULTS', '')
        if extras:
            defaults += ''.join('\n' + Path(path).read_text() for path in extras.split(':'))
    actual = props(defaults)
    for catalog, uri, warehouse in [('ice_rest', 'NOVAROCKS_SPARK_REST_URI', REST[1]),
                                    ('ice_rest_mv', 'NOVAROCKS_SPARK_REST_MV_URI', REST[3])]:
        prefix = 'spark.sql.catalog.' + catalog
        match(catalog + ' URI', actual[prefix + '.uri'], values[uri])
        match(catalog + ' warehouse', actual[prefix + '.warehouse'], env[warehouse])
        match(catalog + ' storage', actual[prefix + '.s3.endpoint'], values['NOVAROCKS_SPARK_S3_ENDPOINT'])
    return fingerprint(project, inputs, actual)


def main(args):
    kind, *rest = args
    if kind == 'mysql':
        alias, platform = rest
        info = trino_fixture.Docker().inspect('image', alias, absent_ok=True)
        if not info:
            raise FileNotFoundError(f'selected MySQL image {alias} is absent locally')
        actual = f"{info['Os']}/{info['Architecture']}"
        if actual != platform:
            raise Mismatch(f'{alias} requires {platform}, found {actual}')
        if not re.fullmatch(r'sha256:[0-9a-f]{64}', info.get('Id', '')):
            raise Mismatch(f'{alias} inspect did not return an immutable image ID')
        return info['Id']
    if kind == 'trino':
        info = trino_fixture.Docker().inspect('image', rest[0], absent_ok=True)
        if not info:
            raise FileNotFoundError('selected Trino image is absent locally')
        trino_run.image_command(info)
        if not re.fullmatch(r'sha256:[0-9a-f]{64}', info.get('Id', '')):
            raise Mismatch('Trino inspect did not return an immutable image ID')
        return info['Id']
    return fixture(kind, rest[0] == 'exclusive', rest[1:])


if __name__ == '__main__':
    try:
        print(main(sys.argv[1:]))
    except Mismatch as error:
        print(error, file=sys.stderr)
        sys.exit(3)
    except trino_fixture.RuntimeFailure as error:
        print(error.code, file=sys.stderr)
        sys.exit(4 if error.code.startswith(('Docker', 'TrinoOperation')) else 2)
    except (KeyError, ValueError, OSError, RuntimeError, subprocess.CalledProcessError) as error:
        print(f'Cannot read {sys.argv[1]} inputs ({type(error).__name__})', file=sys.stderr)
        sys.exit(2)
