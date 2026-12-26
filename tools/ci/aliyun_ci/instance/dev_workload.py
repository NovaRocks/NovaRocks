# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

"""Run one exact source round as the development account on an Ubuntu guest."""
from __future__ import annotations

import getpass
import grp
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import shlex
import shutil
import subprocess
import tomllib
import uuid

from aliyun_ci import source_bundle
from aliyun_ci.instance import dev_build


SUITE = 'iceberg-rest-object-store'
CASE = 'object_store_read_write_delete'
PROFILE = 'tools/dev/profiles/aliyun-ubuntu24-amd64.json'
ROLE_ETC = {'coordinator': 'NOVAROCKS_COORDINATOR_ETC_DIR', 'worker0': 'NOVAROCKS_WORKER_ETC_DIR',
            'worker1': 'NOVAROCKS_WORKER1_ETC_DIR', 'worker2': 'NOVAROCKS_WORKER2_ETC_DIR'}
STORAGE_PROTOCOL = 's3.storage-protocol'


def write_json(path, value):
    temporary = path.with_name('.' + path.name + '.' + uuid.uuid4().hex)
    with temporary.open('x', encoding='utf-8') as out:
        json.dump(value, out, sort_keys=True)
        out.write('\n')
        out.flush()
        os.fsync(out.fileno())
    os.replace(temporary, path)


def read_json(path):
    return json.loads(path.read_bytes())


def selected_properties(path, keys, *, separator='='):
    selected = {}
    for line in path.read_text().splitlines():
        key, _, value = line.partition(separator)
        if key in keys:
            if key in selected:
                raise ValueError(f'duplicate fixture property {key} in {path}')
            selected[key] = value
    return selected


def fixture_transport_facts(publication, environment, desired, runner):
    region = desired['region']
    oss_host = f'oss-{region}-internal.aliyuncs.com'
    s3_host = f's3.{oss_host}'
    native, compatible = f'https://{oss_host}', f'https://{s3_host}'
    if environment.get('AWS_S3_ENDPOINT') != compatible:
        raise ValueError(f'fixture S3 endpoint must be {compatible}')

    if environment.get('NOVAROCKS_SPARK_S3_ENDPOINT') != compatible:
        raise ValueError('Spark S3 endpoint differs from the task')
    expected_runner = {'oss_endpoint': compatible, 'oss_native_endpoint': native,
                       'oss_region': region, 'oss_path_style': 'false'}
    if any(runner.get(key) != value for key, value in expected_runner.items()):
        raise ValueError('SQL runner storage configuration differs from the fixture deployment')

    endpoints = {'s3.endpoint': native, 's3.region': region, 's3.path-style-access': 'false', 'fs.s3.enabled': 'true',
                 'iceberg.catalog.type': 'rest'}
    transport_keys = set(endpoints) | {STORAGE_PROTOCOL}
    catalogs = ['ice_rest', 'ice_rest_mv']
    role_facts = {}
    for role, variable in ROLE_ETC.items():
        root = publication / 'roles' / role
        if Path(environment[variable]).resolve(strict=True) != root:
            raise ValueError(f'{role} is not bound to the current role publication')
        role_facts[role] = {}
        for catalog in catalogs:
            properties = selected_properties(root / 'catalog' / f'{catalog}.properties', transport_keys)
            extension = selected_properties(root / 'novarocks/catalog-extensions' / f'{catalog}.properties', transport_keys)
            if properties != endpoints or extension != {STORAGE_PROTOCOL: 'oss'}:
                raise ValueError(f'{role} {catalog} does not have the published native OSS binding')
            role_facts[role][catalog] = {**properties, **extension}

    spark = {'spark.sql.catalog.ice_rest.s3.endpoint': compatible, 'spark.sql.catalog.ice_rest.client.region': region,
             'spark.hadoop.fs.s3a.endpoint': compatible, 'spark.hadoop.fs.s3a.endpoint.region': region}
    if selected_properties(publication / 'spark-defaults.conf', set(spark), separator=' ') != spark:
        raise ValueError('effective Spark storage configuration differs from the compatible endpoint')
    compose_env = (publication / 'compose.env').resolve(strict=True)
    if (Path(environment['NOVA_ENV_COMPOSE_ENV']).resolve(strict=True) != compose_env
            or environment['NOVA_ENV_COMPOSE_PROJECT'] != 'nr-fixture-shared'
            or environment['NOVA_OSS_S3_ENDPOINT'] != compatible
            or environment['NOVA_OSS_REGION'] != region):
        raise ValueError('REST Compose binding differs from the task OSS configuration')
    return {'endpoint': s3_host, 'native_endpoint': oss_host, 'role_storage': role_facts}


def sql_verdict(path, sha, selected):
    """Evaluate original runner records independently of live timing."""
    records = [json.loads(line) for line in path.read_bytes().splitlines()]

    def single(kind):
        items = [r for r in records if r.get('kind') == kind]
        if len(items) != 1:
            raise ValueError(f'expected one SQL {kind} record, found {len(items)}')
        return items[0]

    run, case, suite, server, fixture, end = map(single, ('run', 'case', 'suite', 'server', 'fixture', 'end'))
    if selected != {CASE}:
        raise ValueError(f'unexpected OSS smoke selection: {sorted(selected)}')
    topology = run['topology']
    launches = server.get('role_launches', [])
    coordinators = [p for p in launches if p['role'] == 'coordinator']
    workers = [p for p in launches if p['role'].startswith('worker-')]
    pids = {p['pid'] for p in launches if p.get('pid', 0) > 0 and p.get('process_start_token')}
    checked = {r['step'] for r in case['oracle']['executed']
               if r['kind'] == 'result_set' and r['outcome'] == 'pass'}
    passed = (run['source'] == {'commit': sha, 'dirty': False} and run['mode'] == 'verify'
              and topology['cluster_mode'] == 'cross-process' and topology['cluster_size'] == 3
              and len(coordinators) == 1 and len(workers) == 3 and len(pids) == len(launches) == 4
              and suite['suite'] == case['suite'] == SUITE and case['case'] == CASE
              and case['status'] == 'pass' and {3, 5} <= checked and suite['inputs_stable'] is True
              and suite['executed_cases'] == [CASE] and end['completed'] is True
              and end['totals'] == {'pass': 1, 'fail': 0, 'not_run': 0})
    writers = (server['cleanup']['writer_exit_observed'] is True
               and server['cleanup']['residual_pids'] == [])
    cleaned = (writers and server['cleanup']['status'] == 'ok' and suite['cleanup']['status'] == 'ok'
               and fixture['shutdown']['status'] == 'ok' and not fixture['shutdown']['errors'])
    return {'sql': 'passed' if passed else 'failed', 'writers_exited': writers,
            'cleanup': 'passed' if cleaned else 'failed', 'runner_exit': end['exit_code']}


class Workload:
    def __init__(self, request, directory, event):
        self.request, self.directory, self.event = request, directory, event
        self.preparation = Path(request['preparation_root'])
        from .dev_privileged import verify_checkout
        self.checkout = verify_checkout(request, directory)
        self.writers_exited, self.cleanup = True, 'passed'
        self.sql = self.sdk_probe = 'not_run'
        self.env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1', GIT_TERMINAL_PROMPT='0')
        self.refresh_groups = False
        self.log = None

    def command(self, args, *, output=False, check=True, cwd=None, with_docker=False, build_env=None):
        if with_docker and self.refresh_groups:
            # Apply docker membership added after the cold worker began.
            args = ['sg', 'docker', '-c', shlex.join([str(a) for a in args])]
        result = subprocess.run(args, cwd=cwd or self.directory, env=self.env if build_env is None else build_env,
                                stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE if output else self.log, stderr=self.log, check=False)
        if check and result.returncode:
            raise RuntimeError(f'{Path(str(args[0])).name} exited with status {result.returncode}')
        return result

    def privileged(self, action):
        return ['sudo', '-n', '/usr/bin/python3', '-I',
                self.preparation / 'tools/ci/aliyun_ci/instance/dev_privileged.py', action,
                '--round-dir', self.directory]

    def prepare_source(self):
        system = platform.freedesktop_os_release()
        if (system['ID'], system['VERSION_ID'], platform.machine()) != ('ubuntu', '24.04', 'x86_64'):
            raise ValueError('guest requires Ubuntu 24.04 x86_64')
        write_json(self.directory / 'platform.json', {'id': system['ID'], 'version': system['VERSION_ID'],
                   'machine': platform.machine(), 'login': getpass.getuser(), 'home': str(Path.home())})
        if not shutil.which('git') and self.request['image_mode'] == 'cold':
            self.command(self.privileged('git'))
        manifest = read_json(self.directory / 'source.json')
        if (manifest['sha'], manifest['tree']) != (self.request['sha'], self.request['tree']):
            raise ValueError('source manifest is for another candidate')
        receipt = source_bundle.import_bundle(self.directory / 'source.bundle', manifest, self.checkout, reuse=True)
        write_json(self.directory / 'source-verified.json', receipt)
        self.event('source_ready', **receipt)

    def prepare_fixture(self):
        cfg = self.directory / 'object-store.json'
        write_json(cfg, self.request['object_store'])
        managed = 'checkout_layout' in self.request
        tools = self.preparation if managed else self.checkout
        install = tools / 'tools/dev/linux-env.sh'
        installed = self.directory.parent.parent / '.installed-fixture.json'
        binding = {k: self.request[k] for k in ('instance_id', 'preparation_sha', 'object_store')}
        if installed.exists() and read_json(installed) != binding:
            raise ValueError('existing host preparation belongs to a different instance or OSS scope')
        cold = self.request['image_mode'] == 'cold' and not installed.exists()
        self.event('fixture_start', action='prepare' if cold else 'activate')
        self.cleanup = 'unknown'
        install_args = self.privileged('prepare') if cold else [
            install, 'activate', '--user', getpass.getuser(), '--profile', tools / PROFILE,
            '--fixture', 'iceberg-rest', '--object-store-config', cfg, '--worktree', self.checkout,
            *(['--default-ci'] if managed else [])]
        host = json.loads(self.command(install_args, output=True).stdout)['host']
        pub = (self.checkout / 'docker/iceberg-rest/runtime/local').resolve(strict=True)
        # The runner consumes fixture secrets in its environment. Archive only the named public facts.
        output = self.command(['bash', '-ec', 'source "$1"; source "$2"; env -0', 'fixture-env',
                               Path.home() / '.config/novarocks/linux-env.sh', pub / 'env.sh'], output=True)
        self.env.update(os.fsdecode(entry).split('=', 1) for entry in output.stdout.split(b'\0') if entry)
        self.refresh_groups = grp.getgrnam('docker').gr_gid not in os.getgroups()
        desired = dict(self.request['object_store'])
        desired['root_prefix'] = desired['root_prefix'].rstrip('/') + '/'
        actual = read_json(Path(self.env['NOVA_ENV_OBJECT_STORE_CONFIG']))
        config = Path(self.env['NOVAROCKS_SQL_TEST_CONFIG']).resolve(strict=True)
        if config != pub / 'sql-test.toml':
            raise ValueError('SQL runner configuration is outside the generated fixture directory')
        with config.open('rb') as stream:
            runner = tomllib.load(stream)['env']
        sdk_host = f"oss-{desired['region']}-internal.aliyuncs.com"
        s3_host = f's3.{sdk_host}'
        if (actual != desired or runner['fixture_object_store_kind'] != 'aliyun-oss'
                or self.env.get('NOVA_ENV_OBJECT_STORE_KIND') != 'aliyun-oss'
                or self.env.get('NOVA_OSS_ROLE_NAME') != desired['role_name']):
            raise ValueError('generated fixture differs from the task OSS configuration')
        transport = fixture_transport_facts(pub, self.env, desired, runner)
        self.env['NO_PROXY'] = self.env['no_proxy'] = ','.join(filter(None, [
            self.env.get('NO_PROXY', ''), 'localhost', '127.0.0.1', '::1', sdk_host, s3_host,
            f"{desired['bucket']}.{sdk_host}", f"{desired['bucket']}.{s3_host}"]))
        facts = {'fixture_directory': str(pub), 'compose_project': self.env['NOVA_ENV_COMPOSE_PROJECT'],
                 'installer_sha': self.request['preparation_sha'] if cold or managed else self.request['sha'],
                 'object_store': actual, 'runner_config': str(config), **transport,
                 'preparation_sha': self.request['preparation_sha'], 'candidate_sha': self.request['sha'],
                 'sdk_python': self.env['NOVA_OSS_OPS_PYTHON'], 'cargo_build_jobs': self.env['CARGO_BUILD_JOBS'],
                 'worker_swap': host['swap']}
        write_json(self.directory / 'fixture.json', facts)
        if cold:
            write_json(installed, binding)
        self.cleanup = 'passed'
        self.event('fixture_ready', compose_project=facts['compose_project'])
        if self.request['qualify']:
            self.qualify_sdk(cfg, desired)

    def qualify_sdk(self, config, desired):
        python = self.env['NOVA_OSS_OPS_PYTHON']
        baked = read_json(Path('/opt/novarocks-dev/image.json'))
        if (baked['preparation_sha'] != self.request['preparation_sha'] or baked['sdk_python'] != python
                or baked['uid'] != os.geteuid() or baked['gid'] != os.getegid()
                or Path(baked['home']) != Path.home()):
            raise ValueError('active SDK or development account differs from the captured image')
        images = {}
        for name, reference in baked['images'].items():
            observed = self.command(['docker', 'image', 'inspect', reference['alias']], output=True, with_docker=True)
            image = json.loads(observed.stdout)[0]
            if image['Id'] != reference['id'] or (image['Os'], image['Architecture']) != ('linux', 'amd64'):
                raise ValueError(f'active image {name} differs from the captured development input')
            images[name] = image['Id']
        reuse = {'images': images, 'sdk_python': python, 'uid': os.geteuid(), 'gid': os.getegid(),
                 'home': str(Path.home())}
        if self.request.get('storage_layout') == 'system-tools':
            home = Path.home()
            docker_root = self.command(['docker', 'info', '--format', '{{.DockerRootDir}}'],
                                       output=True, with_docker=True).stdout.decode().strip()
            mounts = baked['mounts']
            tools = [home / '.rustup', home / '.cargo/bin', Path(python).parent,
                     Path(mounts['docker']['path']), Path(mounts['containerd']['path'])]
            work = [self.checkout, self.directory, home / '.cargo/registry', home / '.cargo/git']
            system_device = Path('/').stat().st_dev
            work_device = Path('/srv/novarocks-dev').stat().st_dev
            if (baked.get('storage_layout') != 'system-tools' or docker_root != mounts['docker']['path']
                    or system_device == work_device
                    or any(path.stat().st_dev != system_device for path in tools)
                    or any(path.stat().st_dev != work_device for path in work)):
                raise ValueError('worker tools or task paths are on an unexpected filesystem')
            reuse['storage_layout'] = 'system-tools'
        write_json(self.directory / 'image-reuse.json', reuse)
        version = self.command([python, '--version'], output=True).stdout.decode().strip()
        if not version.startswith('Python 3.12.'):
            raise ValueError('guest does not have the Ubuntu 24.04 OSS SDK ABI')
        pip = self.command([python, '-m', 'pip', 'check'], output=True)
        self.command([python, '-c', 'import oss2, alibabacloud_credentials'])
        uri = self.request['qualification_probe_uri']
        if not uri.startswith('s3://' + desired['bucket'] + '/' + desired['root_prefix'] + 'qualification/'):
            raise ValueError('qualification key is outside the original registered task prefix')
        receipt = {'uri': uri, 'python': version, 'pip_check': pip.stdout.decode().strip()}
        record = self.directory / 'sdk-probe.json'
        write_json(record, receipt)
        tool = [python, self.preparation / 'docker/iceberg-rest/oss_ops.py', '--config', config]

        def operation(name, *args):
            result = self.command([*tool, name, '--uri', uri, *args], output=True, check=False)
            receipt[name] = json.loads(result.stdout)
            write_json(record, receipt)
            if result.returncode or receipt[name].get('ok') is not True:
                raise ValueError(f'OSS qualification {name} failed')

        source, copied = (self.directory / name for name in ('probe.input', 'probe.output'))
        source.write_bytes(secrets.token_bytes(37))
        try:
            operation('put', '--input', source)
            operation('get', '--output', copied)
            if source.read_bytes() != copied.read_bytes():
                raise ValueError('OSS qualification returned different bytes')
            receipt['sha256'] = hashlib.sha256(copied.read_bytes()).hexdigest()
        finally:
            self.cleanup = 'unknown'
            operation('delete')
            operation('stat')
            if receipt['stat'].get('exists') is not False or receipt['stat'].get('status') != 404:
                raise ValueError('OSS qualification deletion is unconfirmed')
            self.cleanup = 'passed'
        self.sdk_probe = 'passed'

    def binary(self, name, receipt):
        verified = self.command(['python3', 'tools/ci/cargo-artifacts.py', 'verify', receipt, name],
                                cwd=self.checkout, output=True)
        path = Path(os.fsdecode(verified.stdout).strip()).resolve(strict=True)
        info = self.command([path, '--build-info'], output=True)
        filename = 'server-build-info.json' if name == 'novarocks' else 'runner-build-info.json'
        (self.directory / filename).write_bytes(info.stdout)
        if json.loads(info.stdout).get('source_commit') != self.request['sha']:
            raise ValueError(f'{name} was not built from the requested commit')
        return path

    def execute_regression(self):
        from .. import dev_regression as regression
        description = regression.check_request(self.request)
        entry = self.checkout / 'tools/ci/ecs-regression.sh'
        if entry.resolve(strict=True) != entry or not entry.is_file():
            raise ValueError('missing regular regression entry in verified checkout')
        run_input = self.directory / 'run-input.json'
        write_json(run_input, description)
        write_json(self.directory / 'object-store.json', self.request['object_store'])
        self.env['PATH'] = str(Path.home() / '.cargo/bin') + os.pathsep + self.env['PATH']
        self.event('regression_start', mode=description['mode'], input_sha256=self.request['input_sha256'])
        self.writers_exited, self.cleanup = False, 'unknown'
        proc = self.command(['bash', 'tools/ci/ecs-regression.sh', '--run-input', run_input,
                             '--round-dir', self.directory], cwd=self.checkout, check=False, with_docker=True)
        self.script_exit = proc.returncode
        native, cleanup = regression.read_receipts(self.directory)
        self.native = native
        self.cleanup_digest = regression.digest(cleanup)
        self.writers_exited, self.cleanup = cleanup['writers_exited'], cleanup['cleanup']
        return proc.returncode

    def prepare_build(self):
        """Bind the first prepare output before fixture-facing test execution."""
        owner = dict(self.request['build_owner'])
        volume = read_json(dev_build.DISK)
        if volume['uuid'] != owner['uuid'] or volume['format_state'] != 'formatted':
            raise ValueError('build record requires the original work volume')
        owner.update(kind='managed', disk_id=volume['disk_id'], uid=os.geteuid(), gid=os.getegid(),
                     **{k: self.request[k] for k in ('instance_id', 'task', 'attempt', 'round')})
        env, binding, generation, before = dev_build.prepare(self.checkout, Path.home(), self.env['CARGO_BUILD_JOBS'])
        expected = {k: self.request[k] for k in ('sha', 'tree')}
        prepared = self.directory
        if self.request['test'] == 'rust':
            prepared = self.checkout / 'target/nextest-prepared' / uuid.uuid4().hex
            command = ['python3', 'tools/ci/test-run.py', 'prepare', '--output', prepared]
        else:
            command = ['tools/ci/dev-test.sh', 'prepare', prepared / dev_build.RECEIPT]
        self.event('cargo_start')
        self.command(command, cwd=self.checkout, build_env=env)
        dev_build.finish(prepared, self.directory / 'build.json', owner, expected, binding, generation, env, before)
        return prepared

    def execute_prepared_rust(self, prepared, selection):
        selected = prepared / 'selection'
        cli = ['python3', 'tools/ci/test-run.py']
        self.command([*cli, 'select', '--output', selected, '--prepared', prepared, '--',
                      *(['-E', selection] if selection else [])], cwd=self.checkout, with_docker=True)
        self.env['NOVAROCKS_BIN'] = str(self.binary('novarocks', prepared / dev_build.RECEIPT))
        self.env['NOVAROCKS_WORKSPACE_ROOT'] = str(self.checkout)
        status = self.command([*cli, 'exec-argv', '--output', selected], cwd=self.checkout,
                              with_docker=True, check=False)
        if status.returncode or selection:
            return status.returncode
        return self.command(['tools/ci/dev-test.sh', 'doc'], cwd=self.checkout,
                            with_docker=True, check=False).returncode

    def execute(self):
        self.prepare_source()
        if self.request['test'] == 'regression':
            return self.execute_regression()
        self.prepare_fixture()
        prepared = self.prepare_build() if 'build_owner' in self.request else None
        test = self.checkout / 'tools/ci/dev-test.sh'
        if self.request['test'] == 'rust':
            selection = self.request.get('rust_filter')
            if prepared:
                return self.execute_prepared_rust(prepared, selection)
            self.command([test, 'test', *(['-E', selection] if selection else [])], cwd=self.checkout, with_docker=True)
            if not selection:
                self.command([test, 'doc'], cwd=self.checkout, with_docker=True)
            return
        receipt = self.directory / 'artifacts.json'
        if not prepared:
            self.event('cargo_start')
            self.command([test, 'prepare', receipt], cwd=self.checkout, with_docker=True)
        self.env['NOVAROCKS_BIN'] = str(self.binary('novarocks', receipt))
        runner = self.binary('novarocks-sql-test', receipt)
        self.event('binary_ready', source_commit=self.request['sha'])
        selectors = ['--suite', SUITE, '--include-explicit']
        declarations = self.command([runner, *selectors, '--list-declarations'],
                                    cwd=self.checkout, output=True)
        (self.directory / 'sql-declarations.json').write_bytes(declarations.stdout)
        source = json.loads(declarations.stdout)
        [suite] = source['suites']
        selected = {item['case'] for item in suite['cases']}
        if source['schema'] != 1 or suite['name'] != SUITE or selected != {CASE}:
            raise ValueError('native OSS smoke declarations differ from the required suite')
        help_text = self.command([runner, '--help'], output=True).stdout
        notify = []
        if b'--notify-verified-step' in help_text and b'--verified-step-output' in help_text:
            notify = ['--notify-verified-step', f'{SUITE}/{CASE}/3',
                      '--verified-step-output', self.directory / 'verified-steps.jsonl']
        path = self.directory / 'results.jsonl'
        self.sql, self.cleanup, self.writers_exited = 'unknown', 'unknown', False
        self.event('sql_start', milestone_supported=bool(notify))
        result = self.command([runner, '--config', self.env['NOVAROCKS_SQL_TEST_CONFIG'], *selectors,
                               '--mode', 'verify', '--cluster-mode', 'cross-process',
                               '--cluster-size', '3', '-j', '1', *notify, '--results-file', path,
                               '--failure-artifact-dir', self.directory / 'failures'],
                              cwd=self.checkout, check=False, with_docker=True)
        self.event('sql_exit', exit_code=result.returncode)
        verdict = sql_verdict(path, self.request['sha'], selected)
        self.sql, self.cleanup, self.writers_exited = verdict['sql'], verdict['cleanup'], verdict['writers_exited']
        if result.returncode or verdict['runner_exit'] != 0 or self.sql != 'passed' or self.cleanup != 'passed':
            raise RuntimeError(f'native SQL round failed, runner exit {result.returncode}')
