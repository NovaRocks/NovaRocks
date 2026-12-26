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

"""Identify a completed workspace build separately from its tests and credentials."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import uuid

RECEIPT = 'artifacts.json'
COMMAND = ['cargo', 'build', '--workspace', '--profile', 'dev', '--locked',
           '--target-dir', 'target', '--tests', '--bins', '--message-format=json']
DISK = Path('/etc/novarocks-dev/storage.json')


def reservation(uid):
    return Path('/run') / ('novarocks-dev-publishing-' + str(uid) + '.json')


@contextmanager
def workspace(home, *, publishing=False):
    # The home inode remains on the system volume, including during work disk unmount.
    descriptor = os.open(home, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not publishing and reservation(os.fstat(descriptor).st_uid).exists():
            raise ValueError('a snapshot operation owns the development workspace')
        yield
    finally:
        os.close(descriptor)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     allow_nan=False).encode()).hexdigest()


def sha256(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as out:
        json.dump(value, out, sort_keys=True)
        out.write('\n')
        out.flush()
        os.fsync(out.fileno())
    os.replace(out.name, path)


def layout(home, checkout=None):
    home = Path(home)
    root = Path(checkout) if checkout else home / '.novarocks-dev/build/checkout'
    if not home.is_absolute() or not root.is_relative_to(home) or '..' in root.parts or root == home:
        raise ValueError('unsupported build layout')
    return dict(home=str(home), checkout=str(root), target=str(root / 'target'),
                cargo_home=str(home / '.cargo'), rustup_home=str(home / '.rustup'))


def environment(paths, jobs, channel):
    """Developer build subprocesses never inherit the fixture or login environment."""
    if not str(jobs).isdigit() or int(jobs) <= 0 or not channel:
        raise ValueError('missing build job count or toolchain')
    return dict(HOME=paths['home'], CARGO_HOME=paths['cargo_home'], RUSTUP_HOME=paths['rustup_home'],
                PATH=paths['cargo_home'] + '/bin:/usr/local/bin:/usr/bin:/bin',
                CARGO_BUILD_JOBS=str(jobs), RUSTUP_TOOLCHAIN=channel, LANG='C.UTF-8',
                PYTHONDONTWRITEBYTECODE='1', GIT_TERMINAL_PROMPT='0')


def output(args, *, cwd=None, env=None):
    return subprocess.check_output(args, cwd=cwd, env=env, text=True).strip()


def tools(env):
    def read(*args):
        return output(args, env=env)
    verbose = read('rustc', '-vV')
    host, = [s[6:] for s in verbose.splitlines() if s.startswith('host: ')]
    release, = [s[9:] for s in verbose.splitlines() if s.startswith('release: ')]
    native = {name: read(name, '--version').splitlines()[0] for name in (
        'cc', 'c++', 'ld', 'clang', 'cmake', 'ninja', 'pkg-config', 'protoc')}
    native.update(openssl=read('pkg-config', '--modversion', 'openssl'), libc=read('getconf', 'GNU_LIBC_VERSION'),
                  linker=read('cc', '-print-prog-name=ld'), libclang=read(
                      'dpkg-query', '-W', '-f=${Version}', 'libclang-dev'))
    return dict(rustc=verbose, rust_version=release, cargo=read('cargo', '-Vv'),
                host=host, target=host, native=native)


def settings(read):
    channel = tomllib.loads(read('rust-toolchain.toml'))['toolchain']['channel']
    profile = tomllib.loads(read('Cargo.toml'))['profile']['dev']
    if type(profile.get('incremental')) is not bool:
        raise ValueError('build must explicitly select incremental mode')
    return dict(channel=channel, profile=profile, command=COMMAND)


def compatibility(paths, toolset, build, registry):
    if (toolset['rust_version'] != build['channel'] or not toolset['native']['linker']
            or not all(toolset[k] for k in ('rustc', 'cargo', 'host', 'target'))
            or not all(toolset['native'].values())):
        raise ValueError('candidate and proven image build tools do not match')
    fields = dict(schema=1, layout=paths, tools=toolset, build=build, registry=registry)
    return dict(key=digest(fields), fields=fields)


def candidate(repo, sha, image, home, registry):
    def read(name):
        return output(['git', 'show', sha + ':' + name], cwd=repo)
    if output(['git', 'ls-tree', '-r', '--name-only', sha, '--', '.cargo/config', '.cargo/config.toml'], cwd=repo):
        raise ValueError('cannot derive build settings for a candidate with local Cargo overrides')
    if image.get('home') != home or not image.get('build_tools'):
        raise ValueError('snapshot selection requires image build tool evidence')
    return compatibility(layout(home), image['build_tools'], settings(read), registry)


def source_identity(root, env):
    git = ['git', '--no-optional-locks', '-C', str(root)]
    if output([*git, 'status', '--porcelain', '--untracked-files=no'], env=env):
        raise ValueError('tracked changes invalidate build publication')
    sha, tree = output([*git, 'rev-parse', 'HEAD', 'HEAD^{tree}'], env=env).splitlines()
    return dict(sha=sha, tree=tree)


def first_command(paths):
    return [paths['target'] if arg == 'target' else arg for arg in COMMAND]


def verify_receipt(directory, paths, identity, env):
    root = Path(paths['checkout'])
    command = json.loads((directory / (RECEIPT + '.cargo.command.json')).read_bytes())
    if command != {'argv': first_command(paths), 'cwd': str(root)}:
        raise ValueError('not the bound workspace compilation')
    if (directory / (RECEIPT + '.cargo.exit')).read_text().strip() != '0':
        raise ValueError('first Cargo build did not succeed')
    messages = directory / (RECEIPT + '.cargo.jsonl')
    count = 0
    last = None
    with messages.open() as stream:
        for line in stream:
            last = json.loads(line)
            if last.get('reason') == 'compiler-artifact':
                count += 1
    if not count or not last or last.get('reason') != 'build-finished' or last.get('success') is not True:
        raise ValueError('incomplete Cargo build evidence')
    programs = json.loads((directory / RECEIPT).read_bytes())['programs']
    if not {'novarocks', 'novarocks-sql-test'} <= programs.keys():
        raise ValueError('workspace build program bindings missing')
    bound = {}
    for name, item in programs.items():
        path = Path(item['path'])
        if path != root / 'target/debug' / name or path.resolve(strict=True) != path or Path(name).name != name:
            raise ValueError('program outside the original target')
        if name in ('novarocks', 'novarocks-sql-test', 'novarocks-system-tests'):
            info = json.loads(output([path, '--build-info'], cwd=root, env=env))
            if info['source_commit'] != identity['sha']:
                raise ValueError('program belongs to another source commit')
        bound[name] = dict(path=str(path), sha256=sha256(path))
    return dict(directory=str(directory), argv=command['argv'], programs=bound,
                cargo_jsonl=str(messages), cargo_sha256=sha256(messages), units=count, exit_code=0)


def isolate_generation(paths, toolset):
    """Retain previous compiler generations outside the live incremental root."""
    target = Path(paths['target'])
    target.mkdir(exist_ok=True)
    state = target / '.novarocks-compiler.json'
    generation = digest({k: toolset[k] for k in ('rustc', 'cargo', 'host', 'target')})
    prior = json.loads(state.read_bytes()) if state.exists() else None
    incremental = target / 'debug/incremental'
    if prior != generation and incremental.exists():
        if incremental.is_symlink() or incremental.resolve() != incremental:
            raise ValueError('redirected compiler incremental directory')
        saved = target / 'saved-incremental'
        saved.mkdir(exist_ok=True)
        incremental.rename(saved / (uuid.uuid4().hex + '-' + (digest(prior) if prior else 'unknown')))
    if prior != generation:
        write(state, generation)
    return generation


def prepare(root, home, jobs):
    from aliyun_ci.instance import dev_registry
    from aliyun_ci.instance.dev_snapshot_cache import existing_outputs
    paths = layout(home, root)
    if root.resolve(strict=True) != root:
        raise ValueError('build checkout is redirected')
    build = settings(lambda name: (root / name).read_text())
    env = environment(paths, jobs, build['channel'])
    for base in (root, *root.parents, Path(paths['cargo_home'])):
        cargo = base if base == Path(paths['cargo_home']) else base / '.cargo'
        for name in ('config', 'config.toml'):
            config = cargo / name
            if config.exists():
                # The pinned regional registry substitution changes fetch URLs only.
                values = tomllib.loads(config.read_text())
                if set(values) != {'source'} or cargo != Path(paths['cargo_home']):
                    raise ValueError('unverified Cargo build configuration')
    toolset = tools(env)
    registry = dev_registry.identify(dev_registry.account_config(Path(paths['cargo_home'])))
    key = compatibility(paths, toolset, build, registry)
    generation = isolate_generation(paths, toolset)
    return env, key, generation, existing_outputs(paths)


def finish(directory, record_path, owner, identity, binding, generation, env, before):
    from aliyun_ci.instance.dev_snapshot_cache import capture_generated
    paths = binding['fields']['layout']
    root = Path(paths['checkout'])
    if source_identity(root, env) != identity:
        raise ValueError('build checkout changed')
    receipt = verify_receipt(directory, paths, identity, env)
    receipt['generated'] = capture_generated(paths, before)
    record = dict(schema=1, owner=owner, source=identity, compatibility=binding,
                  compiler_generation=generation, jobs=int(env['CARGO_BUILD_JOBS']), build=receipt)
    write(record_path, record)
    write(root / 'target/.novarocks-build.json', dict(record_sha256=digest(record)))
    return record


def verify_source(record):
    from aliyun_ci.instance import dev_registry
    fields = record['compatibility']['fields']
    paths = fields['layout']
    root = Path(paths['checkout'])
    env = environment(paths, record['jobs'], fields['build']['channel'])
    latest = json.loads((root / 'target/.novarocks-build.json').read_bytes())
    if latest != dict(record_sha256=digest(record)) or source_identity(root, env) != record['source']:
        raise ValueError('original build has been superseded')
    registry = dev_registry.identify(dev_registry.account_config(Path(paths['cargo_home'])))
    if registry not in dev_registry.CHOICES:
        raise ValueError('snapshot publication requires a reproducible public Cargo source')
    binding = compatibility(paths, tools(env), settings(lambda name: (root / name).read_text()), registry)
    original = {k:v for k, v in record['build'].items() if k != 'generated'}
    if (record['compatibility'] != binding or original != verify_receipt(
            Path(record['build']['directory']), paths, record['source'], env)):
        raise ValueError('build or compiler evidence changed')
    return env


def manual(args):
    root, home = args.checkout.resolve(strict=True), Path.home()
    if os.geteuid() == 0 or root != args.checkout or args.output.is_relative_to(root):
        raise ValueError('manual build needs an ordinary account and separate evidence directory')
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    with workspace(home):
        env, binding, generation, before = prepare(root, home, args.jobs)
        identity = source_identity(root, env)
        owner = dict(kind='manual', instance_id=args.instance_id, disk_id=args.disk_id,
                     uid=os.geteuid(), gid=os.getegid())
        subprocess.run([root / 'tools/ci/dev-test.sh', 'prepare', args.output / RECEIPT],
                       cwd=root, env=env, check=True)
        finish(args.output, args.output / 'build.json', owner, identity, binding, generation, env, before)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest='action', required=True)
    modes.add_parser('tools')
    run = modes.add_parser('manual')
    run.add_argument('--checkout', type=Path, required=True)
    run.add_argument('--output', type=Path, required=True)
    run.add_argument('--instance-id', required=True)
    run.add_argument('--disk-id', required=True)
    run.add_argument('--jobs', type=int, required=True)
    options = parser.parse_args()
    if options.action == 'tools':
        print(json.dumps(tools(os.environ)))
    else:
        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
        manual(options)
