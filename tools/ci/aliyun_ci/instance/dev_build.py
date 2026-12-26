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

"""Bind native workspace builds to the verified checkout and development account."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import subprocess
import tomllib

RECEIPT = 'artifacts.json'
COMMAND = ['cargo', 'build', '--workspace', '--profile', 'dev', '--locked',
           '--target-dir', 'target', '--tests', '--bins', '--message-format=json']
DISK = Path('/etc/novarocks-dev/storage.json')


@contextmanager
def workspace(home):
    # The home inode remains on the system volume, including during work disk unmount.
    descriptor = os.open(home, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(descriptor)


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


def source_identity(root, env):
    git = ['git', '--no-optional-locks', '-C', str(root)]
    if output([*git, 'status', '--porcelain', '--untracked-files=no'], env=env):
        raise ValueError('tracked files changed during the build')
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
    for name, item in programs.items():
        path = Path(item['path'])
        if path != root / 'target/debug' / name or path.resolve(strict=True) != path or Path(name).name != name:
            raise ValueError('program outside the original target')
        if name in ('novarocks', 'novarocks-sql-test', 'novarocks-system-tests'):
            info = json.loads(output([path, '--build-info'], cwd=root, env=env))
            if info['source_commit'] != identity['sha']:
                raise ValueError('program belongs to another source commit')


def prepare(root, home, jobs):
    paths = layout(home, root)
    if root.resolve(strict=True) != root:
        raise ValueError('build checkout is redirected')
    channel = tomllib.loads((root / 'rust-toolchain.toml').read_text())['toolchain']['channel']
    env = environment(paths, jobs, channel)
    for base in (root, *root.parents, Path(paths['cargo_home'])):
        cargo = base if base == Path(paths['cargo_home']) else base / '.cargo'
        for name in ('config', 'config.toml'):
            config = cargo / name
            if config.exists():
                # The pinned regional registry substitution changes fetch URLs only.
                values = tomllib.loads(config.read_text())
                if set(values) != {'source'} or cargo != Path(paths['cargo_home']):
                    raise ValueError('unverified Cargo build configuration')
    if tools(env)['rust_version'] != channel:
        raise ValueError('Rust version differs from the candidate toolchain')
    return env


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['tools'])
    parser.parse_args()
    print(json.dumps(tools(os.environ)))
