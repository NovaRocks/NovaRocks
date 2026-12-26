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

"""Select Git and locked dependency inputs for an offline Cargo replay."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tarfile
import tomllib

from .. import source_bundle
from . import dev_build

CHECKOUT = Path('tasks/build/checkout')
REGISTRY = Path('cargo-registry')
GIT = Path('cargo-git')


def _tracked(files, name, sha):
    repo = files.roots[name.parts[0]].joinpath(*name.parts[1:])
    if source_bundle._identity(repo)[0] != sha:
        raise ValueError('Git dependency checkout changed')
    for member in source_bundle._members(repo, sha):
        path = name / member['path']
        files.add(path)
        src, info = files.items[path]
        if stat.S_ISLNK(info.st_mode):
            checksum = hashlib.sha256(os.readlink(src).encode()).hexdigest()
            mode = '120000'
        else:
            checksum = dev_build.sha256(src)
            mode = '100755' if info.st_mode & stat.S_IXUSR else '100644'
        if checksum != member['sha256'] or mode != member['mode']:
            raise ValueError(f'tracked file differs from its Git object: {name}')
    return repo


def git_size(repo):
    sizes = source_bundle._git(repo, 'count-objects', '-v').decode().splitlines()
    return 1024 * sum(int(line.split(': ')[1]) for line in sizes if line.startswith(('size:', 'size-pack:')))


def prepare_git(scratch, repositories):
    """Transfer reachable objects only, then create a new index and HEAD reflog."""
    env = dict(PATH='/usr/bin:/bin', GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
               GIT_NO_REPLACE_OBJECTS='1', GIT_AUTHOR_NAME='Developer', GIT_COMMITTER_NAME='Developer',
               GIT_COMMITTER_EMAIL='dev@localhost', GIT_AUTHOR_EMAIL='dev@localhost',
               TMPDIR=str(scratch), GIT_TERMINAL_PROMPT='0')
    for src, name, sha, bare in repositories:
        repo = scratch / name
        repo.mkdir(parents=True, exist_ok=True)
        git = ['git', '-C', str(repo)]
        subprocess.run([*git, 'init', '--quiet', '--template=', *(['--bare'] if bare else [])], env=env, check=True)
        with subprocess.Popen(['git', '-C', src, 'pack-objects', '--revs', '--stdout'],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env) as pack:
            pack.stdin.write((sha + '\n').encode())
            pack.stdin.close()
            try:
                subprocess.run([*git, 'index-pack', '--stdin'], stdin=pack.stdout, env=env, check=True,
                               stdout=subprocess.DEVNULL)
            finally:
                pack.stdout.close()
            if pack.wait() != 0:
                raise ValueError('could not pack the selected Git revision')
        if not bare:
            subprocess.run([*git, 'update-ref', '--no-deref', '--create-reflog', '-m', 'checkout', 'HEAD', sha],
                           env=env, check=True)
            subprocess.run([*git, 'read-tree', sha], env=env, check=True)
            subprocess.run([*git, 'update-index', '--refresh'], env=env, check=True)
            if not (repo / '.git/logs/HEAD').stat().st_size or source_bundle._identity(repo)[0] != sha:
                raise ValueError('Git staging did not establish the original detached checkout')


def _registry_package(files, package, index):
    registry = files.roots[str(REGISTRY)]
    crate = package['name'] + '-' + package['version']
    name = package['name'].lower()
    if len(name) <= 2:
        prefix = str(len(name))
    elif len(name) == 3:
        prefix = '3/' + name[0]
    else:
        prefix = name[:2] + '/' + name[2:4]
    for path in ('config.json', '.cache/' + prefix + '/' + name):
        files.add(REGISTRY / 'index' / index / path)
    archive = Path('cache') / index / (crate + '.crate')
    files.add(REGISTRY / archive)
    if dev_build.sha256(registry / archive) != package['checksum']:
        raise ValueError(f'locked registry checksum mismatch: {crate}')
    extracted = Path('src') / index / crate
    if not (registry / extracted).exists():
        return
    # The archive determines the source members. A prior build may have left
    # credentials, logs or unrelated generated files under the unpacked directory.
    files.add(REGISTRY / extracted / '.cargo-ok')
    if json.loads((registry / extracted / '.cargo-ok').read_bytes()) != {'v': 1}:
        raise ValueError('incomplete Cargo registry extraction')
    with tarfile.open(registry / archive, 'r|gz') as stream:
        for entry in stream:
            path = extracted / Path(entry.name).relative_to(crate)
            if entry.isdir():
                continue
            files.add(REGISTRY / path)
            src, info = files.items[REGISTRY / path]
            if (not entry.isfile() or not stat.S_ISREG(info.st_mode)
                    or hashlib.file_digest(stream.extractfile(entry), 'sha256').hexdigest() != dev_build.sha256(src)):
                raise ValueError(f'unverified registry source: {path}')


def inputs(files, record, artifacts, metadata):
    """Gather inputs without running Cargo or refreshing an index on the source."""
    root = _tracked(files, CHECKOUT, record['source']['sha'])
    repositories = [(root, CHECKOUT, record['source']['sha'], False)]
    for name in (REGISTRY, GIT):
        files.add(name)
    home = Path(record['compatibility']['fields']['layout']['cargo_home'])
    indexes = set()
    git_checkouts = {}
    for item in [*artifacts, *metadata]:
        path = Path(item['manifest_path'])
        if path.is_relative_to(home / 'registry/src'):
            indexes.add(path.relative_to(home / 'registry/src').parts[0])
        elif path.is_relative_to(home / 'git/checkouts'):
            package, revision, *_ = path.relative_to(home / 'git/checkouts').parts
            sha = item.get('source') or item.get('package_id')
            if sha.startswith('git+'):
                git_checkouts[package, revision] = sha
    if len(indexes) > 1:
        raise ValueError('unsupported mixture of Cargo registries')
    packages = tomllib.loads((root / 'Cargo.lock').read_text())['package']
    locked = {package.get('source') for package in packages}
    required = {(p['name'], p['version'], p['source']) for p in metadata}
    for package in packages:
        source = package.get('source', '')
        if not source.startswith('registry+'):
            continue
        if metadata and (package['name'], package['version'], source) not in required:
            continue
        if source != 'registry+https://github.com/rust-lang/crates.io-index' or not indexes:
            raise ValueError('cannot identify locked registry inputs')
        _registry_package(files, package, next(iter(indexes)))
    for (package, revision), source in git_checkouts.items():
        matches = [s for s in locked if s and s.startswith('git+') and s.rpartition('#')[2].startswith(revision)
                   and source.split('#')[0] == s.split('#')[0]]
        if len(matches) != 1 or not re.fullmatch('[a-f0-9]{40}', matches[0].rpartition('#')[2]):
            raise ValueError('ambiguous Cargo Git revision')
        sha = matches[0].rpartition('#')[2]
        work = GIT / 'checkouts' / package / revision
        src = _tracked(files, work, sha)
        files.add(work / '.cargo-ok')
        repositories.extend(((src, GIT / 'db' / package, sha, True), (src, work, sha, False)))
    return repositories
