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

"""Curate a warm development build and seal only a verified, isolated replay."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib

if __name__ == '__main__':
    # The privileged helper passes its installed module, never the checkout.
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from aliyun_ci.instance import dev_build, dev_registry
from aliyun_ci.instance.dev_snapshot_files import Selection, empty_disk
from aliyun_ci.instance.dev_snapshot_inputs import CHECKOUT, git_size, inputs, prepare_git

TARGET = CHECKOUT / 'target'
INCREMENTAL = Path('debug/incremental')
BUILD = Path('debug/build')
COMPILER = '.novarocks-compiler.json'
MANIFEST = 'build-manifest.json'
MARKER = 'build-marker.json'


def _directories(root):
    if root.exists():
        for package in root.iterdir():
            if package.is_dir() and not package.is_symlink():
                for group in package.iterdir():
                    if group.is_dir() and not group.is_symlink():
                        yield group


def existing_outputs(paths):
    """Even an unclaimed stale out/ predating a script run is not a clean input."""
    target = Path(paths['target'])
    return sorted(str(p.relative_to(target)) for p in _directories(target / BUILD))


def _generated_digest(group):
    files = Selection({'group': group})
    files.add('group', recursive=True)
    return dev_build.digest(files.manifest())


def capture_generated(paths, before):
    target = Path(paths['target'])
    previous = set(before)
    result = {}
    for group in _directories(target / BUILD):
        rel = str(group.relative_to(target))
        if rel not in previous and (group / 'run').is_dir():
            result[rel] = _generated_digest(group)
    return result


def _paths(record):
    fields = record['compatibility']['fields']
    paths = fields['layout']
    tools = fields['tools']
    if (tools['rust_version'] != '1.100.1' or not tools['cargo'].startswith('cargo 1.100.1 ')
            or tools['target'] != tools['host'] or paths != dev_build.layout(paths['home'])
            or dev_build.digest(fields) != record['compatibility']['key']
            or record['build']['argv'] != dev_build.first_command(paths)):
        raise ValueError('unsupported Cargo snapshot layout, version or command')
    return paths


def _developer(record):
    if (os.geteuid() == 0 or os.geteuid() != record['owner']['uid']
            or os.getegid() != record['owner']['gid']):
        raise ValueError('snapshot files require their ordinary build account')
    return _paths(record)


def _messages(path):
    artifacts, scripts = [], {}
    last = None
    with path.open() as data:
        for line in data:
            last = json.loads(line)
            if last['reason'] == 'compiler-artifact':
                artifacts.append(last)
            elif last['reason'] == 'build-script-executed':
                scripts[last['out_dir']] = last['package_id']
    if not artifacts or last['reason'] != 'build-finished' or last['success'] is not True:
        raise ValueError('incomplete Cargo snapshot replay')
    return artifacts, scripts


def _identity(event):
    return {key: event[key] for key in ('package_id', 'target', 'profile', 'features', 'filenames', 'executable')}


def _graph(artifacts, scripts):
    return dev_build.digest(dict(artifacts=sorted(dev_build.digest(_identity(x)) for x in artifacts), scripts=scripts))


def _unit(group, target):
    parts = group.relative_to(target / BUILD).parts
    if len(parts) != 2 or not re.fullmatch('[a-f0-9]{16}', parts[1]) or group.resolve(strict=True) != group:
        raise ValueError('unknown Cargo unit directory')
    return group.relative_to(target)


def _binary(event, target, output):
    # Cargo reports the public binary, not the underlying build unit. Bind both.
    name = event['target']['name']
    if (output != target / 'debug' / name or event['target']['kind'] != ['bin']
            or event['executable'] != str(output)):
        raise ValueError('unexpected promoted Cargo artifact')
    package = tomllib.loads(Path(event['manifest_path']).read_text())['package']['name']
    checksum = dev_build.sha256(output)
    matches = []
    for fp in (target / BUILD / package).glob('*/fingerprint/bin-' + name + '.json'):
        candidate = fp.parent.parent / 'out' / name.replace('-', '_')
        if (candidate.is_file() and json.loads(json.loads(fp.read_bytes())['features']) == event['features']
                and dev_build.sha256(candidate) == checksum):
            matches.append(candidate)
    if len(matches) != 1:
        raise ValueError('ambiguous promoted binary fingerprint')
    return matches[0]


def _artifact(files, event, target):
    outputs = [Path(path) for path in event['filenames']]
    if len(outputs) == 1 and outputs[0].parent == target / 'debug':
        public = outputs[0]
        outputs = [_binary(event, target, public)]
        for path in (public, public.with_suffix('.d')):
            files.add(TARGET / path.relative_to(target))
    group = outputs[0].parent.parent
    rel = _unit(group, target)
    if any(path.parent != group / 'out' for path in outputs):
        raise ValueError('unrecognized Cargo compiler outputs')
    fingerprints = list((group / 'fingerprint').glob('*.json'))
    dep_info = list((group / 'out').glob('*.d'))
    if len(fingerprints) != 1 or len(dep_info) != 1:
        raise ValueError('incomplete Cargo fingerprint or dep-info')
    fp = fingerprints[0]
    fields = json.loads(fp.read_bytes())
    if json.loads(fields['features']) != event['features'] or fields['compile_kind'] != 0:
        raise ValueError('inconsistent compiler fingerprint')
    names = [fp.name, fp.stem, 'dep-' + fp.stem, 'invoked.timestamp']
    if fp.with_name('output-' + fp.stem).exists():
        names.append('output-' + fp.stem)
    for name in names:
        files.add(TARGET / rel / 'fingerprint' / name)
    for path in [*outputs, *dep_info]:
        files.add(TARGET / path.relative_to(target))
    # Rustc's incremental object files have aliases in the ordinary output group.
    # Keep only aliases of actual selected work products, not stale loose objects.
    return dict(_identity(event), fresh=event['fresh'], directory=str(rel), deps=fields['deps'],
                fingerprint=fp.name, compile_kind=fields['compile_kind'])


def _script(files, target, out, package, trusted, repair, *, replayed):
    group = Path(out).parent
    rel = _unit(group, target)
    if Path(out).name != 'out':
        raise ValueError('unexpected Cargo build script output path')
    if not replayed and (str(rel) not in trusted or trusted[str(rel)] != _generated_digest(group)):
        repair[str(rel)] = 'unverified build script output'
        return
    required = {'out', 'run', 'fingerprint'}
    if {child.name for child in group.iterdir()} != required:
        raise ValueError('unrecognized build script group')
    run = group / 'run'
    if ({child.name for child in run.iterdir()} != {'invoked.timestamp', 'root-output', 'stdout', 'stderr'}
            or (run / 'root-output').read_text().strip() != out):
        raise ValueError('incomplete build script state')
    fp, = (group / 'fingerprint').glob('run-*.json')
    if not fp.with_suffix('').is_file():
        raise ValueError('missing build script completion fingerprint')
    files.add(TARGET / rel, recursive=True)
    return dict(package_id=package, directory=str(rel), out_dir=out,
                deps=json.loads(fp.read_bytes())['deps'], fingerprint=fp.name)


def _incremental(files, target, record):
    tools = record['compatibility']['fields']['tools']
    generation = dev_build.digest({k: tools[k] for k in ('rustc', 'cargo', 'host', 'target')})
    if record['compiler_generation'] != generation or json.loads((target / COMPILER).read_bytes()) != generation:
        raise ValueError('unknown incremental compiler generation')
    files.add(TARGET / COMPILER)
    root = target / INCREMENTAL
    excluded = []
    if not root.exists():
        return excluded
    required = {'dep-graph.bin', 'query-cache.bin', 'work-products.bin'}
    signature = tools['rustc'].splitlines()[0].removeprefix('rustc ').encode()
    header = b'RSIC\0\0' + bytes([len(signature)]) + signature
    for package in root.iterdir():
        if not package.is_dir() or package.is_symlink():
            raise ValueError('invalid shared incremental directory')
        for session in package.iterdir():
            if session.is_symlink():
                raise ValueError('symlink in shared incremental directory')
            if session.name.endswith('.lock') and session.is_file() and session.stat().st_size == 0:
                with session.open('rb') as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                continue
            match = re.fullmatch('(s-[a-z0-9]+-[a-z0-9]+)-([a-z0-9]+)', session.name)
            if not match or not session.is_dir():
                raise ValueError('unknown incremental session layout')
            if match[2] == 'working':
                excluded.append(str(session.relative_to(target)))
                continue
            lock = session.with_name(match[1] + '.lock')
            members = {p.name for p in session.iterdir()}
            if not lock.is_file() or not required <= members:
                raise ValueError('incomplete incremental session')
            for path in session.iterdir():
                if path.is_symlink() or not path.is_file():
                    raise ValueError('invalid incremental work product')
                if path.name in required:
                    with path.open('rb') as stream:
                        if stream.read(len(header)) != header or not stream.read(1):
                            raise ValueError('wrong or truncated incremental compiler data')
                elif path.name not in ('thin-lto-past-keys.bin', 'metadata.rmeta') and not re.fullmatch(
                        '[a-z0-9]+[.](o|pre-lto[.]bc|dwo)', path.name):
                    raise ValueError('unrecognized data in incremental session')
            for path in (lock, session):
                files.add(TARGET / path.relative_to(target), recursive=True)
    return excluded


def _select_build(files, record, artifacts, scripts, *, replayed=False):
    paths = _paths(record)
    target = Path(paths['target'])
    excluded = _incremental(files, target, record)
    products = {(s.st_dev, s.st_ino) for _, s in files.items.values() if s.st_nlink > 1}
    units = []
    for event in artifacts:
        unit = _artifact(files, event, target)
        for path in (target / unit['directory'] / 'out').glob('*.rcgu.o'):
            info = path.lstat()
            if (info.st_dev, info.st_ino) in products:
                files.add(TARGET / path.relative_to(target))
        units.append(unit)
    repair = {}
    trusted = record['build'].get('generated', {}) if record['owner']['kind'] == 'managed' else {}
    for out, package in scripts.items():
        unit = _script(files, target, out, package, trusted, repair, replayed=replayed)
        if unit:
            units.append(unit)
    selected = {unit['directory'] for unit in units} | repair.keys()
    inactive = [str(p.relative_to(target)) for p in _directories(target / BUILD)
                if str(p.relative_to(target)) not in selected]
    return dict(units=units, repair=repair, inactive_units=sorted(inactive), incomplete_sessions=excluded,
                incremental=files.usage(TARGET / INCREMENTAL))


def _source_roots(paths):
    home = Path(paths['home'])
    return {'tasks': home / '.novarocks-dev', 'cargo-git': home / '.cargo/git',
            'cargo-registry': home / '.cargo/registry'}


def _space(files, *, objects=0, generated=0, controls=0, temporary=0):
    usage = files.usage()
    fs = os.statvfs(files.roots['tasks'])
    reserved = fs.f_bfree - fs.f_bavail
    # Charge a block per inode for metadata/rounding, plus the observed fs reserve.
    overhead = fs.f_frsize * (usage['inodes'] + 2)
    payload = usage['allocated_bytes'] + objects + generated + controls + overhead

    def capacity(size):
        return (size * fs.f_blocks + (fs.f_blocks - reserved - 1)) // (fs.f_blocks - reserved)

    publication = capacity(payload)
    scratch = capacity(payload + temporary)
    return dict(**usage, required_bytes=scratch, publication_required_bytes=publication,
                scratch_required_bytes=scratch, temporary_bytes=temporary, publication_payload_bytes=payload,
                scratch_payload_bytes=payload + temporary, filesystem_bytes=publication - payload + overhead,
                git_object_bytes=objects, regenerated_bytes=generated)


def _candidate(record):
    paths = _developer(record)
    dev_build.verify_source(record)
    build = record['build']
    artifacts, scripts = _messages(Path(build['cargo_jsonl']))
    files = Selection(_source_roots(paths))
    metadata = Path(build['directory']) / 'cargo-metadata.json'
    packages = json.loads(metadata.read_bytes())['packages'] if metadata.is_file() else []
    repositories = inputs(files, record, artifacts, packages)
    report = _select_build(files, record, artifacts, scripts)
    omitted = Selection(files.roots)
    for name in report['repair']:
        omitted.add(TARGET / name, recursive=True)
    generated = omitted.usage()['allocated_bytes']
    # Allow a second copy of the selected build for simultaneous linking and
    # regeneration, and the pack being indexed while assembling the new checkout.
    objects = sum(git_size(repo) for repo, *_ in repositories)
    temporary = files.usage(TARGET)['allocated_bytes'] + generated + objects
    space = _space(files, generated=generated, objects=objects, temporary=temporary)
    plan = dict(record_sha256=dev_build.digest(record), graph=_graph(artifacts, scripts),
                repair=report['repair'], inactive_units=report['inactive_units'],
                incomplete_sessions=report['incomplete_sessions'], incremental=report['incremental'])
    return files, repositories, plan, space


def estimate(record):
    """Size isolated disks without writing the checkout or allocating a volume."""
    _, _, plan, space = _candidate(record)
    return dict(**space, incremental=plan['incremental'], repair_units=len(plan['repair']))


def stage(record, scratch):
    """Import only approved files onto the independently mounted scratch disk."""
    scratch = empty_disk(scratch)
    files, repositories, plan, space = _candidate(record)
    if shutil.disk_usage(scratch).free < space['scratch_payload_bytes']:
        raise ValueError('insufficient snapshot staging space')
    staged = files.copy(scratch, files.manifest())
    (scratch / 'tmp').mkdir(mode=0o700)
    incremental = scratch / TARGET / INCREMENTAL
    if incremental.exists():
        # Rustc garbage-collects old completed sessions during a repair. Preserve
        # the immutable work products on this disk only, never on the origin.
        shutil.copytree(incremental, scratch / CHECKOUT.parent / 'retained-incremental', copy_function=os.link)
    prepare_git(scratch, repositories)
    # Only these new Git metadata files are eligible, even if a build script writes
    # to the checkout. Neither reflog history nor source configuration is copied.
    git = Selection.disk(scratch)
    roots = [name if bare else name / '.git' for _, name, _, bare in repositories]
    for name in roots:
        git.add(name, recursive=True)
    plan['git_files'] = {path: item for path, item in git.manifest().items()
                         if any(Path(path).is_relative_to(name) for name in roots)}
    plan['estimate'] = space
    dev_build.write(scratch / 'stage.json', plan)
    dev_build.verify_source(record)
    return dict(**space, incremental=plan['incremental'], repair_units=len(plan['repair']),
                staged_bytes=staged.usage()['allocated_bytes'] + git.usage()['allocated_bytes'])


def _cargo(root, env, scratch, label, command):
    begin = time.monotonic()
    result = scratch / (label + '.jsonl')
    with result.open('xb') as out, (scratch / (label + '.stderr')).open('xb') as err:
        subprocess.run(command, env=env, cwd=root, stdout=out, stderr=err, check=True)
    return result, time.monotonic() - begin


def _scripts_mtime(scripts):
    return {out: (Path(out).parent / 'run/invoked.timestamp').stat().st_mtime_ns for out in scripts}


def _restore_sessions(record, paths):
    target = Path(paths['target'])
    retained = target.parent.parent / 'retained-incremental'
    if not retained.exists():
        return
    _incremental(Selection(_source_roots(paths)), target, record)
    for package in retained.iterdir():
        destination = target / INCREMENTAL / package.name
        destination.mkdir(parents=True, exist_ok=True)
        for path in package.iterdir():
            output = destination / path.name
            if output.exists():
                continue
            if path.is_dir():
                shutil.copytree(path, output, copy_function=os.link)
            else:
                os.link(path, output)


def _replay(record, scratch):
    """Run inside the private namespace after irrevocably dropping privileges."""
    paths = _developer(record)
    root = Path(paths['checkout'])
    plan = json.loads((scratch / 'stage.json').read_bytes())
    if plan['record_sha256'] != dev_build.digest(record):
        raise ValueError('staged source record does not match this replay')
    fields = record['compatibility']['fields']
    cargo = Path(paths['cargo_home'])
    dev_registry.install(cargo, fields['registry'])
    if dev_registry.identify(dev_registry.account_config(cargo)) != fields['registry']:
        raise ValueError('temporary Cargo home has a different registry')
    env = dev_build.environment(paths, record['jobs'], fields['build']['channel'])
    env.update(CARGO_NET_OFFLINE='true', TMPDIR=str(scratch / 'tmp'))
    Path(env['TMPDIR']).mkdir(mode=0o700, exist_ok=True)
    if (dev_build.tools(env) != fields['tools'] or dev_build.source_identity(root, env) != record['source']
            or not (root / '.git/logs/HEAD').stat().st_size):
        raise ValueError('staged Git or toolchain identity mismatch')
    metadata_cmd = ['cargo', 'metadata', '--format-version', '1', '--locked',
                    '--config', 'build.target-dir=' + json.dumps(paths['target'])]
    meta, metadata_time = _cargo(root, env, scratch, 'metadata', metadata_cmd)
    metadata = json.loads(meta.read_bytes())
    if metadata['target_directory'] != paths['target'] or not metadata['resolve']:
        raise ValueError('unexpected offline workspace resolution')
    build = record['build']
    repaired, repair_time = _cargo(root, env, scratch, 'repair', build['argv'])
    artifacts, scripts = _messages(repaired)
    if _graph(artifacts, scripts) != plan['graph'] or not any(a['fresh'] for a in artifacts):
        raise ValueError('replay changed the build graph or degraded to a cold compile')
    changed = [_identity(a) for a in artifacts if not a['fresh']]
    _restore_sessions(record, paths)
    executed = _scripts_mtime(scripts)
    verified, replay_time = _cargo(root, env, scratch, 'replay', build['argv'])
    artifacts, scripts = _messages(verified)
    if (_graph(artifacts, scripts) != plan['graph'] or not all(a['fresh'] for a in artifacts)
            or _scripts_mtime(scripts) != executed):
        raise ValueError('unexpected recompilation on the same-SHA replay')
    programs = {}
    for name, item in build['programs'].items():
        if name in ('novarocks', 'novarocks-sql-test', 'novarocks-system-tests'):
            info = json.loads(dev_build.output([item['path'], '--build-info'], cwd=root, env=env))
            if info['source_commit'] != record['source']['sha']:
                raise ValueError('replayed program reports the wrong source commit')
        programs[name] = dict(path=item['path'], sha256=dev_build.sha256(item['path']))
    if dev_build.source_identity(root, env) != record['source']:
        raise ValueError('replay changed the checkout')
    files = Selection(_source_roots(paths))
    inputs(files, record, artifacts, metadata['packages'])
    for name in plan['git_files']:
        files.add(name)
    selection = _select_build(files, record, artifacts, scripts, replayed=True)
    entries = files.manifest()
    if any(entries[name] != item for name, item in plan['git_files'].items()):
        raise ValueError('replay changed sealed Git metadata')
    durations = dict(metadata_seconds=metadata_time, repair_seconds=repair_time, replay_seconds=replay_time)
    evidence = dict(record_sha256=plan['record_sha256'], source_cargo_sha256=build['cargo_sha256'],
                    argv=build['argv'], metadata_argv=metadata_cmd, repair_sha256=dev_build.sha256(repaired),
                    replay_sha256=dev_build.sha256(verified), regenerated=plan['repair'], recompiled=changed,
                    inactive_units=plan['inactive_units'], incomplete_sessions=plan['incomplete_sessions'],
                    **durations)
    manifest = dict(schema=1, compatibility=record['compatibility'], source=record['source'], owner=record['owner'],
                    programs=programs, evidence=evidence, files=entries, units=selection['units'],
                    incremental=selection['incremental'])
    dev_build.write(scratch / MANIFEST, manifest)
    space = _space(files, controls=(scratch / MANIFEST).stat().st_size)
    return dict(**space, **durations, incremental=selection['incremental'], repair_units=len(plan['repair']),
                recompiled=len(changed), fresh=len(artifacts), manifest_sha256=dev_build.sha256(scratch / MANIFEST))


# Bind tools before covering HOME, then hide the original work mount itself.
# No root command comes from the checkout, receipt or Cargo messages.
_NAMESPACE = r'''
set -eu
home=$1
stage=$2
temp=$3
uid=$4
gid=$5
module=$6
mount -t tmpfs -o "mode=700,uid=$uid,gid=$gid,nodev,nosuid" tmpfs "$temp"
install -d -o "$uid" -g "$gid" "$temp/.cargo" "$temp/.cargo/bin" "$temp/.rustup" \
    "$temp/.cargo/registry" "$temp/.cargo/git" "$temp/.novarocks-dev"
for tool in .cargo/bin .rustup; do
    mount --bind "$home/$tool" "$temp/$tool"
    mount -o remount,bind,ro,nodev,nosuid "$temp/$tool"
done
mount --bind "$stage/tasks" "$temp/.novarocks-dev"
mount --bind "$stage/cargo-registry" "$temp/.cargo/registry"
mount --bind "$stage/cargo-git" "$temp/.cargo/git"
mount --rbind "$temp" "$home"
mount -t tmpfs -o ro,mode=000 tmpfs /srv/novarocks-dev
mount --bind "$stage/tmp" /tmp
mount --bind "$stage/tmp" /var/tmp
exec setpriv --reuid="$uid" --regid="$gid" --clear-groups --no-new-privs \
    /usr/bin/python3 -IB "$module" "$stage"
'''


def replay(record, scratch):
    """Only trusted mounts execute as root. The builder cannot access the live disk."""
    paths = _paths(record)
    account = pwd.getpwuid(record['owner']['uid'])
    home = Path(account.pw_dir)
    scratch = Path(scratch)
    if (os.geteuid() != 0 or account.pw_uid == 0 or account.pw_gid != record['owner']['gid']
            or home != Path('/home') / account.pw_name or paths != dev_build.layout(home)
            or not re.fullmatch('/mnt/novarocks-dev-[a-f0-9]{64}-scratch', str(scratch))
            or not scratch.is_mount() or scratch.stat().st_dev in (
                home.stat().st_dev, Path(paths['checkout']).stat().st_dev)):
        raise ValueError('untrusted snapshot namespace or developer account')
    for path in [home, home / '.cargo/bin', home / '.rustup', scratch / 'tmp', *Selection.disk(scratch).roots.values()]:
        if path.resolve(strict=True) != path or not path.is_dir():
            raise ValueError('redirected namespace binding')
    with tempfile.TemporaryDirectory(dir='/run') as temporary:
        args = ['unshare', '--mount', '--propagation', 'private', '--pid', '--fork', '--kill-child',
                '--mount-proc', '--net', '/bin/sh', '-ec', _NAMESPACE, 'build-replay', str(home), str(scratch),
                temporary, str(account.pw_uid), str(account.pw_gid), str(Path(__file__).resolve())]
        output = subprocess.check_output(args, cwd='/', env={'PATH': '/usr/sbin:/usr/bin:/sbin:/bin'},
                                         input=json.dumps(record), text=True)
    return json.loads(output)


def seal(record, scratch, publication, *, request_id, disk_id):
    """Only manifest members can reach a never-used publication volume."""
    _developer(record)
    dev_build.verify_source(record)
    scratch, publication = Path(scratch), empty_disk(publication)
    manifest = json.loads((scratch / MANIFEST).read_bytes())
    if (manifest['evidence']['record_sha256'] != dev_build.digest(record)
            or manifest['compatibility'] != record['compatibility'] or manifest['source'] != record['source']):
        raise ValueError('snapshot was not replayed for the requested source')
    selected = Selection.disk(scratch)
    for name in manifest['files']:
        selected.add(name)
    if selected.manifest() != manifest['files']:
        raise ValueError('replayed files changed before sealing')
    usage = _space(selected, controls=(scratch / MANIFEST).stat().st_size)
    if shutil.disk_usage(publication).free < usage['publication_payload_bytes']:
        raise ValueError('insufficient publication volume space')
    copied = selected.copy(publication, manifest['files'])
    dev_build.write(publication / MANIFEST, manifest)
    marker = dict(schema=1, request_id=request_id, disk_id=disk_id, key=record['compatibility']['key'],
                  manifest_sha256=dev_build.sha256(publication / MANIFEST))
    dev_build.write(publication / MARKER, marker)
    return dict(**marker, **copied.usage(), incremental=copied.usage(TARGET / INCREMENTAL))


def verify(root, *, manifest_sha256, key, disk_id, request_id=None):
    """Read back the entire trial filesystem, including hard links and attributes."""
    root = Path(root)
    files = Selection.disk(root)
    if (root.resolve(strict=True) != root or
            {p.name for p in root.iterdir()} - {MANIFEST, MARKER, 'lost+found', *files.roots}
            or any((root / name).is_symlink() for name in (MANIFEST, MARKER, 'lost+found'))):
        raise ValueError('unexpected snapshot root contents')
    marker = json.loads((root / MARKER).read_bytes())
    if (marker != dict(schema=1, request_id=request_id if request_id is not None else marker['request_id'],
                       disk_id=disk_id, key=key, manifest_sha256=manifest_sha256)
            or dev_build.sha256(root / MANIFEST) != manifest_sha256):
        raise ValueError('snapshot marker or manifest digest mismatch')
    manifest = json.loads((root / MANIFEST).read_bytes())
    binding = manifest['compatibility']
    if manifest['schema'] != 1 or binding['key'] != key or dev_build.digest(binding['fields']) != key:
        raise ValueError('snapshot compatibility mismatch')
    for name in files.roots:
        files.add(name, recursive=True)
    if files.manifest(closed=True) != manifest['files']:
        raise ValueError('snapshot contents differ from the verified replay')
    return dict(**marker, **files.usage(), incremental=files.usage(TARGET / INCREMENTAL))


if __name__ == '__main__':
    print(json.dumps(_replay(json.load(sys.stdin), Path(sys.argv[1]))))
