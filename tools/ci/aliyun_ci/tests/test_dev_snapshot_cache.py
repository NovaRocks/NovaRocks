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

"""Exercise Cargo snapshot selection with real Git, rustc and offline Cargo."""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from aliyun_ci.instance import dev_build, dev_registry, dev_snapshot_cache as cache
from aliyun_ci.instance.dev_snapshot_files import Selection
from aliyun_ci.instance.dev_snapshot_inputs import _registry_package


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def state(root):
    return {p.relative_to(root): (p.lstat().st_mtime_ns, p.lstat().st_size,
                                  dev_build.sha256(p) if p.is_file() and not p.is_symlink() else None)
            for p in root.rglob('*')}


class SnapshotFiles(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name).resolve()
        self.files = Selection.disk(self.root)
        for name, path in self.files.roots.items():
            path.mkdir()
            self.files.add(name)
        self.output = self.root / 'output'
        self.output.mkdir()

    def test_mirror_cache_requires_the_locked_archive_and_checksum(self):
        index = 'mirrors.aliyun.com-example'
        registry = self.root / 'cargo-registry'
        write(registry / 'index' / index / 'config.json', '{}')
        write(registry / 'index' / index / '.cache/it/oa/itoa', 'index entry')
        package = dict(name='itoa', version='1.0.15', checksum='0' * 64)
        with self.assertRaises(FileNotFoundError):
            _registry_package(self.files, package, index)
        write(registry / 'cache' / index / 'itoa-1.0.15.crate', 'damaged')
        with self.assertRaisesRegex(ValueError, 'locked registry checksum mismatch'):
            _registry_package(self.files, package, index)

    def test_sparse_hardlinks_symlinks_and_nanosecond_times(self):
        src = self.root / 'tasks/sparse'
        with src.open('wb') as data:
            data.seek(32 * 1024 * 1024)
            data.write(b'block')
            data.truncate(64 * 1024 * 1024)
        src.chmod(0o750)
        os.utime(src, ns=(1700000000123456789,) * 2)
        os.link(src, self.root / 'tasks/same')
        (self.root / 'tasks/link').symlink_to('sparse')
        self.files.add('tasks', recursive=True)
        self.assertEqual(self.files.usage()['logical_bytes'], src.stat().st_size + len('sparse'))
        manifest = self.files.manifest()
        self.files.copy(self.output, manifest)
        replica = self.output / 'tasks/sparse'
        self.assertTrue(replica.samefile(self.output / 'tasks/same'))
        self.assertFalse(replica.samefile(src))
        self.assertLess(replica.stat().st_blocks * 512, src.stat().st_size)
        self.assertEqual(replica.stat().st_mtime_ns, src.stat().st_mtime_ns)
        self.assertEqual(os.readlink(self.output / 'tasks/link'), 'sparse')
        with self.assertRaisesRegex(ValueError, 'empty'):
            self.files.copy(self.output, manifest)

    def test_path_boundaries_and_unselected_hardlinks(self):
        src = self.root / 'tasks/file'
        write(src, 'data')
        os.link(src, self.root / 'private')
        self.files.add('tasks/file')
        with self.assertRaisesRegex(ValueError, 'external hard link'):
            self.files.manifest(closed=True)
        (self.root / 'tasks/escape').symlink_to('../private')
        self.files.add('tasks/escape')
        with self.assertRaisesRegex(ValueError, 'symlink'):
            self.files.manifest()
        with self.assertRaisesRegex(ValueError, 'redirected'):
            self.files.add('tasks/escape/data')
        with self.assertRaisesRegex(ValueError, 'invalid snapshot member'):
            self.files.add('tasks/../private')


class CargoSnapshot(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.base = Path(workspace.name).resolve()
        self.home = self.base / 'home'
        self.paths = dev_build.layout(self.home)
        self.repo = Path(self.paths['checkout'])
        self.target = self.repo / 'target'
        self.scratch = self.base / 'scratch'
        self.publication = self.base / 'publication'
        self.scratch.mkdir()
        self.publication.mkdir()
        for root in cache._source_roots(self.paths).values():
            root.mkdir(parents=True)
        cargo = shutil.which('cargo')
        if not cargo:
            self.skipTest('the pinned Rust toolchain is unavailable')
        self.env = dev_build.environment(self.paths, 2, '1.100.1')
        self.env.update(CARGO_NET_OFFLINE='true')
        (self.home / '.cargo/bin').symlink_to(Path(cargo).parent)
        (self.home / '.rustup').symlink_to(Path(os.environ.get('RUSTUP_HOME', Path.home() / '.rustup')))
        self.repo.mkdir(parents=True)
        self.git('init', '-q', '--template=')
        write(self.repo / 'Cargo.toml', '[workspace]\nmembers=["lib","bin"]\nresolver="3"\n'
              '[profile.dev]\nincremental=true\n')
        write(self.repo / 'rust-toolchain.toml', '[toolchain]\nchannel="1.100.1"\n')
        write(self.repo / '.gitignore', '/target/\n')
        write(self.repo / 'lib/Cargo.toml', '[package]\nname="lower"\nversion="0.1.0"\nedition="2024"\n'
              '[features]\nalternate=[]\n')
        write(self.repo / 'lib/src/lib.rs', 'pub fn lower()->u8{42}\n')
        (self.repo / 'alias').symlink_to('lib/src/lib.rs')
        write(self.repo / 'bin/Cargo.toml', '[package]\nname="upper"\nversion="0.1.0"\nedition="2024"\n'
              '[dependencies]\nlower={path="../lib"}\n[[bin]]\nname="novarocks"\npath="src/a.rs"\n'
              '[[bin]]\nname="novarocks-sql-test"\npath="src/b.rs"\n')
        self.programs = {'novarocks': 'a', 'novarocks-sql-test': 'b'}
        for file in self.programs.values():
            write(self.repo / ('bin/src/' + file + '.rs'), r'''
fn main() {
    assert_eq!(lower::lower(),42);
    println!("{{\"source_commit\":\"{}\"}}",env!("COMMIT"));
}
#[test] fn test_value(){main();}
''')
        write(self.repo / 'bin/build.rs', '''
fn main() {
    assert!(std::env::var("FIXTURE_CREDENTIAL").is_err());
    let sha = std::process::Command::new("git").args(["rev-parse", "HEAD"]).output().unwrap();
    println!("cargo:rerun-if-changed=../.git/logs/HEAD");
    println!("cargo:rustc-env=COMMIT={}",String::from_utf8(sha.stdout).unwrap().trim());
    std::fs::write(std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap()).join("generated"),"build").unwrap();
}
''')
        cargo_version = dev_build.output(['cargo', '-Vv'], cwd=self.repo, env=self.env)
        if not cargo_version.startswith('cargo 1.100.1 '):
            self.skipTest('cache layout tests need Cargo 1.100.1')
        rust = dev_build.output(['rustc', '-vV'], cwd=self.repo, env=self.env)
        host, = [line[6:] for line in rust.splitlines() if line.startswith('host: ')]
        self.tools = dict(cargo=cargo_version, rustc=rust, rust_version='1.100.1', host=host, target=host,
                          native=dict(linker='cc'))
        self.enterContext(patch.object(dev_build, 'tools', return_value=self.tools))
        self.enterContext(patch.dict(os.environ, FIXTURE_CREDENTIAL='private'))
        self.command = dev_build.first_command(self.paths)
        self.generation = dev_build.isolate_generation(self.paths, self.tools)
        self.commit()

    def git(self, *args):
        return dev_build.output(['git', '-c', 'user.name=test', '-c', 'user.email=test@localhost', *args],
                                cwd=self.repo, env=self.env)

    def commit(self):
        self.run_command(['cargo', 'generate-lockfile'])
        self.git('add', '.')
        self.git('commit', '-qm', 'sample')

    def run_command(self, args):
        return subprocess.run(args, env=self.env, cwd=self.repo, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, check=True).stdout

    def build(self, kind='manual'):
        before = cache.existing_outputs(self.paths)
        directory = self.base / 'evidence'
        directory.mkdir(exist_ok=True)
        prefix = directory / dev_build.RECEIPT
        dev_build.write(prefix, dict(programs={name: dict(path=str(self.target / 'debug' / name))
                                              for name in self.programs}))
        messages = directory / (prefix.name + '.cargo.jsonl')
        messages.write_bytes(self.run_command(self.command))
        self.artifacts, scripts = cache._messages(messages)
        self.out = Path(next(iter(scripts)))
        write(directory / (prefix.name + '.cargo.exit'), '0')
        dev_build.write(directory / (prefix.name + '.cargo.command.json'), dict(argv=self.command, cwd=str(self.repo)))
        owner = dict(kind=kind, uid=os.geteuid(), gid=os.getegid(), disk_id='d-old', instance_id='i-source')
        registry = dev_registry.identify(dev_registry.account_config(self.home / '.cargo'))
        binding = dev_build.compatibility(self.paths, self.tools,
            dev_build.settings(lambda x: (self.repo / x).read_text()), registry)
        return dev_build.finish(directory, directory / 'record.json', owner,
                                dev_build.source_identity(self.repo, self.env), binding, self.generation, self.env, before)

    @contextmanager
    def isolated(self, disk):
        # Emulate the private bind mounts only within this disposable fixture.
        for name, path in cache._source_roots(self.paths).items():
            path.rename(self.base / name)
            (disk / name).rename(path)
        try:
            yield
        finally:
            for name, path in cache._source_roots(self.paths).items():
                path.rename(disk / name)
                (self.base / name).rename(path)

    def test_offline_replay_recreates_the_mirror_in_an_empty_home(self):
        cargo = self.home / '.cargo'
        dev_registry.install(cargo, 'aliyun')
        record = self.build()
        self.assertEqual(record['compatibility']['fields']['registry'], 'aliyun')
        cache.stage(record, self.scratch)
        (cargo / 'config.toml').unlink()
        with self.isolated(self.scratch):
            replayed = cache._replay(record, self.scratch)
            self.assertGreater(replayed['fresh'], 0)
            self.assertEqual((cargo / 'config.toml').read_text(), dev_registry.MIRROR)

    def test_hot_manual_build_selective_repair_and_new_commit(self):
        self.build()
        previous = {p.parent.parent for p in (self.target / 'debug/build/lower').glob('*/out/*.d')}
        manifest = self.repo / 'lib/Cargo.toml'
        write(manifest, manifest.read_text().replace('0.1.0', '0.2.0'))
        self.commit()
        events = self.run_command([*self.command, '--features', 'lower/alternate'])
        alternate = {Path(a['filenames'][0]).parent.parent for a in map(json.loads, events.splitlines())
                     if a.get('features') == ['alternate'] and a['target']['name'] == 'lower'}
        self.assertTrue(alternate)
        self.build()
        write(self.out / 'private-history', 'old fixture')
        write(self.target / 'nextest-prepared/receipt', 'old receipt')
        write(self.repo / 'test.log', 'old log')
        write(self.repo / '.git/hooks/private', 'private hook')
        write(self.home / '.cargo/registry/src/retired', 'inactive dependency')
        write(self.home / '.cargo/git/db/retired', 'inactive git revision')
        record = self.build()
        self.assertTrue(all(a['fresh'] for a in self.artifacts))
        original = state(self.repo)
        estimate = cache.estimate(record)
        self.assertGreater(estimate['scratch_required_bytes'], estimate['publication_required_bytes'])
        self.assertEqual(estimate['repair_units'], 1)
        staged = cache.stage(record, self.scratch)
        self.assertGreater(staged['incremental']['allocated_bytes'], 0)
        root = self.scratch / cache.CHECKOUT
        for path in previous | alternate | {self.out.parent}:
            self.assertFalse((root / path.relative_to(self.repo)).exists())
        self.assertFalse((root / 'target/.novarocks-build.json').exists())
        self.assertTrue((root / 'target/.novarocks-compiler.json').exists())
        self.assertTrue((root / '.git/logs/HEAD').stat().st_size)
        self.assertFalse((root / '.git/hooks/private').exists())
        self.assertFalse((root / 'test.log').exists())
        self.assertFalse((root / 'target/nextest-prepared').exists())
        self.assertFalse((self.scratch / 'cargo-registry/src/retired').exists())
        self.assertFalse((self.scratch / 'cargo-git/db/retired').exists())
        self.assertEqual(state(root / 'target/debug/incremental'), state(self.target / 'debug/incremental'))
        with self.isolated(self.scratch):
            replayed = cache._replay(record, self.scratch)
            self.assertGreater(replayed['recompiled'], 0)
            self.assertLess(replayed['recompiled'], replayed['fresh'])
            self.assertFalse((self.out / 'private-history').exists())
            self.assertTrue((self.out / 'generated').exists())
        write(self.scratch / 'private.log', 'scratch only')
        result = cache.seal(record, self.scratch, self.publication, request_id='r', disk_id='d-publication')
        self.assertEqual(result['manifest_sha256'], replayed['manifest_sha256'])
        args = dict(request_id='r', disk_id='d-publication', key=record['compatibility']['key'],
                    manifest_sha256=result['manifest_sha256'])
        self.assertEqual(cache.verify(self.publication, **args), result)
        self.assertFalse((self.publication / 'private.log').exists())
        self.assertFalse((self.publication / cache.CHECKOUT.parent / 'retained-incremental').exists())
        recovered = state(self.publication / cache.TARGET / cache.INCREMENTAL)
        for name, details in state(self.target / cache.INCREMENTAL).items():
            if details[2]:
                self.assertEqual(recovered[name], details)
        with self.assertRaisesRegex(ValueError, 'marker'):
            cache.verify(self.publication, **dict(args, disk_id='d-other'))
        with self.isolated(self.publication):
            self.assertTrue(all(a['fresh'] for a in map(json.loads, self.run_command(self.command).splitlines())
                                if a['reason'] == 'compiler-artifact'))
            file = self.repo / 'bin/src/a.rs'
            write(file, file.read_text() + '\n// A new source revision.\n')
            self.commit()
            self.run_command(self.command)
            result = json.loads(self.run_command([self.target / 'debug/novarocks', '--build-info']))
            self.assertEqual(result['source_commit'], self.git('rev-parse', 'HEAD'))
            self.run_command(['cargo', 'test', '--locked', '--workspace'])
        with self.assertRaisesRegex(ValueError, 'contents differ'):
            cache.verify(self.publication, **args)
        self.assertEqual(state(self.repo), original)

    def test_managed_generated_evidence_and_generation_isolation(self):
        record = self.build('managed')
        self.assertTrue(record['build']['generated'])
        self.assertEqual(cache.estimate(record)['repair_units'], 0)
        write(self.out / 'private-history', 'stale')
        self.assertEqual(cache.estimate(record)['repair_units'], 1)
        self.assertFalse(cache.capture_generated(self.paths, cache.existing_outputs(self.paths)))
        changed = dict(self.tools, cargo='cargo unknown')
        dev_build.isolate_generation(self.paths, changed)
        self.assertTrue(any((self.target / 'saved-incremental').iterdir()))
        self.assertFalse((self.target / cache.INCREMENTAL).exists())
        with self.assertRaisesRegex(ValueError, 'compiler generation'):
            cache.estimate(record)

    def test_locked_git_dependency_replays_without_its_remote(self):
        local = self.base / 'external'
        write(local / 'Cargo.toml', '[package]\nname="external"\nversion="0.1.0"\nedition="2024"\n')
        write(local / 'src/lib.rs', 'pub fn id(x:u8)->u8{x}\n')
        for args in (['init', '-q', '--template='], ['add', '.'], ['commit', '-qm', 'external']):
            self.git('-C', str(local), *args)
        manifest = self.repo / 'lib/Cargo.toml'
        write(manifest, manifest.read_text() + '[dependencies]\nexternal={git="' + local.as_uri() + '"}\n')
        # Permit Cargo to import this file:// dependency into the isolated Cargo home.
        self.env.pop('CARGO_NET_OFFLINE')
        self.commit()
        self.env['CARGO_NET_OFFLINE'] = 'true'
        record = self.build('managed')
        meta = self.run_command(['cargo', 'metadata', '--format-version', '1', '--locked'])
        (self.base / 'evidence/cargo-metadata.json').write_bytes(meta)
        local.rename(self.base / 'offline')
        cache.stage(record, self.scratch)
        with self.isolated(self.scratch):
            cache._replay(record, self.scratch)
        manifest = json.loads((self.scratch / cache.MANIFEST).read_bytes())
        db, = (self.scratch / 'cargo-git/db').iterdir()
        self.assertIn(str((db / 'config').relative_to(self.scratch)), manifest['files'])
        self.assertNotIn('remote', (db / 'config').read_text())

    def test_incomplete_sessions_retired_features_and_locks(self):
        record = self.build()
        root = self.target / cache.INCREMENTAL
        session = next(p for p in root.glob('*/*') if p.is_dir())
        unfinished = session.parent / 's-123-abc-working'
        write(unfinished / 'unpublished', 'temporary')
        files, _, plan, _ = cache._candidate(record)
        self.assertIn(str(unfinished.relative_to(self.target)), plan['incomplete_sessions'])
        self.assertNotIn(cache.TARGET / unfinished.relative_to(self.target), files.items)
        lock_path = next(session.parent.glob('*.lock'))
        with lock_path.open('rb') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with self.assertRaises(BlockingIOError):
                cache.estimate(record)
        unexpected = session / 'fixture.log'
        write(unexpected, 'not a compiler output')
        with self.assertRaisesRegex(ValueError, 'unrecognized data'):
            cache.estimate(record)
        unexpected.unlink()
        (session / 'dep-graph.bin').unlink()
        with self.assertRaisesRegex(ValueError, 'incomplete incremental'):
            cache.estimate(record)

    def test_unknown_layout_and_wrong_binding_stop_before_mount(self):
        record = self.build()
        with self.assertRaisesRegex(ValueError, 'untrusted snapshot'):
            cache.replay(record, self.scratch)
        record['compatibility']['fields']['tools']['cargo'] = 'unknown'
        with self.assertRaisesRegex(ValueError, 'unsupported Cargo'):
            cache.stage(record, self.scratch)
        self.assertFalse(list(self.scratch.iterdir()))
