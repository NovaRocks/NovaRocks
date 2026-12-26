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

"""Source transport correctness: real Git repositories, independent identities.

CI maintainers run these low-cost tests on source/control changes. Temporary
repositories and files are owned and removed by unittest's attempt lifetime.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from aliyun_ci import source_bundle


class SourceBundleTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.repo = self.root / 'repo'
        self.repo.mkdir()
        self.git('init', '-q')
        self.git('config', 'user.name', 'Source Test')
        self.git('config', 'user.email', 'source@example.invalid')
        self.git('config', 'remote.origin.url', 'https://private-token@example.invalid/private')
        (self.repo / '.gitignore').write_text('ignored\n')
        (self.repo / 'one.txt').write_text('committed contents\n')
        (self.repo / 'run.sh').write_text('#!/bin/sh\nexit 0\n')
        (self.repo / 'run.sh').chmod(0o755)
        (self.repo / 'linked').symlink_to('one.txt')
        self.git('add', '.')
        self.git('commit', '-qm', 'Initial source')
        (self.repo / 'ignored').write_text('ignored secret')

    def git(self, *args):
        return subprocess.check_output(['git', '-C', str(self.repo), *args], stderr=subprocess.DEVNULL).decode().strip()

    def test_unpublished_commit_imports_without_config_credentials_or_ignored_files(self):
        (self.repo / 'one.txt').write_text('unpublished contents\n')
        self.git('add', 'one.txt')
        self.git('commit', '-qm', 'Unpublished source')
        sha, tree = self.git('rev-parse', 'HEAD'), self.git('rev-parse', 'HEAD^{tree}')
        manifest = source_bundle.create(self.repo, self.root / 'carrier', sha)
        # No original repository is needed after the self-contained carrier exists.
        self.repo.rename(self.root / 'unavailable-original')
        imported = self.root / 'imported'
        fact = source_bundle.import_bundle(self.root / 'carrier/source.bundle', manifest, imported)
        self.assertEqual((sha, tree), (fact['sha'], fact['tree']))
        self.assertEqual('unpublished contents\n', (imported / 'one.txt').read_text())
        self.assertTrue((imported / 'linked').is_symlink())
        self.assertTrue((imported / 'run.sh').stat().st_mode & 0o111)
        self.assertFalse((imported / 'ignored').exists())
        self.assertNotIn('private-token', (imported / '.git/config').read_text())
        self.assertNotIn('remote', (imported / '.git/config').read_text())
        row = next(row for row in manifest['members'] if row['path'] == 'one.txt')
        self.assertEqual(hashlib.sha256(b'unpublished contents\n').hexdigest(), row['sha256'])
        self.assertEqual(4, fact['members_verified'])
        self.assertEqual(manifest, json.loads((self.root / 'carrier/source.json').read_text()))

    def test_reimport_same_commit_verifies_members_without_changing_build_inputs(self):
        manifest = source_bundle.create(self.repo, self.root / 'carrier')
        bundle = self.root / 'carrier/source.bundle'
        dest = self.root / 'checkout'
        source_bundle.import_bundle(bundle, manifest, dest)
        inputs = [dest / 'one.txt', dest / '.git/HEAD', dest / '.git/FETCH_HEAD', dest / '.git/logs/HEAD']
        before = [(path.stat().st_mtime_ns, path.read_bytes()) for path in inputs]
        source_bundle.import_bundle(bundle, manifest, dest, reuse=True)
        self.assertEqual(before, [(path.stat().st_mtime_ns, path.read_bytes()) for path in inputs])
        with self.assertRaisesRegex(ValueError, 'member manifest'):
            source_bundle.import_bundle(bundle, dict(manifest, members=[]), dest, reuse=True)
        (dest / 'pending').write_text('uncommitted')
        with self.assertRaisesRegex(ValueError, 'untracked'):
            source_bundle.import_bundle(bundle, manifest, dest, reuse=True)
        self.assertEqual('uncommitted', (dest / 'pending').read_text())

    def test_switch_preserves_tracked_edits_and_conflicting_ignored_files(self):
        original = source_bundle.create(self.repo, self.root / 'first')
        dest = self.root / 'checkout'
        source_bundle.import_bundle(self.root / 'first/source.bundle', original, dest)
        (self.repo / 'ignored').write_text('now tracked')
        self.git('add', '-f', 'ignored')
        self.git('commit', '-qm', 'Track a previously ignored path')
        candidate = source_bundle.create(self.repo, self.root / 'next')
        for name, error in [('one.txt', ValueError), ('ignored', subprocess.CalledProcessError)]:
            path = dest / name
            path.write_text('private work')
            with self.assertRaises(error):
                source_bundle.import_bundle(self.root / 'next/source.bundle', candidate, dest, reuse=True)
            self.assertEqual(path.read_text(), 'private work')
            self.assertEqual(source_bundle._identity(dest)[0], original['sha'])
            if name == 'one.txt':
                path.write_text('committed contents\n')

    def test_direct_switch_to_new_candidate_updates_reflog_without_touching_unchanged_files(self):
        original = source_bundle.create(self.repo, self.root / 'original')
        dest = self.root / 'checkout'
        source_bundle.import_bundle(self.root / 'original/source.bundle', original, dest)
        unchanged = dest / 'run.sh'
        os.utime(unchanged, ns=(1600000000000000000,) * 2)
        before = unchanged.stat().st_mtime_ns
        log = dest / '.git/logs/HEAD'
        prior = log.read_bytes()
        (self.repo / 'one.txt').write_text('second candidate')
        self.git('commit', '-qam', 'Change a single file')
        candidate = source_bundle.create(self.repo, self.root / 'candidate')
        bundle = self.root / 'candidate/source.bundle'
        with self.assertRaisesRegex(ValueError, 'bundle HEAD'):
            source_bundle.import_bundle(bundle, dict(original, bundle_sha256=candidate['bundle_sha256']),
                                        dest, reuse=True)
        self.assertEqual(log.read_bytes(), prior)
        result = source_bundle.import_bundle(bundle, candidate, dest, reuse=True)
        self.assertEqual((result['sha'], result['tree']), (candidate['sha'], candidate['tree']))
        self.assertEqual((dest / 'one.txt').read_text(), 'second candidate')
        self.assertEqual(unchanged.stat().st_mtime_ns, before)
        self.assertTrue(log.read_bytes().startswith(prior))
        self.assertIn((original['sha'] + ' ' + candidate['sha']).encode(), log.read_bytes()[len(prior):])

    def test_dirty_or_wrong_sha_is_rejected_before_creating_carrier(self):
        for dirty in ('tracked', 'untracked'):
            with self.subTest(dirty=dirty):
                path = self.repo / ('one.txt' if dirty == 'tracked' else 'extra')
                original = path.read_bytes() if path.exists() else None
                path.write_text('not committed')
                with self.assertRaisesRegex(ValueError, 'clean'):
                    source_bundle.create(self.repo, self.root / 'carrier')
                self.assertFalse((self.root / 'carrier').exists())
                if original is None:
                    path.unlink()
                else:
                    path.write_bytes(original)
        with self.assertRaisesRegex(ValueError, 'clean HEAD'):
            source_bundle.create(self.repo, self.root / 'carrier', '0' * 40)
        self.assertFalse((self.root / 'carrier').exists())

    def test_explicit_blob_hash_mismatch_is_rejected_after_git_import(self):
        manifest = source_bundle.create(self.repo, self.root / 'carrier')
        manifest['members'][0]['sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'member manifest'):
            source_bundle.import_bundle(self.root / 'carrier/source.bundle', manifest, self.root / 'imported')

    def test_wrong_bundle_digest_is_rejected_before_import(self):
        manifest = source_bundle.create(self.repo, self.root / 'carrier')
        manifest['bundle_sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'SHA-256'):
            source_bundle.import_bundle(self.root / 'carrier/source.bundle', manifest, self.root / 'imported')
        self.assertFalse((self.root / 'imported').exists())
