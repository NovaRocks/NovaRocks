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
"""Exercise atomic pointers and worktree-scoped preparation state."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verification import run_store as store


class RunStoreTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.home = Path(temporary.name)
        self.repo = self.home / 'first'
        self.repo.mkdir()
        self.other = self.home / 'second'
        self.git('init', '-q')
        self.git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                 'commit', '--allow-empty', '-qm', 'fixture')
        self.git('worktree', 'add', '--detach', str(self.other))
        self.environment = patch.dict(os.environ, {'XDG_STATE_HOME': str(self.home / 'state')})
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def git(self, *args):
        subprocess.run(['git', *args], cwd=self.repo, check=True, capture_output=True)

    def preparation(self, repo, name, exit_code):
        inputs = self.home / name / 'preparations' / name / 'inputs'
        inputs.mkdir(parents=True)
        registration = store.begin_preparation(repo, inputs)
        if exit_code is not None:
            store.finish_preparation(inputs, registration, exit_code)
        return inputs

    def test_preparations_replace_across_roots_but_not_worktrees(self):
        first = self.preparation(self.repo, 'first-success', 0)
        other = self.preparation(self.other, 'other-success', 0)
        self.assertEqual(store.verified_preparation(self.repo, first)['exit_code'], 0)

        failed = self.preparation(self.repo, 'first-failure', 2)
        with self.assertRaisesRegex(ValueError, 'no longer current'):
            store.verified_preparation(self.repo, first)
        with self.assertRaisesRegex(ValueError, 'did not succeed'):
            store.verified_preparation(self.repo, failed)
        self.assertEqual(store.verified_preparation(self.other, other)['exit_code'], 0)

        interrupted = self.preparation(self.repo, 'first-interruption', None)
        with self.assertRaisesRegex(ValueError, 'no completed result'):
            store.verified_preparation(self.repo, interrupted)

    def test_current_pointer_replacement_and_explicit_old_run(self):
        root = self.home / 'verification'
        first = store.create_run(self.repo, root)
        pointer = root / 'current-run.json'
        with patch.object(Path, 'replace', side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                store.create_run(self.repo, root)
        self.assertEqual(json.loads(pointer.read_text())['run_id'], first.name)
        self.assertEqual(list(root.glob('current-run.json.tmp-*')), [])
        second = store.create_run(self.repo, root)
        self.assertEqual(store.open_run(self.repo, root)[0], second)
        self.assertEqual(store.open_run(self.repo, root, first.name)[0], first)
        with self.assertRaisesRegex(ValueError, 'no longer current'):
            store.open_run(self.repo, root, first.name, current=True)


if __name__ == '__main__':
    unittest.main()
