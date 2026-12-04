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
"""Check the recorded source state against observable Git states."""
import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'lib'))
import identity_snapshot as identity


class Identities(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(self.temporary.name)
        self.git('init', '-q')
        self.git('config', 'user.name', 'Fixture')
        self.git('config', 'user.email', 'fixture@example.invalid')
        (self.repo / '.gitignore').write_text('ignored\ninputs/\nidentity/\n')
        (self.repo / 'source').write_text('A')
        self.git('add', '.')
        self.git('commit', '-qm', 'fixture')

    def git(self, *argv):
        return subprocess.check_output(['git'] + list(argv), cwd=self.repo).decode().strip()

    def test_clean_staged_modified_deleted_untracked_and_ignored(self):
        linked = self.repo / 'linked'
        self.git('worktree', 'add', '--detach', str(linked))
        for checkout in (self.repo, linked):
            if checkout == self.repo:
                # The linked fixture is not itself a source input.
                (checkout / '.git/info/exclude').write_text('/linked/\n')
            with self.subTest(checkout=checkout):
                index = subprocess.check_output(
                    ['git', 'rev-parse', '--path-format=absolute', '--git-path', 'index'],
                    cwd=checkout, text=True).strip()
                def check(expected):
                    before = Path(index).read_bytes()
                    self.assertEqual(identity.source_snapshot(checkout), {
                        'schema': 2,
                        'source': {'commit': self.git('rev-parse', 'HEAD'),
                                   'dirty': bool(expected), 'porcelain': expected},
                    })
                    self.assertEqual(before, Path(index).read_bytes())

                check('')
                (checkout / 'ignored').write_text('noise')
                check('')
                (checkout / 'source').write_text('B')
                check(' M source\n')
                subprocess.run(['git', 'add', 'source'], cwd=checkout, check=True)
                check('M  source\n')
                (checkout / 'source').unlink()
                (checkout / 'new').mkdir()
                (checkout / 'new/file').write_text('new')
                check('MD source\n?? new/file\n')

    def test_environment_unset_empty_and_file_content(self):
        declared = [{'name':'VALUE','kind':'value'}, {'name':'CONFIG','kind':'file-content'}]
        unset = identity.env_inputs(declared, {})
        empty = identity.env_inputs(declared, {'VALUE':''})
        self.assertNotEqual(unset['VALUE'], empty['VALUE'])
        value = identity.env_inputs(declared, {'CONFIG':str(self.repo / 'source')})
        self.assertEqual(value['CONFIG'], hashlib.sha256(b'A').hexdigest())

if __name__ == '__main__': unittest.main()
