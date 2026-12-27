// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const check = fileURLToPath(new URL('./check.js', import.meta.url));

function fixture(t, pages) {
  const cwd = mkdtempSync(join(tmpdir(), 'novarocks-docs-'));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  execFileSync('git', ['init', '--quiet'], { cwd });
  for (const [name, content] of Object.entries(pages)) {
    const file = join(cwd, name);
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(file, content);
  }
  return spawnSync(process.execPath, [check], { cwd, encoding: 'utf8' });
}

test('checks Markdown syntax and GitHub heading IDs, ignoring literal examples', t => {
  const result = fixture(t, {
    'README.md': '[guide](docs/guides/zh/) [source](src/lib.rs#L1)',
    'docs/guides/zh/README.md': [
      '## 启动 `FE`',
      '## 启动 **FE**',
      '[second](#启动-fe-1) [first](#%E5%90%AF%E5%8A%A8-fe)',
      '[other][ref] ![diagram](img%201.png)',
      '',
      '[ref]: pages/start.md#-开始',
      '',
      '`[example](/tmp/example)` [remote](https://example.org/)',
      '```sh',
      '[local](missing.md) ![private](file.png)',
      '```',
    ].join('\n'),
    'docs/guides/zh/pages/start.md': '# ✅ 开始',
    'docs/guides/zh/img 1.png': '',
    'src/lib.rs': '// Example',
  });
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /Checked 6 local documentation links/);
});

test('reports broken paths, case mismatches and missing headings at the source', t => {
  const result = fixture(t, {
    'docs/README.md': [
      '[file](guide.md)',
      '[local](#gone) [target](Guide.md#错误)',
      '![diagram](missing.png) [code](../src/no.rs)',
    ].join('\n'),
    'docs/Guide.md': '# 正确',
  });
  assert.equal(result.status, 1);
  for (const link of ['guide.md', '#gone', 'Guide.md#错误', 'missing.png', '../src/no.rs']) {
    assert.ok(result.stderr.includes(link), result.stderr);
  }
  assert.match(result.stderr, /docs\/README.md:1: missing path/);
  assert.match(result.stdout, /5 errors/);
});

test('detects inbound links after a move without enforcing unrelated historical links', t => {
  const result = fixture(t, {
    'docs/guides/zh/new.md': '# New page',
    'tests/README.md': '| Guide |\n|---|\n| [old](../docs/guides/zh/old.md) |',
    'docs/adr/history.md': '[historical](old.rs)',
  });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /tests\/README.md:3: .*old\.md/);
  assert.doesNotMatch(result.stderr, /old\.rs/);
});

test('checks spelling and directory fragments even for inbound links', t => {
  const result = fixture(t, {
    'docs/guides/zh/user-guide/overview.md': '# Overview',
    'tests/README.md': [
      '[wrong case](../docs/GUIDES/ZH/user-guide/overview.md)',
      '[missing index](../docs/guides/zh/user-guide/#setup)',
    ].join('\n'),
  });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /tests\/README.md:1: .*incorrect case/);
  assert.match(result.stderr, /tests\/README.md:2: .*missing heading/);
});

test('finds a disconnected cycle while following directory links inside a handbook', t => {
  const result = fixture(t, {
    'docs/guides/zh/user-guide/README.md': '[deploy](deploy/)',
    'docs/guides/zh/user-guide/deploy/README.md': '[config](../config.md)',
    'docs/guides/zh/user-guide/config.md': 'Settings',
    'docs/guides/zh/user-guide/one.md': '[two](two.md)',
    'docs/guides/zh/user-guide/two.md': '[one](one.md)',
    'docs/guides/zh/developer-guide/README.md': '[external](../user-guide/one.md)',
  });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /one\.md: unreachable/);
  assert.match(result.stderr, /two\.md: unreachable/);
  assert.doesNotMatch(result.stderr, /deploy|config/);
});
