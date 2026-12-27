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

import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { posix as path } from 'node:path';
import { files, keys, render, sections } from './reference.js';

const required = new Set(Object.keys(files));
const [mode = 'check', source] = process.argv.slice(2);
if (!['write', 'check', 'report'].includes(mode)) throw Error('Expected check, write or report');
process.chdir(execFileSync('git', ['rev-parse', '--show-toplevel'], {encoding: 'utf8'}).trim());
const root = 'docs/guides/zh/user-guide/';
const paths = execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard',
  '-z', '--', root], {encoding: 'utf8'}).split('\0');
const sources = {};
for (const name of Object.values(files)) {
  const input = source ? path.join(source, path.basename(name)) : root + name;
  if (!existsSync(input)) throw Error(input + ': missing reference, run tools/ci/docs-reference.sh write');
  sources[name] = readFileSync(input, 'utf8');
}
const entries = [];
for (const file of paths) {
  if (!file.endsWith('.md') || !existsSync(file)) continue;
  const name = file.slice(root.length);
  if (!Object.values(files).includes(name) && name !== keys) {
    entries.push(...sections(name, readFileSync(file, 'utf8')));
  }
}
const { output, gaps, counts } = render(sources, entries, required);
for (const [name, text] of Object.entries(output)) {
  const file = root + name;
  const previous = existsSync(file) ? readFileSync(file, 'utf8') : '';
  if (previous === text) continue;
  if (mode === 'write') {
    writeFileSync(file, text);
  } else if (mode === 'check') {
    const old = previous.split('\n');
    const lines = text.split('\n');
    const i = lines.findIndex((line, n) => old[n] !== line);
    console.error(file + ':' + (i < 0 ? lines.length + 1 : i + 1) + ': stale reference, expected ' +
      (lines[i] ?? 'EOF') + '\nRun ' + (source ? 'tools/ci/docs-reference.sh write' : 'npm --prefix tools/ci/docs-links run reference'));
    process.exitCode = 1;
  }
}
console.log('Reference targets:', counts);
if (mode === 'report') for (const gap of gaps) console.log(gap.id);
