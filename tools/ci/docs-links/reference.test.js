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
import test from 'node:test';
import { files, keys, render, sections } from './reference.js';

const text = (name, marker, extra = '') => '### `' + name + '`' + extra + '\n\n<!-- doc:' + marker + ' -->\n\nExample.\n';
const tableFile = 'connectors/iceberg/table-properties.md';
const properties = text('format', 'table 公开') + text('sorted_by', 'table 受限');
const catalog = {
  [files.table]: '| `format` | 公开 | VARCHAR | PARQUET |\n| `sorted_by` | 受限 | — | — |\n',
  [files.function]: '| `reverse` | scalar | `varchar(x)` | `varchar(x)` |\n| `reverse` | scalar | `array(T)` | `array(T)` |\n',
  [files.session]: '## 系统\n| `x` | boolean | 生效 | — |\n## Iceberg\n| `x` | boolean | 无执行效果 | — |\n',
  [files.config]: '| `k` | `node.properties` | worker | required |\n| `k` | `config.properties` | coordinator | accepted-no-effect |\n',
};
const words = text('reverse', 'function (varchar(x))', ' 文本');
const rest = text('reverse', 'function (array(T))') + text('x', 'session 系统') + text('k', 'config node.properties');
const entries = (first = words) => [...sections('functions/strings.md', first), ...sections('other.md', rest), ...sections(tableFile, properties)];
const strict = new Set(Object.keys(files));

test('each overload reaches its own heading, even after edits', () => {
  const { output } = render(catalog, entries(), strict);
  assert.match(output[files.function], /strings.md#reverse-文本/);
  assert.match(output[files.function], /\.\.\/other.md#reverse/);
  assert.equal(output[files.config], catalog[files.config]);
  assert.match(output[keys], /other.md#k/);
  assert.deepEqual(render(output, entries(), strict).output, output);
  const changed = render(output, entries(words.replace('文本', '新标题')), strict).output;
  assert.notEqual(output[files.function], changed[files.function]);
  assert.match(changed[files.function], /reverse-新标题/);
});

test('unknown, ambiguous and malformed claims include a location', () => {
  assert.throws(() => render(catalog, entries(text('missing', 'function')), strict), /strings.md:1 missing/);
  assert.throws(() => render(catalog, entries(text('reverse', 'function')), strict), /conflicting sections.*strings.md:1.*other.md:1/);
  assert.throws(() => sections('a.md', '## Name\n\n<!-- doc:function -->'), /a.md:1/);
});

test('missing overload is reportable or fatal, related names cannot hide it', () => {
  const c = { ...catalog, [files.function]: catalog[files.function] + '| `reverse` | scalar | `varbinary` | `varbinary` |\n' };
  assert.match(render(c, entries(), new Set()).gaps[0].id, /reverse \(varbinary\)/);
  assert.throws(() => render(c, entries(), strict), /reverse \(varbinary\)/);
  assert.throws(() => render(catalog, entries(''), strict), /reverse \(varchar/);
  assert.equal(render(c, sections('a.md', text('reverse', 'function')), new Set(['function'])).counts.function, '3/3');
});

test('a newly effective property needs a target in the correct scope', () => {
  const changed = { ...catalog, [files.config]: catalog[files.config].replace('accepted-no-effect', 'mapped'),
    [files.session]: catalog[files.session].replace('无执行效果', '受限') };
  assert.deepEqual(render(changed, entries(), new Set()).gaps.map(g => g.kind).sort(), ['config', 'session']);
  assert.throws(() => render(changed, entries(), strict), /k config.properties/);
});

test('literal examples do not claim headings, duplicate slugs stay distinct', () => {
  const blocks = sections('a.md', '~~~md\n' + words + '~~~\n\n' + words + words);
  assert.deepEqual(blocks.map(e => e.anchor), ['reverse-文本', 'reverse-文本-1']);
});

test('ordinary table scopes exclude MV storage, hidden properties and stale claims', () => {
  const withTable = rows => ({ ...catalog, [files.table]: rows });
  const raw = catalog[files.table];
  const validate = rows => render(withTable(rows), entries(), strict);
  assert.throws(() => validate(raw + '| `extra_properties` | 公开 | MAP | NULL |\n'), /:3 extra_properties 公开/);
  assert.throws(() => validate(raw.replace('`format`', '`file_format`')), /table-properties.md:1 format/);
  assert.throws(() => validate(raw.replace('受限', '公开')), /sorted_by 受限/);
  assert.throws(() => validate(raw.split('\n')[0]), /sorted_by 受限/);
  assert.throws(() => validate(raw + raw), /duplicate table property format/);
  assert.throws(() => sections('mv.md', properties), /mv.md:1/);
  assert.throws(() => sections(tableFile, text('format', 'table 公开 | 受限')), /single status/);
  assert.throws(() => render(catalog, entries().filter(e => e.name !== 'format'), strict), /:1 format 公开/);
});

test('a renamed property reports both the stale heading and the new declaration', () => {
  const renamed = { ...catalog, [files.table]: catalog[files.table].replace('`format`', '`file_format`') };
  assert.throws(() => render(renamed, entries(), strict), error => {
    assert.match(error.message, /table-properties\.md:1 format 公开/);
    assert.match(error.message, /table-property-index\.md:1 file_format 公开/);
    return true;
  });
});

test('one spelling in four inventories still needs four independent targets', () => {
  const raw = {
    [files.function]: '| `format` | scalar | `varchar(x)` | `varchar` |\n',
    [files.session]: '## Iceberg\n| `format` | varchar | 生效 | — |\n',
    [files.config]: '| `format` | `config.properties` | worker | supported |\n',
    [files.table]: '| `format` | 公开 | VARCHAR | PARQUET |\n',
  };
  const claims = [
    ...sections('f.md', text('format', 'function (varchar(x))')),
    ...sections('s.md', text('format', 'session Iceberg')),
    ...sections('c.md', text('format', 'config config.properties')),
    ...sections(tableFile, text('format', 'table 公开')),
  ];
  for (const kind of strict) {
    const incomplete = claims.filter(e => e.kind !== kind);
    const { gaps } = render(raw, incomplete, new Set());
    assert.deepEqual(gaps.map(g => g.kind), [kind]);
    assert.throws(() => render(raw, incomplete, strict), /Missing sections/);
  }
  const changed = { ...raw, [files.config]: raw[files.config].replace('worker', 'coordinator') };
  const { output } = render(changed, claims, strict);
  assert.match(output[keys], /c.md#format\) \| coordinator \| supported/);
  assert.equal(output[files.config], changed[files.config]);
});
