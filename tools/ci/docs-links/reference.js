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

import GitHubSlugger from 'github-slugger';
import MarkdownIt from 'markdown-it';
import { posix as path } from 'node:path';

const markdown = new MarkdownIt({ html: true });

// The first code span names the documented object. Only split families need
// argument selectors. The product still owns every overload, role and status.
export function sections(file, text) {
  const slugger = new GitHubSlugger();
  const blocks = markdown.parse(text, {});
  const entries = [];
  let line = 1;
  for (const [i, block] of blocks.entries()) {
    // Table cells inherit their row position.
    if (block.map) line = block.map[0] + 1;
    // Only explicitly annotated, visible statements about this checkout are
    // checked. Historical observations and migration advice remain prose.
    if (block.type === 'html_block' && block.content.trimStart().startsWith('<!-- ref:')) {
      throw Error(file + ':' + line + ': place the reference marker inside a table cell');
    }
    if (block.type === 'inline') {
      const children = block.children;
      for (const [j, token] of children.entries()) {
        if (token.type !== 'html_inline' || !token.content.startsWith('<!-- ref:')) continue;
        const match = token.content.match(/^<!-- ref:(function|config|session|table) (.+) -->$/);
        const object = children[j + 1];
        const status = children[j + 2];
        const at = file + ':' + line;
        if (!match || object?.type !== 'code_inline' || status?.type !== 'text' ||
            !/^ [^\s，。；]+$/.test(status.content)) {
          throw Error(at + ': expected reference marker followed by a code name and status');
        }
        for (const scope of match[2].split(' / ')) {
          entries.push({ file, at, kind: match[1], name: object.content, scope,
            claim: status.content.trim() });
        }
      }
    }
    if (block.type !== 'heading_open') continue;
    const tokens = blocks[i + 1].children;
    const anchor = slugger.slug(tokens.filter(t => ['text', 'code_inline'].includes(t.type))
      .map(t => t.content).join(''));
    const marker = blocks[i + 3];
    if (marker?.type !== 'html_block' || !marker.content.startsWith('<!-- doc:')) continue;
    const match = marker.content.trim().match(/^<!-- doc:(function|config|session|table)(?: (.+))? -->$/);
    const name = tokens.find(t => t.type === 'code_inline')?.content;
    const at = file + ':' + (block.map[0] + 1);
    if (!match || !name) throw Error(at + ': invalid reference heading or marker');
    const [, kind, selector = ''] = match;
    if (kind === 'table' && (file !== 'connectors/iceberg/table-properties.md' ||
        !['公开', '受限'].includes(selector))) {
      throw Error(at + ': expected an ordinary Iceberg table property with a single status');
    }
    for (const scope of selector.split(' | ')) {
      entries.push({ file, anchor, at, name, kind, scope });
    }
  }
  return entries;
}

export const files = {
  function: 'functions/index.md',
  session: 'configuration/session.md',
  config: 'configuration/config-support.md',
  table: 'connectors/iceberg/table-property-index.md',
};
export const keys = 'configuration/keys.md';

const cell = text => text.trim().replace(/^`|`$/g, '');
const unlinked = line => line.replace(/^\| \[(`[^`]+`)\]\([^)]+\) \|/, '| $1 |');

export function render(sources, entries, required) {
  const output = {};
  const gaps = [];
  const used = new Set();
  const counts = {};
  const claims = entries.filter(e => e.claim);
  const explanations = entries.filter(e => !e.claim);
  const navigation = ['# 按键查部署配置', '',
    '[配置文件](README.md) · [完整支持矩阵](config-support.md) · [怎样判断生效条件](lookup.md)', '',
    '声明角色列只列出程序声明。显式设置前先查生效条件，例如 [`query.max-memory-per-node`](lookup.md#声明角色和允许设置的角色) 只允许在 BE 配置。部分键只接受关闭状态。明确拒绝或接受后无效果的键请查完整矩阵。本页由文档工具生成。'];
  for (const [kind, file] of Object.entries(files)) {
    let section = '';
    let lastFile = '';
    const tableNames = new Set();
    let total = 0;
    let linked = 0;
    output[file] = sources[file].split('\n').map((raw, index) => {
      if (raw.startsWith('## ')) section = raw.slice(3);
      const row = unlinked(raw);
      if (!row.startsWith('| `')) return row;
      const [name, type, value, status] = row.slice(1, -1).split(/(?<!\\)\|/).map(cell);
      let scope;
      if (kind === 'table') {
        const at = file + ':' + (index + 1);
        if (!['公开', '受限'].includes(type)) throw Error(at + ': unknown table property status ' + type);
        if (tableNames.has(name)) throw Error(at + ': duplicate table property ' + name);
        tableNames.add(name);
        scope = type;
      } else if (kind === 'function') {
        scope = '(' + (value === '—' ? '' : value) + ')';
      } else if (kind === 'session') {
        scope = section;
      } else {
        scope = type;
      }
      const id = file + ':' + (index + 1) + ' ' + name + ' ' + scope;
      // Check the full declaration before excluding settings without a
      // dedicated section. A role in the matrix is not proof of admission.
      const declared = kind === 'function' ? '已安装' : kind === 'table' ? type :
        kind === 'session' ? value : status.startsWith('unsupported (') ? '不支持' :
        status === 'accepted-no-effect' ? '无执行效果' : status;
      for (const entry of claims) {
        if (entry.kind !== kind || entry.name !== name || entry.scope !== scope) continue;
        if (entry.claim !== declared) {
          throw Error(entry.at + ': ' + name + ' says ' + entry.claim +
            ', expected ' + declared + ' from ' + id);
        }
        used.add(entry);
      }
      if (kind === 'session' && ['无执行效果', '不支持'].includes(value)) return row;
      if (kind === 'config') {
        if (status === 'accepted-no-effect' || status.startsWith('unsupported (')) return row;
        if (scope !== lastFile) {
          navigation.push('', '## `' + scope + '`', '', '| 键 | 声明角色 | 状态 |', '|---|---|---|');
          lastFile = scope;
        }
      }
      total++;
      const targets = explanations.filter(e => e.kind === kind && e.name === name &&
        (e.scope === scope || (kind === 'function' && !e.scope)));
      if (targets.length > 1) {
        throw Error(id + ': conflicting sections at ' + targets.map(e => e.at).join(', '));
      }
      const target = targets[0];
      let label = '`' + name + '`';
      if (target) {
        used.add(target);
        linked++;
        label = '[' + label + '](' + path.relative(path.dirname(file), target.file) + '#' + target.anchor + ')';
      } else {
        gaps.push({ kind, id });
      }
      if (kind !== 'config') return row.replace(/^(\| )`[^`]+`/, (_, prefix) => prefix + label);
      navigation.push('| ' + label + ' | ' + value + ' | ' + status + ' |');
      return raw;
    }).join('\n');
    if (!total) throw Error(file + ': no reference rows');
    counts[kind] = linked + '/' + total;
  }
  const unused = entries.filter(e => !used.has(e));
  const missing = gaps.filter(g => required.has(g.kind));
  const problems = [];
  if (unused.length) problems.push('Unknown reference targets:\n' +
    unused.map(e => e.at + ' ' + e.name + ' ' + e.scope).join('\n'));
  if (missing.length) problems.push('Missing sections:\n' + missing.map(g => g.id).join('\n'));
  if (problems.length) throw Error(problems.join('\n'));

  output[keys] = navigation.join('\n') + '\n';
  return { output, gaps, counts };
}
