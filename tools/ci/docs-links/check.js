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

import { execFileSync } from 'node:child_process';
import { lstatSync, readFileSync } from 'node:fs';
import { posix as path } from 'node:path';
import GitHubSlugger from 'github-slugger';
import MarkdownIt from 'markdown-it';

const md = new MarkdownIt({ html: true });

function parsePage(file) {
  const slugger = new GitHubSlugger();
  const anchors = new Set();
  const links = [];
  const blocks = md.parse(readFileSync(file, 'utf8'), {});
  let line = 1;
  for (const [index, block] of blocks.entries()) {
    // Table cells inherit the source line from their row.
    if (block.map) line = block.map[0] + 1;
    if (block.type !== 'inline') continue;
    if (blocks[index - 1]?.type === 'heading_open') {
      const text = block.children
        .filter(t => t.type === 'text' || t.type === 'code_inline')
        .map(t => t.content).join('');
      anchors.add(slugger.slug(text));
    }
    for (const token of block.children) {
      if (token.type === 'softbreak' || token.type === 'hardbreak') line++;
      const url = token.attrGet(token.type === 'image' ? 'src' : 'href');
      if (url != null && !/^(?:[a-z][a-z0-9+.-]*:|\/\/)/i.test(url)) {
        links.push({ url, line });
      }
    }
  }
  return { anchors, links };
}

function handbook(file) {
  // Select incoming links regardless of case, then match their exact Git spelling.
  return ['readme.md', 'docs/readme.md', 'docs/agents.md'].includes(file.toLowerCase()) ||
    /^docs\/(zh|en|guides)(\/|$)/i.test(file);
}

function resolveLink(source, url) {
  const [relative, ...fragments] = url.split('#');
  const name = decodeURIComponent(relative.split('?', 1)[0]);
  const target = name.startsWith('/') ? path.normalize(name.slice(1) || '.')
    : name ? path.join(path.dirname(source), name) : source;
  return { target: target.replace(/\/$/, ''), anchor: decodeURIComponent(fragments.join('#')) };
}

function decodeURIForDisplay(url) {
  try {
    return decodeURI(url);
  } catch {
    return url;
  }
}

// Check Git spelling even on a case-insensitive filesystem. Include new local
// pages before staging, and exclude files removed in the working tree.
function git(...args) {
  return execFileSync('git', args, { encoding: 'utf8', maxBuffer: Infinity });
}
process.chdir(git('rev-parse', '--show-toplevel').trimEnd());
const files = new Set();
const directories = new Set(['.']);
const pages = new Map();
for (const name of git('ls-files', '-z', '--cached', '--others', '--exclude-standard').split('\0')) {
  if (!name) continue;
  const stat = lstatSync(name, { throwIfNoEntry: false });
  if (!stat) continue;
  files.add(name);
  for (let dir = path.dirname(name); !directories.has(dir); dir = path.dirname(dir)) {
    directories.add(dir);
  }
  if (/\.md$/i.test(name) && stat.isFile()) pages.set(name, parsePage(name));
}

let checked = 0;
let errors = 0;
const edges = new Map();
for (const [source, page] of pages) {
  const links = new Set();
  edges.set(source, links);
  for (const { url, line } of page.links) {
    const report = reason => {
      console.error(`${source}:${line}: ${reason}: ${decodeURIForDisplay(url)}`);
      errors++;
    };
    let link;
    try {
      link = resolveLink(source, url);
    } catch {
      if (handbook(source)) report('invalid URL encoding');
      continue;
    }
    const { target, anchor } = link;
    // Also check inbound links from outside the guides when a page moves.
    if (!handbook(source) && !handbook(target)) continue;
    checked++;
    const pagePath = directories.has(target) ? path.join(target, 'README.md') : target;
    if (pages.has(pagePath)) links.add(pagePath);
    if (!files.has(target) && !directories.has(target)) {
      report('missing path or incorrect case');
    } else if (anchor && /\.md$/i.test(pagePath) && !pages.get(pagePath)?.anchors.has(anchor)) {
      report('missing heading');
    }
  }
}

// A group of pages may link to each other but be unreachable from the handbook.
for (const book of ['docs/guides/zh/user-guide/', 'docs/guides/zh/developer-guide/']) {
  const start = book + 'README.md';
  const reachable = new Set([start]);
  for (const page of reachable) {
    for (const target of edges.get(page) ?? []) {
      if (target.startsWith(book)) reachable.add(target);
    }
  }
  for (const file of pages.keys()) {
    if (file.startsWith(book) && !reachable.has(file)) {
      console.error(`${file}: unreachable from ${start}`);
      errors++;
    }
  }
}
console.log(`Checked ${checked} local documentation links, ${errors} errors.`);
if (errors) process.exitCode = 1;
