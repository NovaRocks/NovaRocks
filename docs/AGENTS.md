<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# NovaRocks Docs Agent Guide

本文件适用于 `docs/` 目录及其子目录。后续 agent 在新增、移动或整理文档时必须遵守。

## 目录规则

- 教程和部署指南放在 `docs/guides/`，技术博客放在 `docs/blog/`，架构决定放在 `docs/adr/`。
- 测试输入、独立预期和配套工具跟随消费它们的测试维护，例如
  [System Test Runner 的固定输入](../tests/system-test-runner/fixtures/)。临时运行产物遵循[测试治理](guides/development/test-governance.md)。
- 设计、计划和交接材料按 [Workbench 工作流契约](../.agents/skills/workbench/skills/workbench/references/workflow-contract.md)
  选择项目文档根 `DOC_ROOT`。优先使用当前请求或已有记录指定的外部文档根，无可用记录时回退到
  `docs/workbench/`。开发产物放在该根下的 `workflow/` 中。
- 不在 `docs/` 下另建顶层的 testing 或 workflow 目录，也不恢复 `docs/superpowers/`。
- 若需要整理旧的 `docs/design/`，其一级目录仍只允许 `specs/` 和 `plans/`。
  将旧的 spikes 归入设计输入，将 notes、状态和交接记录归入计划目录。不要在一级目录散放文件。

## 移动和引用修正

移动文件时同步修正链接、编译期引用、脚本及测试输入清单。遇到同名文件先比较内容，
相同的只保留一份，有差异的合并有效内容后再删除旧路径副本。核对固定输入关联的路径和摘要。

## 语言和风格

- 设计文档、计划文档和 agent 指导文档使用中文。
- 代码注释、日志、错误信息、commit message 使用英文。
- 文档内容应直接描述约束、方案和验证方式，避免写成聊天记录。

## 完成前检查

涉及 `docs/` 结构的变更，在结束前检查目录和引用。

```bash
git diff --check
for name in testing workflow superpowers; do
  test ! -d "docs/$name" || exit 1
done
if test -d docs/design; then
  test "$(find docs/design -mindepth 1 -maxdepth 1 -print | sort | tr '\n' ' ')" = "docs/design/plans docs/design/specs "
fi
git grep -nE 'docs/(testing/|workflow/|superpowers/|design/(notes/|spikes/|[^/]+\.md))' -- docs novarocks tests ':!docs/AGENTS.md'
```

最后一条扫描应无命中（退出码 1）。
