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

# NovaRocks 文档维护指南

[参考条目与生成导航](guides/zh/developer-guide/contributing/references.md)说明如何标注函数、部署键和会话属性，如何查缺项及重建索引。

本文件适用于 `docs/` 及其子目录。先确定读者要完成的任务，再选择页面。

## 入口和内容归属

- [文档首页](README.md)汇总手册、架构决策和技术博客。仓库 README 直接链接到[手册首页](guides/README.md)，读者按任务选择入口。
- [用户手册](guides/zh/user-guide/README.md)面向使用和运维人员。启动步骤写在教程中，通用语法、参数和 Connector 限制各自维护一份，通过相对链接串联。
- [开发者手册](guides/zh/developer-guide/README.md)面向贡献者。说明模块责任、源码入口、验证方法和贡献流程。
- [架构决策](adr/README.md)和[技术博客](blog/)独立维护。历史文章中的能力描述有版本背景，当前产品说明以代码和验证为准。
- 手册根目录为 `docs/guides/`，按语言、读者和主题组织。中文手册放在 `zh/user-guide/` 和 `zh/developer-guide/`，英文译文可发布时再在 `en/` 使用相同相对路径，不建空页。手册和主题入口使用 `README.md`，目录和其他页面使用英文 `kebab-case`。
- 测试输入、独立预期和工具随消费它们的测试维护，例如 [System Test Runner 的固定输入](../tests/system-test-runner/fixtures/)。临时运行产物遵循[测试治理](guides/zh/developer-guide/testing/test-governance.md)。
- 设计、计划和交接材料按[仓库工作流约定](../AGENTS.md#12-project-development-workflow-and-knowledge-base)和 [Workbench 工作流契约](../.agents/skills/workbench/skills/workbench/references/workflow-contract.md)存入项目文档根 `DOC_ROOT` 的 `workflow/` 子目录。优先使用当前请求或已有记录指定的文档根，没有可用记录时回退到 `docs/workbench/`。不要在手册中放入计划、临时验证记录或私有路径。
- 不在 `docs/` 下新增顶层的 `testing/`、`workflow/` 或 `superpowers/`。如需整理旧 `docs/design/`，其中只保留 `specs/` 和 `plans/` 两个一级目录。

## 写作与迁移

中文手册和维护指南使用中文，SQL、命令、配置名和报错保持原文。代码注释、日志、错误消息和提交信息使用英文。
教程写明适用版本、前置服务、命令执行位置、预期结果、失败处理和清理范围。避免依赖作者的终端环境或凭据。
使用 GitHub 可渲染的 Markdown。用 Markdown 链接引用仓库中的图片和源码，以便检查路径。根目录以外的文档也应能直接打开。

迁移一页时，先核对已有内容、指向该页的链接、代码中的报错、测试清单和编译期引用。遇到同名文件先比较内容，合并有效信息。同步更新链接、脚本、测试输入清单和关联摘要后再移除旧内容。特别注意下列消费者。

| 页面 | 必须保留的功能 |
|---|---|
| [Catalog 配置](guides/zh/user-guide/configuration/catalogs.md) | Server、Connector API 和 Iceberg 的报错会将用户引导到这里核对静态文件和开发用 SQL 的类型拼写。 |
| [Variant](guides/zh/user-guide/connectors/iceberg/variant.md) | Iceberg 的统计读取错误可能附带此页的排查提示。 |
| [部署配置矩阵](guides/zh/user-guide/configuration/config-support.md) | `novarocks --config-support` 生成。Server 测试逐字节比对，Cargo 清单登记运行输入。 |

## 随公开功能更新

功能作者按[受影响的操作](guides/zh/developer-guide/contributing/README.md#功能变化时同步手册)在同一 PR 更新参考、全景、迁移建议和原例。默认行为变化即使没有声明差异也要选例复验。历史结论保留适用版本，内部重构未影响读者时无需改手册。

## 提交前检查

从仓库根目录运行，使用 Node.js 22 和 npm。依赖锁定在工具目录。只有首次使用或锁文件变化时才需要安装依赖。

```bash
npm ci --prefix tools/ci/docs-links --ignore-scripts --no-audit --no-fund
npm --prefix tools/ci/docs-links test
npm --prefix tools/ci/docs-links run check
git diff --check
```

[链接检查](../.github/workflows/docs-links.yml)核对仓库首页、文档首页、本页和 `docs/guides/` 中的本地 Markdown 链接和图片，以及其他 Markdown 指向这些页面的链接。文件名大小写与 Git 一致。标题锚点使用 GitHub 的生成规则。代码块、普通代码字面量和外部网址不作本地路径检查。

检查还会从每本中文手册的首页沿册内链接查找无法到达的页面。检查通过后按读者视角预览表格、标题和跳转。涉及可运行示例时按改动范围复核实际操作，不把链接可达当作命令成功。

PR 的 `docs-links` 作业做上述静态检查，`docs-reference` 作业编译产品并比对生成资料。两者都不运行教程示例。需要在本地复核首次试用、扩容、同机预算、月报、排序、JSON、摘要、会话授权或资源组选组的[选定示例](guides/zh/developer-guide/contributing/README.md#复核执行示例)时，先确认端口空闲，再用以下命令构建服务并运行示例。

```bash
cargo build --locked -p novarocks-server --bin novarocks --target-dir "$PWD/target"
python3 tools/ci/docs-examples.py target/debug/novarocks
```

修改产品声明、生成工具或生成页时，按[贡献流程](guides/zh/developer-guide/contributing/README.md#维护生成资料)在本地重建资料，再核对其与同版源码是否一致。PR 会运行同一条命令。

```bash
tools/ci/docs-reference.sh check
```

变更目录结构时，再检查旧目录和引用。

```bash
for name in testing workflow superpowers; do
  test ! -d "docs/$name" || exit 1
done
if test -d docs/design; then
  test "$(find docs/design -mindepth 1 -maxdepth 1 -print | sort | tr '\n' ' ')" = "docs/design/plans docs/design/specs "
fi
git grep -nE 'docs/(testing/|workflow/|superpowers/|design/(notes/|spikes/|[^/]+\.md))' -- docs novarocks tests ':!docs/AGENTS.md'
```

最后一条扫描应无命中（退出码 1）。
