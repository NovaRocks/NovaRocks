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

本文件适用于 `docs/` 及其子目录。先确定读者要完成的任务，再选择页面。

## 入口和内容归属

- 仓库 README 链接到[文档首页](README.md)。首页按首次运行、部署、查阅和开发分流。
- [用户手册](zh/user-guide/README.md)面向使用和运维人员。启动步骤写在教程中，通用语法、参数和 Connector 限制各自维护一份，通过相对链接串联。
- [开发者手册](zh/developer-guide/README.md)面向贡献者。说明模块责任、源码入口、验证方法和贡献流程。
- [架构决策](adr/README.md)和[技术博客](blog/)独立维护。历史文章中的能力描述有版本背景，当前产品说明以代码和验证为准。
- `docs/guides/` 中的现有专题按章节迁移。新手册使用 `docs/zh/user-guide/` 和 `docs/zh/developer-guide/`。目录入口为 `README.md`，其余页面和目录使用英文 `kebab-case`。英文译文可发布时再在 `docs/en/` 使用相同相对路径，不建空页。
- 测试输入、独立预期和工具随消费它们的测试维护。工作流材料按[仓库工作流约定](../AGENTS.md#12-project-development-workflow-and-knowledge-base)选择文档根。不要在手册中放入计划、临时验证记录或私有路径。
- 不在 `docs/` 下新增顶层的 `testing/`、`workflow/` 或 `superpowers/`。如需整理旧 `docs/design/`，其中只保留 `specs/` 和 `plans/` 两个一级目录。

## 写作与迁移

中文手册和维护指南使用中文，SQL、命令、配置名和报错保持原文。代码注释、日志、错误消息和提交信息使用英文。
教程写明适用版本、前置服务、命令执行位置、预期结果、失败处理和清理范围。避免依赖作者的终端环境或凭据。
使用 GitHub 可渲染的 Markdown。用 Markdown 链接引用仓库中的图片和源码，以便检查路径。根目录以外的文档也应能直接打开。

迁移一页时，先核对已有内容、指向该页的链接、代码中的报错、测试清单和编译期引用。同步更新引用后再移除旧内容。特别注意下列消费者。

| 页面 | 必须保留的功能 |
|---|---|
| [Catalog 配置](guides/deployment/catalogs.md) | Server 和 Iceberg 错误会将用户引导到这里排查配置。 |
| [Variant](guides/iceberg-v3/variant.md) | Iceberg 的统计读取错误可能附带此页的排查提示。 |
| [部署配置矩阵](guides/deployment/config-support.md) | `novarocks --config-support` 生成。Server 测试逐字节比对，Cargo 清单登记运行输入。 |

## 提交前检查

从仓库根目录运行，使用 Node.js 22 和 npm。依赖锁定在工具目录。只有首次使用或锁文件变化时才需要安装依赖。

```bash
npm ci --prefix tools/ci/docs-links --ignore-scripts --no-audit --no-fund
npm --prefix tools/ci/docs-links test
npm --prefix tools/ci/docs-links run check
git diff --check
```

[链接检查](../.github/workflows/docs-links.yml)核对仓库首页、文档首页、本页、新旧手册中的本地 Markdown 链接和图片，以及其他 Markdown 指向这些页面的链接。文件名大小写与 Git 一致。标题锚点使用 GitHub 的生成规则。代码块、普通代码字面量和外部网址不作本地路径检查。

检查通过后按读者视角预览表格、标题和跳转。涉及可运行示例时按改动范围复核实际操作，不把链接可达当作命令成功。

---

下面的目录规则适用于维护既有旧目录。新增和迁入的教程及部署说明使用上面的语言目录和手册入口。
涉及旧 `docs/design/` 的目录结构检查仅在该目录存在时运行。工作流材料的位置遵循仓库根目录的约定。

## 目录规则

`dev-workflow` 在当前请求和 memory 都没有可用外部文档根时，以 `docs/workflow/` 为 fallback `DOC_ROOT`。
该目录使用自身的 `specs/`、`plans/`、`archive/` 和可选 `umbrella/` 布局；此时不要把这些文件重定向到
`docs/design/`。

1. `docs/design/` 一级目录只能包含两个子目录：
   - `docs/design/specs/`
   - `docs/design/plans/`

2. 不要在 `docs/design/` 根目录直接新增 Markdown 文件。

3. 不要创建或恢复以下目录：
   - `docs/superpowers/`
   - `docs/design/notes/`
   - `docs/design/spikes/`

4. 如果工具、skill、模板或旧计划要求写入 `docs/superpowers/...`，在本仓库中必须改写为：
   - spec/design 文档写入 `docs/design/specs/`
   - implementation plan、roadmap、status、summary、recon、handoff 文档写入 `docs/design/plans/`

## 文档分类

- 设计/spec 文档放在 `docs/design/specs/`。
  - 推荐命名：`YYYY-MM-DD-<topic>-design.md`
  - 例外：roadmap、diagnosis 等若本质是设计输入，也可以放在 `specs/`，但不要放在 `docs/design/` 根目录。

- 实施计划、执行记录、状态、PR summary、recon findings、handoff 放在 `docs/design/plans/`。
  - 推荐命名：`YYYY-MM-DD-<topic>.md`

- 面向用户的技术博客放在 `docs/blog/`，教程和部署指南放在 `docs/guides/`，不要混入 `docs/design/`。

## 移动和引用修正

整理文档时，如果发现旧路径，必须同步修正引用：

- `docs/superpowers/specs/` -> `docs/design/specs/`
- `docs/superpowers/plans/` -> `docs/design/plans/`
- `docs/design/notes/` -> `docs/design/plans/`
- `docs/design/spikes/` -> `docs/design/specs/`
- `docs/design/<file>.md` 根目录散落文件 -> 按文档性质移动到 `specs/` 或 `plans/`

如果目标目录已经有同名文件，不要直接覆盖。先比较内容：

- 内容相同：删除旧路径副本。
- 只有路径引用差异：保留 `docs/design/...` 中引用已修正的版本，删除旧路径副本。
- 内容不同：合并有意义的新增内容后再删除旧路径副本。

## 语言和风格

- 设计文档、计划文档和 agent 指导文档使用中文。
- 代码注释、日志、错误信息、commit message 使用英文。
- 文档内容应直接描述约束、方案和验证方式，避免写成聊天记录。

## 完成前检查

涉及 `docs/` 结构的变更，在结束前至少运行：

```bash
git diff --check
test "$(find docs/design -mindepth 1 -maxdepth 1 -print | sort | tr '\n' ' ')" = "docs/design/plans docs/design/specs "
test ! -d docs/superpowers
rg -n "docs/superpowers|docs/design/(notes/|spikes/|[^/]+\\.md)" docs src tests -g '!docs/AGENTS.md'
```

最后一条扫描必须无命中。`docs/design/notes/...`、`docs/design/spikes/...`、
`docs/superpowers/...`、`docs/design/<file>.md` 根目录引用都必须修正。
