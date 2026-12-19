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

# 提交改动

[如何核对改名和新增重载](references.md#用检查器演示缺一个重载)

[编写和校验参考条目](references.md)

[开发者手册](../README.md) · [选择验证方式](../testing/README.md) · [仓库约定](../../../../../AGENTS.md)

## 明确改动范围

从用户可观察到的输入、输出和失败条件开始。按[应用职责](../architecture/README.md)定位实现，检索[已有架构决策](../../../../adr/README.md#领域索引)。改变模块职责、长期契约或接受需要解释的取舍时，记录或替代相应 ADR，在 PR 说明影响。普通说明修订可在模板的 ADR 项写 `N/A`。

## 维护生成资料

先按[参考条目说明](references.md#验证一次修改)安装文档工具依赖。下面的命令在仓库根目录运行，沿用[开发环境](../getting-started/README.md)。修改下表任一来源后重新生成。仅检查当前源码和页面是否一致时，直接运行 `check`。

| 发布页面 | 来源 |
|---|---|
| [普通表属性](../../user-guide/connectors/iceberg/table-property-index.md) | 参考程序的 `table` 子命令调用 [Iceberg 普通表声明](../../../../../novarocks/connector/iceberg/src/table_properties.rs) |
| [部署配置矩阵](../../user-guide/configuration/config-support.md) | `novarocks --config-support`，配置声明在[服务配置](../../../../../novarocks-server/library/src/deployment_config/) |
| [Session 属性](../../user-guide/configuration/session.md) | [会话注册表](../../../../../novarocks/query/statements/src/sql/session/registry.rs)和[Connector 清单](../../../../../novarocks-server/library/src/connector_manifest.rs) |
| [公开函数签名](../../user-guide/functions/index.md) | [实际安装的公开重载](../../../../../novarocks/scalar/functions/src/pure_catalogue.rs)，由[开发示例程序](../../../../../novarocks-server/library/examples/documentation.rs)读取 |

```bash
tools/ci/docs-reference.sh write
git diff -- docs/guides/zh/user-guide/configuration/config-support.md \
  docs/guides/zh/user-guide/configuration/session.md docs/guides/zh/user-guide/functions/index.md
tools/ci/docs-reference.sh check
```

以 `current_groups` 为例，核对生成页的类别、空参数和数组返回类型，再在目标服务运行[对照 SQL](../development/README.md#从-sql-核对签名)。如果本机源码与页面已经一致，`write` 不应产生差异。发现差异先核对源码及生成器，修正后重建。临时路径、部署凭据和当前用户的会话值不应进入页面。

## 怎样核对一份手册改动

1. 从两本手册中选对读者和入口。用户需要可以操作的步骤，开发者需要实现位置和验证方法。新专题从同册首页或主题页链接过去，并提供返回入口。
2. 核对实际版本和依赖。在仓库根按[文档检查说明](../../../../AGENTS.md#提交前检查)安装 Node.js 22 和锁定的工具依赖。运行下面的检查，修正大小写、失效锚点和从首页到不了的页面。
3. 预览标题、表格和代码块。复制正文中的命令，在干净的独占目录执行。检查预期成功、拒绝条件和清理。涉及目录或表名时使用独占的测试对象。
4. 只改函数解释时，用实际语句核对示例。修改公开声明时，另外重建生成页。涉及端口、角色文件和首次启动时，确认示例端口空闲，再按[文档检查说明](../../../../AGENTS.md#提交前检查)执行 `tools/ci/docs-examples.py`。该脚本覆盖首次试用和独立角色示例，其他专题需要按实际改动单独复核。

```bash
npm --prefix tools/ci/docs-links test
npm --prefix tools/ci/docs-links run check
git diff --check
```

例如，修改标题导致原有链接失败时，先检查引用方中使用的锚点。修改目录位置时，再查错误提示、测试夹具和生成器中的文件名。链接检查不会分析代码块里的路径，也不会运行 SQL。

## 检查并提交流程

1. 同步更新受影响的说明、示例和测试。按[文档规则](../../../../AGENTS.md#提交前检查)检查标题、链接、示例和旧引用。目录迁移还要查代码诊断和测试清单。
2. 按[测试范围](../testing/README.md)执行验证。保留失败输出，对需要外部输入的未运行项写明原因。
3. 查看工作树并逐个选择要提交的文件。示例仅修改一份函数讲解页，按实际改动替换路径和英文提交说明。

```bash
git status --short
git diff --check
git add -- docs/guides/zh/user-guide/functions/scalar.md
git diff --cached --check
git diff --cached
```

确认暂存区只有预期内容再提交，例如 `git commit -m "Clarify array indexing in the scalar function guide"`。按 [PR 模板](../../../../../.github/PULL_REQUEST_TEMPLATE.md)说明变更、命令、结果、未运行项及 ADR 影响。推送后核对 PR 的实际提交和检查结果，区分[本地验证、PR 检查和合并队列](../testing/test-governance.md#pr-准入链路)。

## 审查一项跨章改动

从用户能看到的差异开始。新增重载时先点开索引对应的签名，检查正常值、NULL、错误和结果类型。再从开发者页找到贡献函数、测试和生成入口。变动部署和会话项时核对实际消费者、适用角色、默认来源及撤销方法。改名或移动页时搜索源码中的诊断文字、文档输入和普通入链。把需要专用服务的验证单列，交代是否实际执行以及用的版本。
