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

[开发者手册](../README.md) · [选择验证方式](../testing/README.md) · [仓库约定](../../../../../AGENTS.md)

## 明确改动范围

从用户可观察到的输入、输出和失败条件开始。按[应用职责](../architecture/README.md)定位实现，检索[已有架构决策](../../../../adr/README.md#领域索引)。改变模块职责、长期契约或接受需要解释的取舍时，记录或替代相应 ADR，在 PR 说明影响。普通说明修订可在模板的 ADR 项写 `N/A`。

## 维护生成资料

下面的命令在仓库根目录运行，沿用[开发环境](../getting-started/README.md)。修改下表任一来源后重新生成。仅检查当前源码和页面是否一致时，直接运行 `check`。

| 发布页面 | 来源 |
|---|---|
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
