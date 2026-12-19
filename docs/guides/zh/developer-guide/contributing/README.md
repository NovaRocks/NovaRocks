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

[编写参考条目](references.md) · [检查遗漏的重载](references.md#用检查器演示缺一个重载) · [复核执行示例](#复核执行示例)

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
  docs/guides/zh/user-guide/configuration/keys.md docs/guides/zh/user-guide/configuration/session.md \
  docs/guides/zh/user-guide/functions/index.md docs/guides/zh/user-guide/connectors/iceberg/table-property-index.md
tools/ci/docs-reference.sh check
```

以 `current_groups` 为例，核对生成页的类别、空参数和数组返回类型，再在目标服务运行[对照 SQL](../development/README.md#从-sql-核对签名)。如果本机源码与页面已经一致，`write` 不应产生差异。发现差异先核对源码及生成器，修正后重建。临时路径、部署凭据和当前用户的会话值不应进入页面。

## 怎样核对一份手册改动

1. 从两本手册中选对读者和入口。用户需要可以操作的步骤，开发者需要实现位置和验证方法。新专题从同册首页或主题页链接过去，并提供返回入口。
2. 核对实际版本和依赖。在仓库根按[文档检查说明](../../../../AGENTS.md#提交前检查)安装 Node.js 22 和锁定的工具依赖。运行下面的检查，修正大小写、失效锚点和从首页到不了的页面。
3. 预览标题、表格和代码块。复制正文中的命令，在干净的独占目录执行。检查预期成功、拒绝条件和清理。涉及目录或表名时使用独占的测试对象。
4. 只改函数解释时，用实际语句核对示例。修改公开声明时，另外重建生成页。改到下表的输入或预期时，另做[执行检查](#复核执行示例)。

```bash
npm --prefix tools/ci/docs-links test
npm --prefix tools/ci/docs-links run check
git diff --check
```

例如，修改标题导致原有链接失败时，先检查引用方中使用的锚点。修改目录位置时，再查错误提示、测试夹具和生成器中的文件名。链接检查不会分析代码块里的路径，也不会运行 SQL。

## 复核执行示例

[示例脚本](../../../../../tools/ci/docs-examples.py)读指定位置的内容。配置从正文的文件写入示例中提取，SQL 和预算片段由代码块前的 `<!-- example:名称 -->` 唯一标记。移动代码块时带上标记。脚本不把 Markdown 交给 Shell 执行。

| 正文输入 | 做什么检查 | 改动后如何判断 |
|---|---|---|
| [首次查询](../../user-guide/getting-started/README.md)和[扩容](../../user-guide/deployment/README.md) | 临时目录、随机共享秘密，先组合进程，再独立 FE 和一个、三个 BE。核对就绪成员、`SELECT 1` 和 `first-query` | 各次都应返回 Asia 400 和 Europe 200。检查每个 BE 的节点名和进程身份 |
| [角色预算](../../user-guide/deployment/sizing.md#同机四进程) | 在另一套目录按 `budget` 标记将四段配置分给所有角色、FE 或 BE，先查键的归属，再对各目录运行 `--print-config` | 检查预检是否成功。容量余量和负载下的效果仍要实测 |
| [迁移前后](../../user-guide/migration/monthly-report.md)与[月报](../../user-guide/sql-statements/monthly-sales.md) | 独立三 BE 就绪后在 NovaRocks 上执行 `report-source`、`report-target`、`report-totals` | 源式期待 `regexp_like` 函数查找失败。按六笔订单手算，核对目标明细五行、总表四行的列名、类型、顺序、数值和 NULL。这里没有启动 Trino |

先确认 [四个进程的端口](../../user-guide/deployment/README.md)空闲，按[文档检查说明](../../../../AGENTS.md#提交前检查)构建并运行。失败时根据文件、行号或角色定位。比如将月报中的 `100.0` 临时改成 `90.0`，Asia 的完成率会从 80 变成 72。查看 `report-totals` 的差异后撤销这一处并重跑。改预期要给出独立演算或同版用例，避免直接抄回实际输出。正常返回和断言失败都会停止子进程并删除临时目录。若外部强制中断，先核实进程命令和目录归属，再按[停止流程](../../user-guide/deployment/README.md)清理。

[链接检查](../../../../../.github/workflows/docs-links.yml)检查结构和已提交的参考资料。[示例工作流](../../../../../.github/workflows/docs-examples.yml)按 PR 路径筛选，再比较上述页面中的已选代码块和配置写入片段。只改说明文字可跳过编译。改选中片段、脚本内预期、生成工具、生成页或工作流列出的产品来源，会构建服务、运行示例并[核对参考资料](references.md#核对工作流会不会选中这次改动)。手动触发也执行这些步骤。新加输入或声明来源时同时复核路径筛选与脚本判断。

需要外部服务的步骤由改动该场景的作者单独验证。按[湖上读写](../../user-guide/connectors/iceberg/README.md)、[成员恢复](../../user-guide/administration/replace-worker.md)或[性能案例](../../user-guide/performance/README.md)说明准备独占资源，记录版本、原始结果和清理情况。凭据、写入、故障注入和基准测试不放入上述示例检查。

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
