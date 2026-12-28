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

## 功能变化时同步手册

从用户能指认的一处差异开始。把旧版本和新版本放在相同的角色、Catalog、表格式和权限下，先列出用户该改哪一步、看到什么值或错误、会留下哪些数据。改动功能的人在**同一个 PR** 更新相关正文和入口，评审者沿同一条路径复查。读者如何识别版本见[概览](../../user-guide/overview/README.md#这份手册适用于哪个版本)。

| 变更 | 在哪里核对 | 什么可以保留 |
|---|---|---|
| 函数解除限制 | 查[公开签名](../../user-guide/functions/index.md)与[JSON 正文](../../user-guide/functions/json.md#json_extract_scalar)，再查[原名迁移](../../user-guide/migration/compatibility.md)、报表和结果表。`json_extract_scalar` 有文本和 JSON 两种输入，原来建议强制改写的地方都要重审 | 若业务确实需要转整数、自定缺省值，仍保留对应 SQL/JSON 示例。`json_extract` 另查，不能按名字前缀一起改 |
| 设置新增、改变默认值或撤销 | 按文件与作用域查声明、使用条件、全景、迁移和调优示例。假如 `task_concurrency` 开始改变并行度，要重查会话说明和执行效果 | `task.concurrency` 是另一份部署声明，单独核对。设置成功或能在 SHOW 中查到不能证明已用于执行 |
| 只有执行行为变化 | 即使没有签名和手册差异，也从受影响的操作找原例。例如普通排序改变时复验[分页](../../user-guide/migration/results.md#先确定哪几行会入选)，比较实际入选的值、类型和顺序 | 3、NULL、1 取两行，默认升序从旧观察的 NULL、1 变为 1、3。显式升序 NULLS LAST 仍为 1、3，降序仍为 3、1。只比较行数会漏掉变化 |
| 内部重构 | 核对公开输入、默认值、错误和副作用是否保持 | 均不变就无需改手册。历史对照保留当时版本和条件 |

说明行为的正文维护一份，其他页面只写本场景的判断和跳转。改正文后沿入链查全景、迁移和实践，再查依赖默认值却没写出这个名字的示例。反过来，碰到索引里没有的对象，要先看[声明范围](references.md#从四份声明找到五个产物)，例如 FROM 中的表函数还要查语句准入。

**在本地选例。** 只修措辞且输入、展示、结论都没变时，检查链接、结构和渲染。公开声明、生成程序或生成页变了就重建。改到行为、示例或展示结果时，用读者拿到的原例和相关原生用例复验。即使只改了展示数字，也要分别将实际输出和展示表对照手算或已核实的预期。用例相近时先确认它读到的确实是手册输入。

**在 PR 中说明证据。** 列出变更前后条件、实际构件、原例、验证方法、结果与清理。缺少独立服务时写明 `NOT_RUN`、原因、受影响的判断和复验入口。例如没有独占湖表时，明确说明只验证了表达式，尚需按[第一张表](../../user-guide/getting-started/first-iceberg-table.md)准备目标并写后回读。不要发布凭据。每个 PR（包括纯文案）都会运行 [docs-links 与 docs-reference](../../../../../.github/workflows/docs-links.yml)，分别核对静态结构和同版重建结果。它们都不替作者运行教程。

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
4. 只改函数解释时，用实际语句核对示例。修改公开声明时，另外重建生成页。改到下表的输入或预期时，可用[本地示例脚本](#复核执行示例)复核。

```bash
npm --prefix tools/ci/docs-links test
npm --prefix tools/ci/docs-links run check
git diff --check
```

例如，修改标题导致原有链接失败时，先检查引用方中使用的锚点。修改目录位置时，再查错误提示、测试夹具和生成器中的文件名。链接检查不会分析代码块里的路径，也不会运行 SQL。

## 复核执行示例

[示例脚本](../../../../../tools/ci/docs-examples.py)读指定位置的内容。配置从正文的文件写入示例中提取，SQL、预算和策略片段由代码块前的 `<!-- example:名称 -->` 唯一标记。移动代码块时带上标记。脚本不把 Markdown 交给 Shell 执行。

| 正文输入 | 做什么检查 | 改动后如何判断 |
|---|---|---|
| [首次查询](../../user-guide/getting-started/README.md)和[扩容](../../user-guide/deployment/README.md) | 临时目录、随机共享秘密，先组合进程，再独立 FE 和一个、三个 BE。核对就绪成员、`SELECT 1` 和 `first-query` | 各次都应返回 Asia 400 和 Europe 200。检查每个 BE 的节点名和进程身份 |
| [角色预算](../../user-guide/deployment/sizing.md#同机四进程) | 在另一套目录按 `budget` 标记将四段配置分给所有角色、FE 或 BE，先查键的归属，再对各目录运行 `--print-config` | 检查预检是否成功。容量余量和负载下的效果仍要实测 |
| [迁移前后](../../user-guide/migration/monthly-report.md)与[月报](../../user-guide/sql-statements/monthly-sales.md) | 独立三 BE 就绪后在 NovaRocks 上执行 `report-source`、`report-target`、`report-totals` | 按六笔订单手算，分别核对源式与目标式的五行明细、总表四行的列名、类型、顺序、数值和 NULL。另将两处 `sales-table` 表头、分隔行和显示值与手算结果比较，迁移表还要检查百分号。这里没有启动 Trino |
| [排序与 JSON](../../user-guide/migration/results.md)和[摘要](../../user-guide/functions/statistics.md) | 执行三种 `topn-` 查询、`json-scalar` 和 `restore-sketches`，核对列名、类型、顺序和完整结果 | 升序两次都选 1、3，降序选 3、1。JSON 标量是文本 2，缺键是 NULL。摘要恢复返回 2、30、10.0、2，真正落表要另验 |
| [系统规则](../../user-guide/security/access.md#系统规则和目录规则)和[资源组](../../user-guide/administration/resources.md#启用文件资源组) | 从 `session-permissions` 和 `resource-groups` 提取 JSON，另起独立 FE 和 BE。用 alice 和 bob 试 SET、WITH SESSION、请求头和 RESET，再按原查询 ID 交叉查看详情 | 检查终态、错误、结果和设置或清除的响应头。bob 可看 alice 的查询，反向返回 403。`jdbc-demo`、`batch` 应分别选中 `global.interactive`、`global.batch`。选组不验证排队，目录授权另需 Catalog |

先确认 [四个进程的端口](../../user-guide/deployment/README.md)空闲，按[文档检查说明](../../../../AGENTS.md#提交前检查)构建并运行。失败时根据文件、行号或角色定位。比如将月报中的 `100.0` 临时改成 `90.0`，Asia 的完成率会从 80 变成 72。查看 `report-totals` 的差异后撤销这一处并重跑。改预期要给出独立演算或同版用例，避免直接抄回实际输出。正常返回和断言失败都会停止子进程并删除临时目录。若外部强制中断，先核实进程命令和目录归属，再按[停止流程](../../user-guide/deployment/README.md)清理。

验证检查器本身时，一次只改一处输入。比如只将某张月报表格里 Oceania 的销售额从 NULL 改成 0，不改 SQL 和预期，报错应指明那一页及错值。只对调资源组的两条选择器，配置仍合法，但 JDBC 会进入批处理组。只把允许 alice 设置属性的规则改为拒绝，SET 应先失败。每次撤销样本改动后，用原例重新确认结果。

PR 的[文档链接检查](../../../../../.github/workflows/docs-links.yml)分两个作业。`docs-links` 核对结构和已提交的参考资料，`docs-reference` 编译产品并运行 `tools/ci/docs-reference.sh check`，页面与声明不一致时失败。两者都不运行示例，也不会替作者改写页面。示例脚本供作者在本地按需运行。修改产品声明或生成逻辑时，先[核对声明来源](references.md#核对声明来源)，再按[维护生成资料](#维护生成资料)重建。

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

确认暂存区只有预期内容再提交，例如 `git commit -m "Clarify array indexing in the scalar function guide"`。按 [PR 模板](../../../../../.github/PULL_REQUEST_TEMPLATE.md)说明变更、命令、结果、未运行项及 ADR 影响。推送后核对 PR 的实际提交和检查结果，区分[开发验证、PR 检查和手动回归](../testing/README.md)。

## 审查一项跨章改动

从用户能看到的差异开始。新增重载时先点开索引对应的签名，检查正常值、NULL、错误和结果类型。再从开发者页找到贡献函数、测试和生成入口。变动部署和会话项时核对实际消费者、适用角色、默认来源及撤销方法。改名或移动页时搜索源码中的诊断文字、文档输入和普通入链。把需要专用服务的验证单列，交代是否实际执行以及用的版本。
