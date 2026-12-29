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

# 把一次行为变化写成读者能用的参考

[贡献流程](README.md) · [文档维护](../../../../AGENTS.md)

从一次实际提问出发。能查到名字以后，读者还需要知道选哪种写法、怎样判断成功、失败时保留了什么。每条说明都应在目标版本查声明、执行代码和独立预期。保留一份负责解释的正文，教程、迁移和诊断页链接到它。

## 确定要写到哪里

| 变化 | 正文需要回答的问题 | 核对方式 |
|---|---|---|
| 语句或子句 | 对什么对象执行，哪些选项能组合，成功后返回或改变什么，失败后怎样核对 | 从文法分别追到普通分派、预编译等入口和具体执行方。逐条对照语句索引。文法能解析的形式可能还会被拒绝 |
| 函数重载 | 参数次序、单位、返回类型、NULL 和异常如何处理 | 从公开签名进入正确的函数小节，核对输入边界、返回列类型和一条最小查询 |
| 部署配置 | 文件、角色、适用条件、单位、范围、缺省来源、重启要求及验证方式是什么 | 对目标目录做预检，检查实际使用它的操作。不能把只能设为 false 的开关列成可用后端 |
| 会话属性 | 谁决定默认值，能设什么，影响哪段执行，如何撤销 | 在同一连接 SET、SHOW、执行、RESET，再用新连接对照。区分生效、受限、无执行效果和拒绝 |

例如，`CREATE TABLE dst (LIKE src)` 的读者关心是否复制数据、可否加列和能否带走属性。用独占表查定义和行数，分别试加列与 `INCLUDING PROPERTIES`，在建表语法旁说明限制。只给一条成功的建表语句无法回答这三个问题。

[文本](../../user-guide/functions/strings.md#reverse-文本)、[字节](../../user-guide/functions/binary.md#reverse-字节)和[数组](../../user-guide/functions/collections.md#reverse-数组)都能反转。三者分别按码点、字节、元素处理。相同语义的多种数值宽度可以共用一段说明。设置易混时直接给[部署键与 Session 属性](../../user-guide/configuration/lookup.md#taskconcurrency-和-task_concurrency)的对照，写出失败和成功各能证明什么。

## 将正文接到查阅入口

在用户手册条目标题的第一个行内代码中写名称，紧跟一个独立的 HTML 注释。下面分别展示同名跨族函数、系统属性和部署键的写法。注释只指定正文位置，不能新增产品能力。

```markdown
### `reverse` 文本

<!-- doc:function (varchar(x)) -->

按码点倒序。这里写清返回值及示例。

### `enable_dynamic_filtering`

<!-- doc:session 系统 -->

说明部署默认值、当前连接和计划改变的条件。

### `node.id`

<!-- doc:config node.properties -->

说明每个角色怎样选择标识，并核对安装身份。
```

同名函数全部重载共享一节时写 `<!-- doc:function -->`。要分开解释时使用签名索引中的参数类型，多个精确选择用 ` | ` 分隔，例如 `(char(x)) | (varchar(x))`。无参形式写 `()`。同名跨族的各节都用精确选择。Catalog 属性按生成索引的分组写 `<!-- doc:session Iceberg -->`。配置按矩阵的文件列区分，例如 `catalog/*.properties`。兼容占位和已拒绝项在原始清单中保留状态，不声明可执行入口。

## 普通表属性

只在[普通表属性正文](../../user-guide/connectors/iceberg/table-properties.md)使用紧随名称标题的 `<!-- doc:table 公开 -->` 或 `<!-- doc:table 受限 -->`。一个 SQL 名对应一处解释。修改属性时同步检查默认值、类型、重置以及实际消费路径。MV 存储和过程选项不参与。

生成器直接调用 `table_property_declarations()`，跳过隐藏声明，另外读取 `UNSUPPORTED_TABLE_PROPERTY_NAMES`。修改名称、可见性或名单后运行 `tools/ci/docs-reference.sh write` 并查看[差异](../../user-guide/connectors/iceberg/table-property-index.md)。出现未知条目时先查声明归属。不要给隐藏键加公开标记，也不要只编辑生成文件。

[从公开变化追到受影响的手册与示例](README.md#功能变化时同步手册)。对照声明时保留作用域、重载、状态和对应版本。部署矩阵中的声明角色不能说明哪个角色允许显式设置，见[每节点内存限制](../../user-guide/configuration/lookup.md#声明角色和允许设置的角色)。

## 从四份声明找到五个产物

定位时先分对象，再在对象内查名字。`tools/ci/docs-reference.sh` 调同一检出的服务命令和 [documentation 示例](../../../../../novarocks/server/process/examples/documentation.rs)产生四份原始 Markdown。[合成器](../../../../../tools/ci/docs-links/reference.js)读取手写条目，为每行找正文，并额外产出一份按部署键查阅的导航。

| 对象与生成入口 | 需要核对的声明和结果 | 独立检查 |
| --- | --- | --- |
| 函数，`documentation functions` | [内建函数](../../../../../novarocks/scalar/builtin-functions/src/lib.rs)参与服务的实际组合。取 `public_function_overloads()`，按名称和参数列表匹配[签名索引](../../user-guide/functions/index.md)。新增返回类型差异也要看生成行 | `SHOW FUNCTIONS LIKE 'reverse'`，分别运行[文本、字节、数组](../development/functions.md)的调用，不能仅以同名为通过 |
| 部署，`novarocks --config-support` | [支持矩阵的生成](../../../../../novarocks/server/process/src/deployment_config/effective.rs)读取文件、键、声明角色和状态。[矩阵](../../user-guide/configuration/config-support.md)保持原始内容，作用明确的项另见[按键导航](../../user-guide/configuration/keys.md) | `node.id` 在 node.properties 可用，在 config.properties 属于明确拒绝项。角色是每行要保留的事实。检查文件名和实际预检，不能因另一文件已有同名条目就给它补链接 |
| 会话，`documentation session` | [系统注册](../../../../../novarocks/query/statements/src/sql/session/registry/declarations.rs)和[Catalog 工厂](../../../../../novarocks/server/process/src/connector_manifest.rs)按作用域形成[会话表](../../user-guide/configuration/session.md)。隐藏项跳过，生效和受限项需要解释。无执行效果和不支持的行保留状态 | 对照 `SHOW SESSION LIKE 'enable_dynamic_filtering'` 的当前值与默认值，再做[动态过滤对照](../../user-guide/performance/profile.md)。生成的公开基准不会读取读者集群的覆盖值 |
| 普通表，`documentation table` | [普通表声明](../../../../../novarocks/connector/iceberg/src/table_properties.rs)的可见项和受限名单生成[表属性索引](../../user-guide/connectors/iceberg/table-property-index.md)。匹配名称和公开或受限状态 | 用[文件大小实验](../development/iceberg-practice.md)分别验 ALTER、原始值和新文件。即使 `SET SESSION lake.target_max_file_size` 被拒绝，也不能据此从普通表索引删除该项 |

返回值、属性默认值、支持状态和角色变更未必改变标题。索引行变化靠同版重建发现，错误的文字承诺还需对照消费方和示例。`function`、`config`、`session`、`table` 四种标记不能互相补缺。

## 在其他页面引用声明状态

迁移或选型表需要再次给出**本版声明**时，在单元格内紧挨可见对象前放 `ref:` 注释。不要把注释放在段首单独成块。检查器读取紧随其后的代码形式名称、一个空格和状态，直到单元格结束或换行标签。以下演示[迁移表](../../user-guide/migration/compatibility.md)的写法。

```markdown
| 作用域 | 本版声明 |
|---|---|
| 文本与 JSON | <!-- ref:function (json, jsonpath) / (varchar(x), jsonpath) -->`json_extract_scalar` 已安装 |
| 部署文件 | <!-- ref:config config.properties -->`task.concurrency` supported |
| 系统会话 | <!-- ref:session 系统 -->`task_concurrency` 生效 |
| 普通表 | <!-- ref:table 受限 -->`sorted_by` 受限 |
```

函数按括号内的输入类型核对已安装的重载，用 ` / ` 分开多个签名。会话用索引的栏目和状态，部署用文件名和矩阵状态，`unsupported (…)` 与 `accepted-no-effect` 分别写“不支持”和“无执行效果”。普通表按“公开”或“受限”核对。遇到冲突从报错行回查对应声明和引用。公开状态变了，更新关联引用，重新核实受影响的迁移建议。

多个页面可以引用同一项。`ref:` 不承担 `doc:` 的正文职责，也不从索引缺行推断对象不存在。旧版本观察、实际可设置的角色和替代方案另列条件，不加本版标记。不要给未枚举的表函数标上“不支持”。

## 让一次改名留下可复查的差异

用[函数副本](../development/scalar-practice.md)练习新增。改名和状态转换可以用下文的输入副本演练，不需要把练习名装到生产目录。以下示例读取本版四份索引和已有正文，通过真实匹配器仅替换一行输入。`practice_file_size` 只存在于这次演示。

```bash
node --input-type=module <<'JS'
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { files, keys, render, sections } from './tools/ci/docs-links/reference.js';
const root = 'docs/guides/zh/user-guide/';
const read = file => readFileSync(root + file, 'utf8');
const generated = Object.values(files);
const inputs = Object.fromEntries(generated.map(file => [file, read(file)]));
const pages = execFileSync('git', ['ls-files', '-z', '--', root], {encoding:'utf8'})
  .split('\0').filter(name => name.endsWith('.md')).map(name => name.slice(root.length));
const claims = pages.filter(file => !generated.includes(file) && file !== keys)
  .flatMap(file => sections(file, read(file)));
const strict = new Set(Object.keys(files));
const changed = {...inputs, [files.table]:
  inputs[files.table].replaceAll('target_max_file_size', 'practice_file_size')};
assert.throws(() => render(changed, claims, strict), e => {
  console.log(e.message);
  return e.message.includes('target_max_file_size 公开') &&
    e.message.includes('practice_file_size 公开');
});
const result = render(inputs, claims, strict);
assert.equal(result.output[files.table], read(files.table));
JS
```

- **新增或拆重载。** 先给新签名一个有输入输出的段落，确认索引实际跳到它。若一族使用未指定参数列表的通用标记，逐项查实语义是否仍能共用。
- **改名。** `Unknown reference targets` 报告旧标题的位置，`Missing sections` 报告新声明行和作用域。实际改名应同步正文、普通入链及示例。仅改 URL 无法修正名称。
- **状态转换。** 例如模拟把普通表 `sorted_by` 由受限改为公开，旧受限条目与缺失的公开说明会同时报出。真实库中它仍受限。若 `initial_splits_per_node` 将来产生执行效果，需要新增对应系统会话说明。这些都是模拟变化，当前状态以产品声明和消费路径为准。
- **隐藏与撤销。** 在独立副本中临时把 `target_max_file_size` 的隐藏位从 false 改为 true，重建时旧段落被报为未知目标。只从索引删一行会被再次生成。练习完成后恢复声明和手写说明，重新 `check`，核对工作树没有多出的索引或练习名。

## 核对声明来源

[文档链接工作流](../../../../../.github/workflows/docs-links.yml)静态检查已提交的资料，并在 `docs-reference` 作业中从 Rust 声明重建后比较。重建只覆盖四份声明，正文的说法仍需人工核对。核对源码与索引是否一致时，注意注册表以外的默认值和类型来源。

- `SessionExecutionSettings::default` 在 [session.rs](../../../../../novarocks/query/statements/src/sql/session.rs)。语义和优化器默认值分别看 [sql_mode.rs](../../../../../novarocks/sql/planner/src/sql_mode.rs) 与 [options.rs](../../../../../novarocks/sql/planner/src/optimizer/options.rs)。例如 `max_reordered_joins` 的默认值 8 来自 `SessionOptimizerSettings::DEFAULT_MAX_REORDERED_JOINS`。
- [部署登记](../../../../../novarocks/server/process/src/deployment_config/declarations.rs)除自身清单外还组合 Iceberg 与 [Paimon 的声明](../../../../../novarocks/connector/paimon/src/role_binding.rs)。配置有条目不足以证明 Connector 当前能读数据。
- 普通表除 [table_properties.rs](../../../../../novarocks/connector/iceberg/src/table_properties.rs) 和子目录外，还要查[版本默认值](../../../../../novarocks/connector/iceberg/src/catalog_control/catalog_mutation.rs)与[属性类型](../../../../../novarocks/connector/types/src/property.rs)。

## 验证一次修改

在仓库根使用 Node.js 22，首次安装依赖后按改动选择命令。

```bash
npm ci --prefix tools/ci/docs-links --ignore-scripts --no-audit --no-fund
npm --prefix tools/ci/docs-links run gaps
npm --prefix tools/ci/docs-links run reference
npm --prefix tools/ci/docs-links test
npm --prefix tools/ci/docs-links run check
```

`gaps` 从当前索引列出缺少解释的对象。`reference` 用现有声明行更新跳转，保留部署矩阵的字节内容，单独生成[按键查阅页](../../user-guide/configuration/keys.md)。移动标题时要同时更新普通入链。重复声明、指向不存在的对象和过时的链接都需要修正。代码块里的示例不会成为条目。

修改产品声明、生成逻辑或输出时，在本地执行[完整重建](README.md#维护生成资料)。它从同版产品取得四份原始结果，再与正文合成导航。例如 Iceberg 的[会话属性](../../../../../novarocks/server/process/src/connector_manifest.rs)变化也要重建。链接检查只能发现结构问题，语义、适用范围和示例结果仍要用同版运行或已有测试核对。

## 用检查器演示缺一个重载

下面从手册读取两份配置索引，仅在内存中构造函数样本，不修改手册和服务。先按上文安装 Node 依赖，从仓库根运行。样本把一条新的字节签名加入声明，起初只给文本签名写了正文。

```bash
node --input-type=module <<'JS'
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { files, render, sections } from './tools/ci/docs-links/reference.js';
const catalog = {
  [files.function]: '| `reverse` | scalar | `varchar(x)` | `varchar(x)` |\n' +
                    '| `reverse` | scalar | `varbinary` | `varbinary` |\n',
  [files.table]: readFileSync('docs/guides/zh/user-guide/' + files.table, 'utf8'),
  [files.config]: readFileSync('docs/guides/zh/user-guide/' + files.config, 'utf8'),
  [files.session]: readFileSync('docs/guides/zh/user-guide/' + files.session, 'utf8')
};
const text = sections('functions/strings.md',
  '### `reverse` 文本\n\n<!-- doc:function (varchar(x)) -->\n');
const bytes = sections('functions/binary.md',
  '### `reverse` 字节\n\n<!-- doc:function (varbinary) -->\n');
const strict = new Set(['function']);
assert.throws(() => render(catalog, text, strict), error => {
  console.log(error.message);
  return error.message.includes('reverse (varbinary)');
});
const fixed = render(catalog, [...text, ...bytes], strict);
assert.equal(fixed.counts.function, '2/2');
console.log(fixed.counts.function);
JS
```

先看到 `Missing sections` 和 `reverse (varbinary)`，补齐后看到 `2/2`。真实目录还包含数组实现。若把同名的多个签名全部交给一个无选择条件的标记，结构检查无法判断段落是否讲清了每种行为。审查者仍需对照每种输入的含义和实际输出。

标题改名后即使标记未变，原跳转也可能失效。先用 `npm --prefix tools/ci/docs-links run reference` 重建，再查普通入链和差异，最后执行 `run check`。检查器的[独立样本](../../../../../tools/ci/docs-links/reference.test.js)也覆盖标题变化、同名重载和重复声明。若实际产品的签名或配置发生改变，改用 `tools/ci/docs-reference.sh write` 从编译结果重建并提交同一改动涉及的页面。
