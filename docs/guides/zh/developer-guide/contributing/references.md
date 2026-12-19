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

修改产品声明、生成逻辑或输出时再执行[完整重建](README.md#维护生成资料)。它从同版产品取得四份原始结果，再与正文合成导航。检查函数、部署、会话和普通表属性的实际声明位置是否被[工作流](../../../../../.github/workflows/docs-examples.yml)覆盖。例如 Iceberg 的[会话属性](../../../../../novarocks-server/library/src/connector_manifest.rs)变化也要重建。链接检查只能发现结构问题，语义、适用范围和示例结果仍要用同版运行或已有测试核对。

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
