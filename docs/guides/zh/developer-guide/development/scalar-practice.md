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

# 加一个只在副本可见的标量函数

[函数声明与重载](functions.md) · [回到开发示例](README.md)

目标是在自己的检出中安装 `practice_length(varchar(x)) → bigint`。例如 `沪A` 有两个码点，UTF-8 占四字节。选择第一个结果。生产树已经有 [length](../../user-guide/functions/strings.md#length-文本)，练习只借它的文本行实现，不给项目增加另一种 SQL 方言。

## 从尚未安装的调用开始

按[在独立副本重放改动](README.md#在独立副本重放改动)建立环境。先启动未修改的服务。下列四句分别提交，预期错误后仍继续下一句。不要给当前连接创建同名函数。

```sql
SHOW FUNCTIONS LIKE 'practice_length';
SELECT practice_length('沪A');
SELECT practice_length(CAST(NULL AS VARCHAR)),practice_length('');
SELECT practice_length(42);
```

起点 `SHOW FUNCTIONS` 零行，调用得到 `FUNCTION_NOT_FOUND`，诊断 `sql.analyze.unknown_function`。记录请求 ID。沿[连接练习中的名称分析](../architecture/join.md)找 `analyze_expr`。这时还没选中行函数，断点放在 `CharacterLength::evaluate` 不会命中这次调用。

## 安装一条重载

停止旧进程。在 [string-functions/src/text.rs](../../../../../novarocks/scalar/string-functions/src/text.rs) 的 `register` 中找到 `let chr = Profile::new("chr")?;`，在这行之前、原 `length.install` 之后插入下段。沿用该函数现成的 `x = varchar("x")` 和导入项。

```rust
let practice = Profile::new("practice_length")?;
practice.install(
    builder,
    Public,
    vec![total(practice.row(
        vec![x.clone()],
        Int64,
        NoRowError,
        CharacterLength,
    ))],
)?;
```

按三个问题读这段代码。

1. **为什么一个名字就能让 FE 与 BE 看到？** [Profile](../../../../../novarocks/scalar/string-functions/src/lib.rs)按名字建立实现身份，`install` 交给当前包的 `register_partial_scalar`。`StringFunctions::contribute` 已调用 `text::register`，[内建组合](../../../../../novarocks/scalar/builtin-functions/src/lib.rs)已经安装这个包。`Public` 决定公开可见性。重建后要让所有角色使用同一套安装。
2. **实际选了哪个类型？** [重载选择](../../../../../novarocks/scalar/functions/src/overload_selection.rs)按声明处理实参。这里只登记一个带宽度变量的 VARCHAR 参数，结果 Int64 对应 SQL BIGINT。原 `length` 的 CHAR 和二进制签名没有一起复制。不能因为返回类型相同就把另一个名字的重载也列入参考。
3. **一行怎么算？** `Profile::row` 声明严格 NULL 语义、参数按序求值。`total` 表示有效的非空输入一定产生值。`NoRowError` 描述函数自身的行错能力，不能屏蔽取消或资源错误。查看同文件里的 `CharacterLength::evaluate`，空值分支返回 `RowResult::Null`，文本路径用 `value.chars()` 逐个取码点，初始计数为零。不要把字节长度、码点数与用户感知字符数混用。如果实现会抛数据错误，要按旁边的 `chr` 重新声明。需要短路、会话环境或批量操作时，先检查[函数作者接口](../../../../../novarocks/scalar/functions/src/authoring.rs)，重新选择求值方式。

## 在函数包内验证，再核对服务

在 [tests/it/text.rs](../../../../../novarocks/scalar/string-functions/tests/it/text.rs) 末尾加一个独立用例，复用该测试模块的 `check`、`text` 和 `big`。

```rust
#[test]
fn practice_length_counts_code_points() {
    check("practice_length", &[text("沪A")], big(2));
    check("practice_length", &[text("")], big(0));
}
```

```bash
cargo test --locked -p novarocks-string-functions --test it practice_length_counts_code_points
cargo build --locked -p novarocks-server --bin novarocks
```

先确认用例名和 `1 passed`，再让四个角色使用新构件。从头执行前面的四条 SQL。

| 观察 | 预期 |
| --- | --- |
| `SHOW FUNCTIONS` | 仅一行，依次可见 `practice_length`、`bigint`、`varchar(x)`、`scalar`、`true` 和空描述 |
| 两个码点 | 2 |
| 可空实参和空串 | 一行两列，分别为 NULL 和 0 |
| 整数 42 | `FUNCTION_NOT_FOUND`，消息为 `no matching declared overload`。这次名字已存在但签名不匹配 |

## 故意漏掉正文

先不改 Markdown，在副本根执行 `tools/ci/docs-reference.sh check`。本次在 `Missing sections` 下直接列出 `practice_length (varchar(x))`，指向待生成的 functions/index.md。若命令因编译或 Node 依赖失败，要先解决该错误，这不能证明参考检查生效。

在 [functions/strings.md](../../user-guide/functions/strings.md) 末尾另起一段，实际写入以下 Markdown，保留标题、空行和注释。注释中的参数必须匹配生成签名。

````markdown
### `practice_length`

<!-- doc:function (varchar(x)) -->

`practice_length(varchar(x)) → bigint`

返回文本的 Unicode 码点数。空串返回 0，NULL 输入返回 NULL。
`SELECT practice_length('沪A')` 得到 2。
````

```bash
tools/ci/docs-reference.sh write
tools/ci/docs-reference.sh check
npm --prefix tools/ci/docs-links run check
git diff -- docs/guides/zh/user-guide/functions
```

核对 [index.md](../../user-guide/functions/index.md) 新行能跳到刚写的标题。本次练习的覆盖数从 526/526 变为 527/527，函数索引只新增一行。具体总数随版本变化。生成命令只负责索引，正文要写明单位、NULL、空值和实际例子。

## 撤销

停止副本的进程，确认下列文件只有本练习的改动。若混入自己的工作，逐块保留，不要整文件恢复。

```bash
git diff --stat
git restore -- novarocks/scalar/string-functions/src/text.rs \
  novarocks/scalar/string-functions/tests/it/text.rs \
  docs/guides/zh/user-guide/functions/strings.md \
  docs/guides/zh/user-guide/functions/index.md
git status --short
tools/ci/docs-reference.sh check
```

重新启动还原后的构件，`SHOW FUNCTIONS LIKE 'practice_length'` 应恢复零行。回到[副本清理](README.md#在独立副本重放改动)。
