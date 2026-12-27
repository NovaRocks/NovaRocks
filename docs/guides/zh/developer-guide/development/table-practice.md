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

# 从 TABLE 的语法树补回输出列

[开发示例](README.md) · [TABLE 用法](../../user-guide/sql-statements/table.md)

`TABLE sales ORDER BY id` 返回哪些列？语法分析知道表名，只有补全表定义并完成名称分析后才知道结果列。这个练习保留现有 Trino 文法，在[独立副本](README.md#在独立副本重放改动)中只移除再补回一次通配符展开。缺失分支只在 Rust 测试中运行。

## 让打印通过，列测试失败

在[查询打印用例](../../../../../novarocks/sql/parser/tests/it/printer_first_slice.rs)的 `trino_printer_query_wrappers_counts_and_ordering_survive_public_roundtrip` 输入列表中，紧挨 `"TABLE t UNION ALL VALUES ROW(1)",` 加一行 `"TABLE sales ORDER BY id",`。该测试先解析再打印，最后重解析并比较 `syntax_eq`，允许排版改变，但不能丢掉排序和查询体。

在[分析器](../../../../../novarocks/sql/planner/src/analyzer/mod.rs)的 `analyze_set_expr` 里找到 `ast::SetExpr::Table(table)`。仅删掉下面差异中的减号行，保留建空向量和返回结果的代码。

```diff
ast::SetExpr::Table(table) => {
     let (from, scope) = self.analyze_table_query(table)?;
     let mut projection = Vec::new();
     let mut columns = Vec::new();
-    self.append_wildcard_projection(&scope, &mut projection, &mut columns)?;
     Ok((
```

逐条运行。第二条使用 Cargo 临时配置，降低本包测试的编译优化级别，两次都用同一设置，不改仓库配置。

```bash
cargo test --locked -p novarocks-sql-parser --test it trino_printer_query_wrappers_counts_and_ordering_survive_public_roundtrip
cargo --config 'profile.dev.package.novarocks-sql.opt-level=0' test --locked -p novarocks-sql --lib table_query_body_reuses_original_scan_fields_full_types_and_column_ids
```

第一条的打印往返仍通过。第二条应在比较 `output_columns.len()` 时失败。本次左侧为 0，右侧为 3。这里有三个字段的是 Rust 用例的 t1，下面真正建的 sales 只有两列。不要为消除失败去改预期。

## 补回一行后看每层的职责

把被删的调用放回 `let mut columns = Vec::new();` 和 `Ok((` 之间。保留末尾的 `?`，让列分析失败沿原路径返回。

```rust
self.append_wildcard_projection(&scope, &mut projection, &mut columns)?;
```

| 入口 | 本例中要追到的事实 |
| --- | --- |
| [文法](../../../../../novarocks/sql/parser/src/parser/query.rs)的 `parse_query_primary` | TABLE 后取得限定名并保留位置，生成 `SetExpr::Table`。排序由外层查询持有 |
| [打印](../../../../../novarocks/sql/parser/src/printer/query.rs)的 `SetExpr::Table` 分支 | 仍输出 TABLE 和表名，打印阶段不请求 Catalog，也不用改写成 SELECT |
| [语句准入](../../../../../novarocks/query/statements/src/sql/trino_admission.rs)的 `Statement::Query` | 普通查询成为 `TrinoQueryAction::Read`。DDL 里嵌套的查询由 DDL 消费者继续验证 |
| [名称补全](../../../../../novarocks/sql/planner/src/compiler/completion_catalog.rs)和[关系分析](../../../../../novarocks/sql/planner/src/analyzer/resolve_from.rs) | `collect_table_node` 找依赖。`analyze_table_query` 解析关系，返回输入和可见作用域 |
| `analyze_set_expr` | `append_wildcard_projection` 按作用域生成投影和输出列。普通扫描列保留来源列身份、完整类型和名字。构造 `ResolvedSelect` 时没有额外过滤和去重 |
| [从 FE 到 BE](../architecture/join.md) | 复用普通读取、分布式计划和结果页。这里无需为 TABLE 新增 BE 算子 |

再运行上面的分析器测试。拿原版 `SELECT * FROM t1` 作对照，该用例从同一张表的 AST 构造 TABLE 查询，逐列核对名字、列 ID、类型和投影。它不经过文本解析，这正是还需要打印用例和真实 SQL 的原因。

## 带上列名、重复行和 NULL 验收

核对 `git diff -- novarocks/sql/planner/src/analyzer/mod.rs` 为空，重新使用还原版服务。进入已启用[物化视图](../../user-guide/connectors/iceberg/materialized-views.md)的专用 REST Schema。这里以 `lake.demo_shop` 为例，两个对象名都应空闲。逐条提交，保留两个失败请求。

```sql
CREATE TABLE sales (id INTEGER, amount INTEGER) WITH (format_version=3);
INSERT INTO sales VALUES (2,200),(1,100),(2,200),(3,NULL);
TABLE sales ORDER BY id;
SELECT * FROM sales ORDER BY id;
TABLE sales WHERE id=1;
CREATE MATERIALIZED VIEW lake.demo_shop.mv_sales AS TABLE lake.demo_shop.sales;
SHOW TABLES LIKE 'mv_sales';
TABLE sales ORDER BY id;
```

- 前两条读取和最后一次复查都得到 `id integer`、`amount integer`。顺序为 `(1,100)`、`(2,200)`、`(2,200)`、`(3,NULL)`。一旦少了一笔重复值或丢失列名，不能用行数接近作为通过依据。
- `TABLE sales WHERE id=1` 返回 `SYNTAX_ERROR`，位置为第一行第 13 列的 WHERE。改写条件可用 `SELECT * FROM sales WHERE id=1`。
- 创建物化视图返回 `GENERIC_INTERNAL_ERROR`，消息含 `TABLE query bodies`。这里文法已接受输入，[物化视图的检查](../../../../../novarocks/server/coordinator/src/mv/domain/analysis/mod.rs)在 `validate_mv_select_raw_clauses_in_set_expr` 拒绝查询体。`SHOW TABLES` 查不到新对象。若服务曾成功创建，先检查本次对象及版本差异，不能照抄本次的失败清理。

## 如何同步用法并撤销

普通 TABLE 的入口已经列在[语句索引](../../user-guide/sql-statements/README.md)。本次恢复现有行为，保留[整表查询](../../user-guide/sql-statements/table.md)的支持范围。将来若增加一个合法上下文，在该页的对应场景补输入、输出列与限制，更新索引中的用途说明，并用打印往返、分析器和真实查询各保护一个可见结果。声明某个上下文支持前还要核实实际消费方。

清理练习中新建的表，确认没有残留的练习视图。

```sql
DROP TABLE sales;
```

检查只剩打印测试的一行改动，再恢复它，按[副本说明](README.md#在独立副本重放改动)停机。

```bash
git diff --stat
git restore -- novarocks/sql/parser/tests/it/printer_first_slice.rs
git status --short
```
