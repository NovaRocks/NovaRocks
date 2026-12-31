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

# EXPLAIN

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

查看计划并保留原数据。

## 语法

```text
EXPLAIN [ ( TYPE { LOGICAL | DISTRIBUTED } [, FORMAT TEXT ] ) ] query
EXPLAIN ( [ TYPE { LOGICAL | DISTRIBUTED }, ] FORMAT JSON ) query
EXPLAIN (TYPE VALIDATE) statement
EXPLAIN (TYPE IO [, FORMAT { TEXT | JSON } ]) statement
```

单列 `Explain String` 逐行返回计划。可单独写 FORMAT TEXT。规划可以访问元数据，普通查询不执行数据扫描。当前不支持 GRAPHVIZ。

## 读取分布式 JSON 计划

`EXPLAIN (FORMAT JSON)` 和 `EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON)` 都返回一行一列 `Query Plan varchar(n)`。长度按 JSON 正文的 Unicode 码点数计算。支持查询、已准备的查询和 EXECUTE IMMEDIATE。指定 `TYPE LOGICAL` 也会返回分布式 JSON，成功时附带 `DEPRECATED_SYNTAX` 警告。申请 JSON 格式的 INSERT 输入与目标时请用 `TYPE IO`。

- 顶层对象以片段号为键。根片段是 `"0"`，其中有 `Output`。从它开始，按 `children` 阅读本片段的输入。片段号与执行同一计划时[网页显示的阶段号](../administration/web-ui.md#编号)相同，文本计划也用这个号。遇到 `RemoteSource` 时，用 `descriptor.sourceFragmentIds` 指定的编号查找来源片段。
- `id` 只在这份计划内标识节点。`outputs` 按顺序给出符号与 SQL 类型。`details` 说明赋值和过滤等计算。
- `estimates` 记录当前计算的行数、字节数和局部成本。没有依据时返回空数组，部分未知的维度写作字符串 `"NaN"`。若展示需要受限的表、列或策略表达式，解释可能因权限不足而失败。

## 校验语句

`TYPE VALIDATE` 支持查询和 Iceberg INSERT，也可以在它后面使用 `EXECUTE` 或 `EXECUTE IMMEDIATE`。校验检查名称、类型、权限和写入目标，成功返回一列 `Valid`，只有一行布尔值 `true`。失败时客户端收到错误。重复指定选项时分别取第一个 TYPE 和第一个 FORMAT。校验忽略 FORMAT。

校验会读取必要的目录信息，执行 LIMIT 等位置所需的参数计算。它不扫描数据，不写入表，也无法预判执行阶段的数据错误或提交冲突。INSERT 使用当前会话解析未限定的源表，目标分支必须可写。

## 查看输入和目标

`TYPE IO` 支持查询和 Iceberg INSERT，包括通过 EXECUTE 或 EXECUTE IMMEDIATE 提交的语句。省略 FORMAT、指定 TEXT 或 JSON 都返回一行一列 `Query Plan varchar(n)`。长度按 JSON 正文的 Unicode 码点数计算。规划会读取必要的元数据，止于分片前，不执行读写。

- `inputTableColumnInfos` 列出优化后保留的输入。每项含表、静态列域与扫描估算。同一表的不同约束或估算会分别保留。常量查询可以没有输入。
- `outputTable` 只出现在 INSERT 中。策略子查询也可能成为输入。若必须展示的表、列或条件受限，解释会失败。
- `estimate` 给出整句的估算。未知项用字符串 `"NaN"`，已知的零用数字 0。INSERT 的源估算仅用于输入，写入根五项均未知。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
EXPLAIN (TYPE VALIDATE) INSERT INTO sales VALUES (2, 12.5);
EXPLAIN (TYPE VALIDATE) EXECUTE IMMEDIATE 'SELECT id FROM sales LIMIT ?' USING 1 + 1;
EXPLAIN (TYPE IO) INSERT INTO sales SELECT id, total FROM sales WHERE id >= 2;
EXPLAIN (FORMAT JSON) SELECT sum(id) FROM lake.demo_shop.sales;
```

前两条各返回一个真值。第三条的输入和目标都是 `sales`，不会新增数据。最后一条返回分布式 JSON 计划。不要把行号当作时间或把扫描节点当成真实读取量。

## 估算行

文本物理计划在每个节点下面用一行 `Estimates` 给出优化器的估算。逻辑文本计划还没有选出物理计划，没有这一行。下面的数字用来说明格式。

```text
GATHER
    Estimates: {rows: 1000 (9.77kB), cpu: 16M, memory: 500B, network: 9.77kB}
```

| 字段 | 含义 |
|---|---|
| `rows` | 估算的输出行数，括号里是输出字节数 |
| `cpu` | 这个节点自己要处理的工作量。按 1024 进位，不带单位 `B`，不是时间 |
| `memory`、`network` | 这个节点自己占用的内存和传输的字节数 |

四项都不包含下面的节点。连接很便宜而扫描很贵时，成本写在扫描那一行。

`?` 表示这一项没有统计依据，每一项分别判断。例如对一张没有行数的表做 `count(*)`，聚合总是输出一行，输出行数已知，要处理多少输入却不知道：

```text
Estimates: {rows: 1 (9B), cpu: ?, memory: 9B, network: 0B}
```

看到扫描的 `rows` 是 `?`，先用 [SHOW STATS](show-stats.md) 核对行数。有行数但缺某一列的不同值数时，仍会显示估算的行数。

格式与 Trino 相同，成本的算法不同。同一条查询在两个系统上的 `cpu`、`memory`、`network` 不能直接比较，只适合比较 NovaRocks 自己的不同计划。

## 看哪条规则耗时

规划慢时，查[查询详情](../administration/observations.md#规划时间花在哪里)里的 `optimizerRulesSummaries`。跨查询的累计用 [system.runtime.optimizer_rule_stats](system-tables.md#systemruntimeoptimizer_rule_stats)。

## 相关操作

[执行并测量](explain-analyze.md)
