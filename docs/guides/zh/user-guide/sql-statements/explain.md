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
```

单列 `Explain String` 逐行返回计划。可单独写 FORMAT TEXT。支持范围取决于目标语句，TYPE IO、VALIDATE 和 FORMAT JSON、GRAPHVIZ 不可用。规划可访问元数据，普通查询不执行数据扫描。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
EXPLAIN (TYPE LOGICAL, FORMAT TEXT) SELECT sum(id) FROM lake.demo_shop.sales;
```

寻找 SCAN、聚合和数据汇合。不要把行号当作时间或把扫描节点当成真实读取量。

## 估算行

物理计划在每个节点下面用一行 `Estimates` 给出优化器的估算。`TYPE LOGICAL` 还没有选出物理计划，没有这一行。下面的数字用来说明格式。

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
