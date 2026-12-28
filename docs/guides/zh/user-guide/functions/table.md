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

# 在 FROM 中生成行、展开数组和裁剪列

[函数入口](README.md) · [SELECT](../sql-statements/select.md) · [Trino 484 表函数](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/table.md)

同样写 `sequence(1,3)`，放在 SELECT 列表里得到一个数组，放在 `FROM TABLE(...)` 中得到三行。下面的内置函数示例只需要能执行查询的服务。访问 Catalog 表函数还要核对该 Catalog 的部署和权限。

| 需求 | 写法 | 结果 |
|---|---|---|
| 为一行生成值列表 | `SELECT sequence(1,3)` | 一个 ARRAY(BIGINT)，内容为 [1,2,3]。另有[日期和时间戳形式](collections.md#sequence) |
| 直接生成一组整数行 | `SELECT * FROM TABLE(sequence(1,3))` | 一列 BIGINT，共三行 |
| 将已有数组变成行 | `CROSS JOIN UNNEST(items) AS u(item)` | 每个数组元素产生一行，保留对应的左侧信息 |
| 只去掉几列 | `TABLE(exclude_columns(TABLE(sales), DESCRIPTOR(note)))` | 保留其余列和所有输入行，包括重复行 |
| 读取两个快照之间的事件 | `TABLE(lake.system.table_changes(...))` | [Iceberg 变更事件](../connectors/iceberg/table-changes.md)。先确认读取原始数据的授权，再指定快照区间 |

## sequence 表函数

`start`、`stop`、`step` 三个参数按 BIGINT 处理。`stop` 必填，起点默认 0，步长默认 1。按位置给参时先给起点再给终点，想只给终点就用 `stop =>`。按名称给参可以调换顺序，同一次调用不要混用两种方式。

```sql
SELECT count(*) AS row_count, min(sequential_number) AS lower_bound,
       max(sequential_number) AS upper_bound
FROM TABLE(sequence(stop => 10000));
```

得到三个 BIGINT，依次为 10001、0、10000。数组形式最多 10000 项，这里直接生成行。范围包含能按步长走到的终点，**行的返回顺序没有保证**。

```sql
SELECT x
FROM TABLE(system.builtin.sequence(step => -2, stop => 1, start => 6)) AS s(x)
ORDER BY x;
```

从 6 出发，每次减 2，到 2 后下一步就越过终点 1。按 x 升序展示为 2、4、6。省略别名时列名为 `sequential_number`，要带限定名时用关系别名 `s.x`。

| 单独试替换 `FROM TABLE(...)` 里的调用 | 预期 |
|---|---|
| `sequence(stop => 3)` | 0 至 3，共四行 |
| `sequence(3)` | `MISSING_ARGUMENT`，唯一的位置参数绑定到起点 |
| `sequence(5,5,0)` | 起点等于终点，只有一个 5 |
| `sequence(1,2,0)`、`sequence(4,1,1)` | `INVALID_FUNCTION_ARGUMENT`，步长无法向不同的终点推进 |
| `sequence(stop => '3')` | `TYPE_MISMATCH`，不能直接用文本替代整数 |
| `sequence(stop => (SELECT 3))` | `EXPRESSION_NOT_CONSTANT`，这里不接受子查询 |

## 用哪种方式改变行数

展开订单商品时，一张订单对应多少行取决于数组内容。订单字段由 JOIN 左侧提供，固定数组可直接写 `FROM UNNEST(ARRAY[1,2]) AS u(item)`。一个调用可按位置对齐多个数组，短数组补 NULL。两次独立的交叉展开会形成组合。空数组需要保留订单时，使用 `LEFT JOIN UNNEST(items) AS u(item) ON TRUE`。见[展开对照](collections.md#unnest)。

按名字去掉输入列时，调用 [exclude_columns](../sql-statements/select.md#按名称排除输入列)。把 `(1,'first',100)` 和 `(1,'second',100)` 的中间列去掉后，应得到两条 `(1,100)`。可用下面的计数检查是否误用了 DISTINCT。

```sql
WITH sales(id, note, amount) AS (VALUES (1,'first',100), (1,'second',100))
SELECT id, amount, count(*) AS copies
FROM TABLE(exclude_columns(input => TABLE(sales), columns => DESCRIPTOR(note)))
GROUP BY id, amount;
```

输出一行 `(1,100,2)`。剩余列按原始输入的先后排列。排除列不替代访问控制，需要隐藏敏感信息时由管理员设置[权限和掩码](../security/access.md)。

## 如何查找表函数

[公开签名索引](index.md)只收录该版函数注册资料给出的重载。例如其中的 `sequence` 返回数组，`table` 分类列有 `unnest`。返回关系的入口还要查看 FROM 语法与相应的 Catalog。用 `SHOW FUNCTIONS FROM system.builtin LIKE 'exclude_columns'` 可以找到类别为 table 的条目。即使类型栏显示 unknown，仍要按上面的 TABLE 和 DESCRIPTOR 传参。核对服务时用最小调用检查实际列名、类型、行数与权限。
