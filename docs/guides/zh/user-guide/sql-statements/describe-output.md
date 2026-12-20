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

# DESCRIBE OUTPUT

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

检查预期返回列。

## 语法

```text
DESCRIBE OUTPUT { name | ( query ) }
```

输出 `Column Name`、`Catalog`、`Schema`、`Table`、`Type`、`Type Size`、`Aliased`。计算列的来源可以为空，大小也不能当作编码后的实际载荷。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
PREPARE inc FROM SELECT CAST(? AS INTEGER) + 1;
DESCRIBE OUTPUT inc;
DESCRIBE OUTPUT (SELECT 42 AS n);
DEALLOCATE PREPARE inc;
```

两次的类型都是 integer，大小 4。前者为 `_col0`，后者为 `n` 且 Aliased 为 true。

## 相关操作

[预编译](prepare.md) · [执行](execute.md) · [释放](deallocate-prepare.md)
