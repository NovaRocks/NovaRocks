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

# PREPARE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

保存带位置参数的语句。

## 语法

```text
PREPARE name FROM statement
```

用 `?` 标记值的位置，不替换表名和关键字。准备成功后需要客户端保存名字和 SQL，执行时仍会检查实际参数和对象。不要把准备成功当成本次查询已执行。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
PREPARE inc FROM SELECT CAST(? AS INTEGER) + 1;
EXECUTE inc USING 41;
DEALLOCATE PREPARE inc;
```

只有 EXECUTE 返回数值 42。第二个连接不能直接沿用 inc。

## 相关操作

[输入参数](describe-input.md) · [输出字段](describe-output.md) · [一次性执行](execute-immediate.md)
