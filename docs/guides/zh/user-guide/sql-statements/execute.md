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

# EXECUTE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

给已保存的语句绑定值。

## 语法

```text
EXECUTE name [ USING expression [, ...] ]
```

按问号顺序提供相同数量的参数。执行的结果和副作用取决于原语句。这个名字由当前连接提供，与表维护过程无关。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
PREPARE inc FROM SELECT CAST(? AS INTEGER) + 1;
EXECUTE inc USING 41;
DEALLOCATE PREPARE inc;
```

结果为 integer 42。改用 `USING 1, 2` 会因数量不符而失败。

## 相关操作

[立即执行](execute-immediate.md) · [表过程](alter-table.md) · [输入参数](describe-input.md)
