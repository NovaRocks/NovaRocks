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

# DESCRIBE INPUT

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

按序号检查预编译参数。

## 语法

```text
DESCRIBE INPUT name
```

先在同一连接准备语句。`Position` 从零开始，每个问号一行，`Type` 是当前可知的输入类型。不会代入参数或执行查询。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
PREPARE inc FROM SELECT CAST(? AS INTEGER) + 1;
DESCRIBE INPUT inc;
DEALLOCATE PREPARE inc;
```

返回 `0, unknown`。表达式把参数转成 INTEGER，不等于这里已经推断出参数本身的类型。

## 相关操作

[预编译](prepare.md) · [执行](execute.md) · [释放](deallocate-prepare.md)
