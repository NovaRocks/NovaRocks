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

# DESCRIBE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

核对字段次序与 SQL 类型。

## 语法

```text
{ DESCRIBE | DESC } relation
```

用完整表名可避免默认目录歧义。按字段列出 `Column`、`Type`、`Extra` 和 `Comment`。不读取业务数据，不显示完整表属性。

## 示例

直接在已连接的 FE 执行。

```sql
DESCRIBE system.runtime.nodes;
```

共五个字段，`coordinator` 是 boolean，其余四个是 varchar。`DESCRIBE INPUT` 与 `DESCRIBE OUTPUT` 面向预编译语句。

## 相关操作

[查看字段](show-columns.md) · [参数](describe-input.md) · [结果](describe-output.md)
