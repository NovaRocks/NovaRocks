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

# SHOW FUNCTIONS

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

核对同名函数的不同重载。

## 语法

```text
SHOW FUNCTIONS [ { FROM | IN } [catalog.]schema ] [ LIKE 'pattern' [ ESCAPE 'escape' ] ]
```

每个重载一行，按 `Function`、`Return Type`、`Argument Types`、`Function Type`、`Deterministic`、`Description` 读。LIKE 过滤名称，`%` 匹配任意长度，`_` 匹配单字符。要查字面的下划线，可用 `LIKE 'a!_b' ESCAPE '!'`。限定来源可能得到空行集，查内置函数时省略来源。

## 示例

直接在已连接的 FE 执行。

```sql
SHOW FUNCTIONS LIKE 'length';
```

可看到 char、varchar、varbinary 三种输入，返回 bigint。先核对参数，再区分字符数和字节数。

## 相关操作

[签名索引](../functions/index.md) · [字符串](../functions/strings.md)
