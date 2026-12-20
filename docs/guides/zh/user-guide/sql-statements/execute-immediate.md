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

# EXECUTE IMMEDIATE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

一次传入 SQL 文本和值。

## 语法

```text
EXECUTE IMMEDIATE 'statement' [ USING expression [, ...] ]
```

文本内的单引号要写两次。位置参数仍是值表达式，不能用参数变换表名。目标语句的权限和写入影响与直接执行相同，不留下供下次执行的名字。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
EXECUTE IMMEDIATE 'SELECT CAST(? AS INTEGER) + 1' USING 41;
```

返回 42，无需 DEALLOCATE。

## 相关操作

[预编译](prepare.md) · [执行](execute.md) · [释放](deallocate-prepare.md)
