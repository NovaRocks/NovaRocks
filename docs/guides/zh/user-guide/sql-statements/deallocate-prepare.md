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

# DEALLOCATE PREPARE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

从连接中移除名字。

## 语法

```text
DEALLOCATE PREPARE name
```

客户端需处理清除预编译语句的响应头。释放不会撤销先前语句的写入，也不能用来中止已运行的查询。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
PREPARE inc FROM SELECT CAST(? AS INTEGER) + 1;
EXECUTE inc USING 41;
DEALLOCATE PREPARE inc;
EXECUTE inc USING 41;
```

第一次返回 42。最后一条故意重用已释放的 inc，应报 `Prepared statement not found`。

## 相关操作

[PREPARE](prepare.md) · [停止运行中的查询](call.md)
