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

# CALL

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

可请求取消正在运行的查询，也可在 [REST](../connectors/iceberg/lifecycle.md#交接-rest-基表) 和原生 Glue 上[登记与注销已有 Iceberg 基表](../connectors/iceberg/procedures.md#登记与注销-iceberg-基表)。后者使用 `CALL catalog.system.register_table(...)` 或 `CALL catalog.system.unregister_table(...)`，先停写并暂停清理。Glue 的注意事项见[交接步骤](../connectors/iceberg/lifecycle.md#交接-glue-基表)。

可写的 Iceberg REST 目录还提供 `CALL lake.system.rollback_to_snapshot('sales', 'orders', 302)`。替换示例编号前先核对[当前定义、历史行和权限](../connectors/iceberg/procedures.md#rollback_to_snapshot)。

## 取消查询的语法

```text
CALL system.runtime.kill_query(query_id [, message])
```

query_id 和 message 为字符串，按位置传递或使用 `query_id => …`、`message => …`。目标必须存在、仍在运行且调用者获准取消。CALL 也可能排队。不向其他人的请求试发。开发构建的物化视图专用维护入口另有条件，不能在这里调用任意表过程。

## 示例

只在隔离练习环境中操作。在第一个窗口运行 `SELECT sleep(8) AS doc30_test`。第二个窗口使用同一身份，从 `system.runtime.queries` 核对自己的 SQL、用户和 RUNNING 状态，将下例占位符换成这次唯一的 query_id。

```sql
CALL system.runtime.kill_query('替换为刚才的查询ID', 'doc30');
```

本次 CALL 成功且没有数据行。第一个窗口收到 `ADMINISTRATIVELY_KILLED`。若已经结束，核对原查询状态后停止操作。取消写入时仍要查提交结果。

## 相关操作

[管理查询](../administration/queries.md) · [表过程](alter-table.md) · [物化视图运维](../administration/mv-management-continuation.md)
