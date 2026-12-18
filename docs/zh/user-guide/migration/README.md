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

# 从 Trino 迁移查询

[语句索引](../sql-statements/README.md) · [客户端](../clients/README.md)

本文以 Trino 484 方言为参照，核对 NovaRocks 源码版本 `72161071fd`。先用 `novarocks --build-info` 记录自己的版本。能连接客户端、能解析 SQL、能在某个 Catalog 上执行，分别需要验证。

| 原操作或预期 | NovaRocks 的限制 | 可采用的做法 |
|---|---|---|
| 用 CREATE OR REPLACE TABLE 替换表 | 返回 NOT_SUPPORTED，CTAS 也一样 | 建新表，校验内容与依赖后再安排切换。分步操作不提供原子替换。 |
| 在 HMS 连接中写数据 | HMS 仅提供只读兼容访问 | 使用可写的 REST Catalog，按节点部署凭据。 |
| 在 V2 上 UPDATE、MERGE | 需要 V3 目标表 | 先评估表格式迁移，再验证行级变更。不能直接修改格式版本字段。 |
| UPDATE … FROM | 在 FROM 处报语法错误 | 使用已支持的 [MERGE 来源](../connectors/iceberg/dml.md#-merge-into)，保证同一目标行只有一个匹配。 |
| 在 Iceberg optimize 中指定 sorted_by | 返回 NOT_SUPPORTED | 无排序需求时使用[支持的压缩参数](../connectors/iceberg/README.md#用三行数据核对维护参数)。指定排序没有等价替换。 |
| SHOW BRANCHES | 返回 NOT_SUPPORTED | 在已有表查询 `"sales$refs"`，对照分支和标签。 |
| START TRANSACTION 后提交多条语句 | 不支持该事务流程，COMMIT、ROLLBACK 不能建立事务 | 逐条核对提交效果，避免把多条语句当作一次提交。 |
| 使用 GRANT、REVOKE、CREATE ROLE 等维护权限 | 语句准入不支持这组权限管理命令 | 核实部署的认证和访问控制边界，不假定默认身份具有特定 SQL 角色。 |

先用静态样本比较结果行、排序、NULL 和类型，再对同一快照比较执行计划。测试写入时使用独立命名空间，出现提交结果未知时先[核对外部状态](../connectors/iceberg/lake-publication.md)。
