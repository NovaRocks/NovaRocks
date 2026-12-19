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

# 沿 Iceberg 的读写路径修改 Connector

[开发入口](README.md) · [Connector 与编解码](spi-boundary.md) · [读写练习](../../user-guide/connectors/iceberg/changes.md)

选择一个新 Schema，按[分区变更](../../user-guide/connectors/iceberg/partitioning.md)保留两次写入的表。把筛选结果 `2, 3`、两个规格各自的记录数 `2, 1` 和当时的快照 ID 记下来。这个例子同时涉及旧文件、新文件和同一个逻辑过滤条件。

[表属性练习](iceberg-practice.md)从一次可撤销的改动追到实际生成的文件。

## 从声明到文件读取

| 症状 | 核对入口 | 先验证什么 |
|---|---|---|
| 角色启动拒绝，或目录有名字却不能执行 | [配置声明](../../../../../novarocks/connector/iceberg/src/catalog_config/declarations.rs)、[角色安装](../../../../../novarocks-server/library/src/deployment_config/)、[Catalog 服务](../../../../../novarocks/catalog/service/src/) | 公共文件、扩展文件、角色与取值限制。FE 与实际 BE 独立安装，不能把 FE 凭据放进 Task |
| 新增列后定义或类型错误 | [表定义](../../../../../novarocks/connector/iceberg/src/table_definition.rs)、[源类型](../../../../../novarocks/connector/iceberg/src/source_type.rs)、[字段映射](../../../../../novarocks/connector/iceberg/src/schema_mapping/) | 表身份、字段 ID、逻辑类型、空值要求和实际文件类型。核查嵌套字段和旧文件缺列时的初始默认值 |
| 历史版本多行、漏行 | [读取快照](../../../../../novarocks/connector/iceberg/src/read_snapshot.rs)、[分片枚举](../../../../../novarocks/connector/iceberg/src/typed_read/split_enumerator.rs) | 使用同一个快照，先比 manifest 与文件集合，再比历史分区规则和应用的删除文件 |
| 分片正确但值错误 | [读取绑定](../../../../../novarocks/connector/iceberg/src/typed_read/schema_binding.rs)、[页面来源](../../../../../novarocks/connector/iceberg/src/typed_read/page_source.rs)、[文件读取](../../../../../novarocks/connector/iceberg/src/file_reader.rs) | 投影、文件内位置、删除过滤、残余谓词和输出列顺序 |
| 结果正确但估算有误 | [统计加载](../../../../../novarocks/connector/iceberg/src/stats_loader.rs)、[统计来源](../../../../../novarocks/connector/iceberg/src/statistics_ancestry.rs) | 统计对应的快照和字段、适用的估算范围。文件记录数与删除后的可见行数可能不同 |

改变裁剪时至少比较三组输入。第一组能证明整个文件不匹配，第二组上下界恰好命中端点，第三组缺统计或包含 NULL。对照相同快照的结果行、文件数和行组数，避免靠减少扫描量掩盖遗漏。

## 从一条 DELETE 看职责分工

在[用户写入练习](../../user-guide/connectors/iceberg/changes.md)中，`DELETE ... WHERE id = 3` 只应移除订单 3。调试前另存一份原表，先用普通 `EXPLAIN DELETE` 检查计划，再决定是否对独占表实际执行。

1. [删除路径选择](../../../../../novarocks/server/coordinator/src/query_execution/dml/delete/absorption.rs)依据读取事实和 Connector 能证明的过滤范围，区分空结果、直接元数据提交和行级执行。只在一组输入满足条件时才能安全移除整个文件。
2. [元数据提交](../../../../../novarocks/server/coordinator/src/query/delete_action/metadata_commit.rs)要核实实际发布结果和计数。行级路径需要处理物理行位置、已有的删除和表格式版本，详见[删除向量](../../user-guide/connectors/iceberg/deletion-vectors.md)。
3. [根写入结果](../../../../../novarocks/server/coordinator/src/query_execution/write_result.rs)、[写入会话](../../../../../novarocks/server/coordinator/src/query_execution/write_session/)和[Connector 提交](../../../../../novarocks/connector/iceberg/src/commit/)分别负责输入记录、计算结束与外部发布。收到某个 BE 的写入记录时，其他参与方和提交仍可能失败。

同一语句进入不同路径时，分别核对 SQL 更新计数、前后快照、仍可见的行和外部对象。出现请求超时或提交状态未知时，保留原查询和操作身份，查看[冲突处理和清理](../../user-guide/connectors/iceberg/lake-publication.md)。不要自动重投写入或删除归属不清的文件。

## 对应的回归输入

- [元数据删除退回行级执行](../../../../../tests/sql/correctness/iceberg-dml/sql/rwm18_metadata_delete_row_level_fallback.sql)同时观察 EXPLAIN、更新计数、快照清单和最终查询。修改路径选择后检查这些证据能否解释同一个操作。
- [精确数值写入](../../../../../tests/sql/correctness/iceberg-dml/sql/insert_exact_numeric_input.sql)可以定位列类型和赋值变化。只测读取表达式不足以证明写出后仍能按原精度读回。
- 涉及外部引擎生成的文件，检查[互操作用例](../../../../../tests/sql/correctness/iceberg-compatibility/sql/)。涉及重启后恢复、凭据和真实网络行为，再选择[系统场景](../../../../../tests/system-test-runner/src/scenarios/)。
