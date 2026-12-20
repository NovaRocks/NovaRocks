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

# 从部署默认值追到动态过滤的实际生效点

[开发入口](README.md) · [跟踪连接](../architecture/join.md) · [用户对照](../../user-guide/performance/comparisons.md)

用户在 `SHOW SESSION` 里看到 true，但没在执行计划中找到过滤器。按下面的顺序定位，先确认目标连接继承了什么，再看当前查询是否具备使用条件。

## 从声明到执行

| 位置 | 查找名称 | 输入和输出 |
|---|---|---|
| [部署声明](../../../../../novarocks-server/library/src/deployment_config/declarations.rs) | `enable-dynamic-filtering` | FE 的 `config.properties`，布尔值，默认 true。检查文件、角色和支持状态 |
| [角色预检](../../../../../novarocks-server/library/src/app_config/role_settings.rs) | `filter_key`、`parse_boolean` | 解析部署输入并构造 `SessionPropertyBaseline`。保留默认值的公开范围，非法输入在启动前报错 |
| [会话基准](../../../../../novarocks/query/statements/src/sql/session/registry/baseline.rs) 和 [声明](../../../../../novarocks/query/statements/src/sql/session/registry/declarations.rs) | `enable_dynamic_filtering` | 以基准作为会话缺省，类型为 Boolean。选定的值写入 `state.optimizer_settings.enable_global_runtime_filter` |
| [优化器选项](../../../../../novarocks/sql/planner/src/optimizer/options.rs) | `SessionOptimizerSettings::global_runtime_filter_enabled` | 从语句自己的设置读取开关。不要在规则里重读配置文件或外部环境 |
| [物理放置](../../../../../novarocks/sql/planner/src/planner/physical/runtime_filter_placement.rs) | `RuntimeFilterPlacementConfig::from_session` | 同时检查开关和禁用规则，再结合候选条件和代价决定放置。保留原 Join 的语义和输入 |
| [过滤契约](../../../../../novarocks/sql/planner/src/planner/runtime_filter/contract.rs) 和 [BE 绑定](../../../../../novarocks/execution/worker/src/compiled_runtime_filter.rs) | 生产、消费、片段和目标列 | 先确定计划中的边，再确认实际绑定和运行时统计。旧计划、其他连接或另一 ID 的结果不能佐证这个请求 |

## 三个可分别失败的检查

1. 在[四进程示例](../../user-guide/deployment/README.md#扩至三个-be)为 FE 安装默认值 false，按[角色检查](../../user-guide/configuration/roles.md#验证角色配置)预检并重启。新连接查看 `SHOW SESSION LIKE 'enable_dynamic_filtering'`，当前值与默认值都应为 false。对同一目录的副本试非法值，核对文件和行号。不要将 FE 键部署到 BE。
2. 在同一个 CLI 里设置为 true 并复查，默认值仍为 false。随后 RESET 并复查。用另一连接确认没有泄漏。`SET SESSION enable_dynamic_filtering = 1` 预期 `INVALID_SESSION_PROPERTY`。对照[会话声明用例](../../../../../tests/sql/correctness/session/sql/session_property_registry.sql)检查常量求值和类型错误。
3. 按[同一投影的开关实验](../../user-guide/performance/comparisons.md#只改变运行时过滤)固定表、快照和输出列。逐项比对过滤图、实际过滤行数、扫描分片以及两个有序结果。最后恢复部署设置，重启并用新连接检查。涉及跨节点传播时，至少在 1 FE + 3 BE 上核对实际参与。

变更键名、默认值、支持状态或作用域时，更新[配置解释](../../user-guide/configuration/lookup.md)、[会话属性](../../user-guide/configuration/session.md)及对应实验，按[参考维护方法](../contributing/references.md)重建。如果只修改计划展示，先定位输出的生产位置，不要顺带修改会话默认值。
