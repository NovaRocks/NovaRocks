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

# 按改动选择接口、测试与用户说明

[开发入口](README.md) · [模块边界](../architecture/application-domains.md) · [检查示例](../testing/reference.md)

这里的 Rust 类型和注册点服务于同一版本工作区的编译与组合。对使用者可见的约定是安装后的 SQL、协议行为、配置和连接器能力。新增一个 Rust 实现后，还要验证实际服务选择了它。不要把内部类型当成独立的二进制插件接口。

## 值、表达式与调用

| 改动 | 从哪里进 | 哪些行为必须跨层保持 |
|---|---|---|
| 类型或转换 | [逻辑类型](../../../../../novarocks/scalar/types/src/)、[转换](../../../../../novarocks/scalar/types/src/coercion.rs)、[Arrow 表示](../../../../../novarocks/scalar/types/src/arrow_logical_type.rs) | 比较实参、选中签名、返回类型、传输和 Connector 映射。相同物理类型未必有相同精度、时区或比较规则。对照[类型边界](typed-execution-types.md) |
| 标量与参数化函数 | [行接口](../../../../../novarocks/scalar/functions/src/authoring/row.rs)、[批接口](../../../../../novarocks/scalar/functions/src/authoring/batch.rs)、[函数包组合](../../../../../novarocks/scalar/builtin-functions/src/lib.rs) | 用[三种 reverse](functions.md)检查返回类型、效果、空值和按名解析。依赖另一函数时使用当前安装目录中解析的绑定 |
| 聚合或窗口 | [聚合声明](../../../../../novarocks/scalar/aggregate-functions/src/registration.rs)、[窗口包](../../../../../novarocks/scalar/window-functions/src/) | 分开验证空输入、全 NULL、分组、局部结果合并或窗口边界。普通标量行函数无法证明跨批状态正确 |
| 表达式求值 | [BoundExprSet](../../../../../novarocks/scalar/expression-types/src/unit.rs)、[求值器](../../../../../novarocks/scalar/expression/src/evaluator.rs) | 保留类型、输入布局、按需求值和每行错误。测试未选中分支不会提前报错。环境从已绑定调用传入，不能在 BE 根据显示名重新选择函数 |

## 规则、计划与执行

1. 只改变等价表达式时看[逻辑重写](../../../../../novarocks/sql/planner/src/optimizer/rewrite/rules/)。若需要保留多个候选比较代价，查[优化器规则](../../../../../novarocks/sql/planner/src/optimizer/cascades_rules/)。先用重复键、空值、外连接保留行和空输入验证等价性，再核对是否选中。详见[计划改动](plans.md)。
2. 新的跨进程事实从[物理节点表达式入口](../../../../../novarocks/execution/physical-plan/src/node_roots.rs)追到[包编解码](../../../../../novarocks/execution/plan-codec/src/physical_package_v2/)和[本地编译](../../../../../novarocks/execution/local-compiler/src/)。读写两侧都要验证端口、类型和引用。保留协议中的预留编号，不能在缺失数据时猜默认类型。只有代价模型变化时通常无需改变协议。
3. 修改执行算法时先界定每批输入、缓冲、输出、结束信号、取消和错误的责任。对照 [compiled_join](../../../../../novarocks/execution/kernel/src/exec/pipeline/builder/compiled_join.rs) 观察编译决定怎样进入流水线。用空输入、末批、多任务和消费者提前停止检查退出与释放，按[连接跟踪](../architecture/join.md)逐层定位异常。

## Connector、配置和观测

| 从例子进入 | 实际接口 | 改动后怎样验证 |
|---|---|---|
| [Iceberg](iceberg.md) | 服务组合的 [ConnectorManifest](../../../../../novarocks-server/library/src/connector_manifest.rs) 区分 `build_iceberg_control_factory` 和 `build_iceberg_execution_factory`。分别跟到[目录管理](../../../../../novarocks/connector/iceberg/src/catalog_control.rs)、[读取工厂](../../../../../novarocks/connector/iceberg/src/page_source_provider_factory.rs)与[文件读取](../../../../../novarocks/connector/iceberg/src/file_reader.rs) | 核对角色本地定义、凭据、放置和文件读取。新增读取先测列投影、缺失列与裁剪，再读真实表。写入还要验证提交、冲突和未知结果。保留注册的 Paimon 仍暂停读取 |
| [部署与 Session](settings.md) | 部署声明、解析和默认来源归角色，Session 的选择进入语句，规则读取本次有效值 | 分开验证缺省、显式值、非法输入、角色放错和 RESET。修改名称后核对脚本、CI 输入与参考索引 |
| [查询观测](../../user-guide/administration/observations.md) | 从[历史读数](../../../../../novarocks/server/coordinator/src/metrics/query_history.rs)和[指标组合](../../../../../novarocks/server/coordinator/src/metrics/mod.rs)定位采样者。测试消费的日志标记在[标记定义](../../../../../novarocks/observation/markers/src/lib.rs)注册，生产与 Rust 消费共用 | 写清进程、单位、采样和缺省含义。核对活动、终态和采集不可用时的输出。高基数查询标识留在详情和日志，不用作每条查询的常驻指标标签 |

若结果契约变化，更新对应语句、函数或配置章节，并检查迁移限制和运维诊断。验证开始于能证明该变化的最小用例。涉及协议或部署时还需要[跨进程证据](../testing/README.md)。
