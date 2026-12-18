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

# NovaRocks 开发者手册

[文档首页](../../README.md) · [用户手册](../user-guide/README.md) · [架构决策](../../adr/README.md#领域索引)

如果目标是启动服务或连接数据湖，请从[用户手册](../user-guide/README.md)开始。这里介绍怎样定位实现、选择测试并提交改动。

## 第一次构建

使用仓库[指定的 Rust 工具链](../../../rust-toolchain.toml)，按[构建说明](../../../README.md#build)在仓库根目录编译。默认开发构建的程序位于 `target/debug/novarocks`。要了解程序怎样选择角色，先看 [CLI 入口](../../../novarocks-server/src/main.rs)，再看[服务组装与启动](../../../novarocks-server/library/src/)。

## 沿一次读表查询找源码

以[按地区汇总销售额](../user-guide/overview/README.md#一条查询如何读取数据)为例。先判断观察到的问题发生在哪一步，再选择对应的模块。

| 问题 | 先看哪里 | 要确认什么 |
|---|---|---|
| 客户端收到错误或结果页不完整 | [Trino HTTP](../../../novarocks/query/trino-http/src/) | 请求入口、分页、终态和错误映射 |
| SQL 可以解析，却被拒绝执行 | [Parser](../../../novarocks/sql/parser/src/) 和 [语句准入](../../../novarocks/query/statements/src/sql/trino_admission.rs) | 语法树能表达哪些形式，哪些进入实际执行 |
| 聚合、排序或数据交换位置不符合预期 | [优化器](../../../novarocks/sql/planner/src/optimizer/) 和 [分布式规划](../../../novarocks/sql/planner/src/planner/distributed/) | 计划如何变换和拆成可分发的片段 |
| 任务没有到达预期节点 | [协调节点](../../../novarocks/server/coordinator/src/) 和 [Worker](../../../novarocks/worker/src/) | 放置条件、任务接收和生命周期 |
| 表能解析，读取或计算结果异常 | [Iceberg](../../../novarocks/connector/iceberg/src/) 和 [执行流水线](../../../novarocks/execution/kernel/src/exec/pipeline/) | 数据源如何解释外部数据，算子如何处理列式批次 |

跨模块修改前，先阅读[应用领域与执行所有权](../../guides/architecture/application-domains.md)。涉及计划包、Connector 或内存时，分别核对[计划包准入](../../guides/development/compiled-package-admission.md)、[Connector 与公共编解码](../../guides/development/spi-boundary.md)和[内存边界](../../guides/development/memory-boundary.md)。

## 选择验证方式

| 改动 | 从这里选择测试 |
|---|---|
| 单个 Rust 组件 | [测试组织速查](../../guides/development/rust-test-organization.md#速查)与[开发验证入口](../../guides/development/test-governance.md#功能声明发现与开发入口) |
| SQL 结果、类型或报错 | [SQL 用例与预期](../../../tests/sql/README.md#sql-方言与用例作者) |
| 跨进程发现、故障、重启或资源清理 | [System 测试](../../../tests/system-test-runner/README.md)与[原生集群验证](../../guides/development/test-governance.md#原生集群验证) |
| 文档、链接或代码示例 | [文档维护与检查](../../AGENTS.md#提交前检查) |

例如，改动语句拒绝条件时，先在语句准入模块核对可接受和应拒绝的输入。若用户看到的错误也会变化，补上 SQL 层的[错误断言](../../../tests/sql/README.md#trino-错误断言)。涉及分布式行为时，按对应场景验证独立 FE 和 BE。

## 准备贡献

1. 按[架构决策领域索引](../../adr/README.md#领域索引)确认约束。涉及接口或职责变化时，说明受影响的调用方。
2. 将实现、测试和受影响的用户说明一起更新。页面移动时，同步检查旧链接和代码引用。
3. 按 [PR 模板](../../../.github/PULL_REQUEST_TEMPLATE.md)说明行为变化、验证结果和 ADR 影响。区分本地执行结果与 [CI 准入结果](../../guides/development/test-governance.md#pr-准入链路)。
