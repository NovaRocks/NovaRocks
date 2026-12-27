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

[手册首页](../../README.md) · [用户手册](../user-guide/README.md) · [架构决策](../../../adr/README.md#领域索引)

如果目标是启动服务或连接数据湖，请从[用户手册](../user-guide/README.md)开始。这里介绍怎样定位实现、选择测试并提交改动。

| 要做的事 | 从这里开始 |
|---|---|
| 跑通一个小测试 | [构建与首次验证](getting-started/README.md) |
| 定位执行计划、节点或资源问题 | [架构和源码导航](architecture/README.md) |
| 修改函数或其他模块 | [从 `current_groups()` 追到执行结果](development/README.md) |
| 从 SQL 错误定位进程和阶段 | [一次请求](architecture/request.md) · [本机调试](development/debugging.md) |
| 新增或修改重载、优化规则、执行算子 | [函数实现](development/functions.md) · [规划与执行](development/plans.md) |
| 改动文件扫描或提交 | [Iceberg 读写路径](development/iceberg.md) |
| 写出覆盖这项行为的测试 | [回归用例示范](testing/cases.md) |
| 选择测试或查找外部输入 | [测试](testing/README.md) |
| 更新参考页并准备 PR | [贡献流程](contributing/README.md) |

## 第一次构建

使用仓库[指定的 Rust 工具链](../../../../rust-toolchain.toml)，按[构建说明](../../../../README.md#build)在仓库根目录编译。默认开发构建的程序位于 `target/debug/novarocks`。要了解程序怎样选择角色，先看 [CLI 入口](../../../../novarocks-server/src/main.rs)，再看[服务组装与启动](../../../../novarocks-server/library/src/)。

## 动手复现一次改动

先做第一项，学会从客户端结果找到实际参与的进程。其余练习可以任选一项，按[独立副本的准备和清理步骤](development/README.md#在独立副本重放改动)操作。修改前先记下预期，观察哪个用例能发现差异，最后恢复并重新运行。

| 从哪个问题开始 | 用什么核实 |
|---|---|
| [同一条连接怎么从两行变成五行](architecture/join.md#把这两行追到实际进程) | 用原请求 ID 找任务和进程，逐行解释键 2 的四对组合 |
| [增加一个按码点计数的函数](development/scalar-practice.md) | 核对中文、空串、NULL 和错误重载，再让[参考检查](contributing/references.md#用检查器演示缺一个重载)发现漏写的签名 |
| [TABLE 可以解析，结果列去了哪里](development/table-practice.md) | 分开验证语法往返、列展开和执行结果 |
| [给内连接推导非空条件](development/join-rule-practice.md) | 对照规则启用、禁用和恢复时的计划，检查重复键与外连接的保留行 |
| [表属性显示正确，新文件为什么没变](development/iceberg-practice.md) | 从属性声明追到写入器，核对文件数、行数和总和 |

改了手册示例时，再按[复核执行示例](contributing/README.md#复核执行示例)选择检查。预算预检只验证目录与配置，写入效果需要真实表。

## 沿一次读表查询找源码

以[按地区汇总销售额](../user-guide/overview/README.md#一条查询如何读取数据)为例，在[查询路径](architecture/README.md)中选择首次出现差异的环节。跨模块改动先核对[应用领域与执行所有权](architecture/application-domains.md)，涉及算子或计划包再查[模块约束](development/README.md#其他模块)。

## 选择验证方式

| 改动 | 从这里选择测试 |
|---|---|
| 选择验证入口、判读失败或缺项 | [测试流程与结果判读](testing/workflow.md) |
| 单个 Rust 组件 | [测试组织速查](testing/rust-test-organization.md#速查)与[开发验证入口](testing/test-governance.md#功能声明发现与开发入口) |
| SQL 结果、类型或报错 | [SQL 用例与预期](../../../../tests/sql/README.md#sql-方言与用例作者) |
| 跨进程发现、故障、重启或资源清理 | [System 测试](../../../../tests/system-test-runner/README.md)与[原生集群验证](testing/test-governance.md#原生集群验证) |
| 文档、链接或代码示例 | [文档维护与检查](../../../AGENTS.md#提交前检查) |

例如，改动语句拒绝条件时，先在语句准入模块核对可接受和应拒绝的输入。若用户看到的错误也会变化，补上 SQL 层的[错误断言](../../../../tests/sql/README.md#trino-错误断言)。涉及分布式行为时，按对应场景验证独立 FE 和 BE。

## 准备贡献

1. 按[架构决策领域索引](../../../adr/README.md#领域索引)确认约束。涉及接口或职责变化时，说明受影响的调用方。
2. 将实现、测试和受影响的用户说明一起更新。页面移动时，同步检查旧链接和代码引用。
3. 按 [PR 模板](../../../../.github/PULL_REQUEST_TEMPLATE.md)说明行为变化、验证结果和 ADR 影响。区分本地执行结果与 [PR 工程检查结果](testing/workflow.md#github-检查)。
