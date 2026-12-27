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

# 按改动选择测试

[一次从 Rust 到 SQL 和文档的验证](reference.md)

[开发者手册](../README.md) · [Rust 测试组织](rust-test-organization.md) · [测试治理](test-governance.md)

先写清要证明的行为，再选择能观察它的层。用 `current_groups()` 举例，注册表可以证明有一条零参数签名，SQL 能验证用户看到的值，组文件刷新和跨请求身份则需要实际服务。

| 改动 | 建议入口 | 检查要点 |
|---|---|---|
| 文字、链接或可执行示例 | [文档检查](../../../../AGENTS.md#提交前检查) | 验证受影响的链接和命令。移动被编译或运行时读取的输入时，另查实际消费方。 |
| 函数声明、绑定或内部算法 | [定向 Rust 测试](../getting-started/README.md#验证一个公开签名)与[测试位置](rust-test-organization.md#速查) | 核对具名用例确实被执行，覆盖成功和失败分支 |
| 结果、列类型、顺序、错误或会话 | [SQL runner](../../../../../tests/sql/README.md#原生运行与输入) | 对照 [SQL 用例和错误断言](../../../../../tests/sql/README.md#trino-错误断言)，使用原生配置和匹配的数据集 |
| 成员变化、认证、故障、重启、清理 | [System runner](../../../../../tests/system-test-runner/README.md) | 查看场景需要的角色、控制能力、外部服务和退出证据 |

可按[一条函数调用的回归示例](cases.md)练习如何分别验证列类型、行值和预期错误。

## 查找用例和输入

1. 从[功能目录](../../../../../tests/functional-catalog/README.md)和具体测试的声明选择成员。按上表中的 runner 说明准备程序和环境。在各自的终端用 `"$sql_runner" --list-declarations` 或 `"$runner" --list-declarations` 查看声明。列举不启动集群，也不代表测试通过。
2. 检查成员属于默认、显式还是暂停范围。对照依赖的服务、地址、凭据、数据集版本和独占要求。需要外部服务时按[本机数据环境](../../../../../docker/iceberg-rest/README.md)准备。只为选定测试准备所需输入。
3. 需要验证实际分布式行为时使用独立的 1 FE + 3 BE。记录运行时的版本、配置、命令、选择范围和退出状态。SQL 结果不符时，先核对输入、执行计划和实际结果，再判断预期是否应该变化。
4. 缺少私有服务、授权或专用数据而没有执行时，标明 `NOT_RUN` 和缺失条件。若程序已经执行并失败，保留失败记录、原始输出和清理状态。补跑使用新的记录，不能替换原失败。

## 测试输入随消费方维护

例如 [System 固定输入](../../../../../tests/system-test-runner/fixtures/) 随测试程序维护。移动测试数据前先搜索 `include_str!`、运行时路径、清单与摘要，再检查受影响的读取与校验。覆盖范围以用例实际读取的路径为准。

参照[测试流程与结果判读](workflow.md)选择入口，区分[四层验证与证据组合](test-governance.md#四层验证与证据组合)。历史记录可以用于追查当时的输入和例外，不能推断当前提交的状态。

- [TST-G2 验证快照](history/tst-g2-validation-status.md)
- [早期单元测试修复和 Paimon 暂停记录](history/baseline-unit-test-repair-status.md)
