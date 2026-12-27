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

# 基线单元测试修复与 Paimon 测试暂停

> 历史记录，仅说明下文所列版本和输入。当前验证流程见[选择测试](../README.md)和[测试治理](../test-governance.md)。

本轮起点是 PR #1215 后的 `origin/main` 提交 `4c6df1089`。目标是处理此前记录的 26 个组件失败，并在保留资产的前提下暂停 Paimon 专项测试。原始 FAIL 和当时批准的例外仍见 [G2 记录](tst-g2-validation-status.md)。

其中 5 条 ARRAY、top-k 和 BY 编译器用例按当时决定保留完整的成功预期，等待相应产品能力。没有忽略用例、改成预期拒绝或计为通过。

## 修复内容

- COW 封闭 AST 的构造和堆内存预估改用字段声明的逻辑类型。普通二进制使用 VARBINARY，显式声明的 Variant、LargeInt 和受支持嵌套类型保留 SQL 身份。无法用当时 SQL 类型表示的 UUID 和不透明域仍拒绝。Variant 夹具显式声明自身类型，COW 消费方使用 Provider 创建的冻结读取来源，并核对绑定和实例。开始写入时复制包含逻辑元数据的完整 Field，沿用原请求的内存预算，以 Provider 失败和清理用例核实实际请求。
- 计算结果的转换根据最终值细化标量根的可空性，保留语义类型、原生槽位、字段身份和既有边界。结构校验仍拒绝类型及结果身份变化。
- Decimal256 先加宽有符号 scale 再取负，覆盖 scale 为 −128 的情况。共享实现、精确行效果和全域对照均覆盖这个值。Decimal128 的运算顺序及 Float32 对 NULL、无穷值的不同处理保持不变。
- Physical Utf8 的 IN 准备与受控求值共用原有的相等比较实现，覆盖 JSON、Variant、字节比较、NULL、标量广播、候选顺序和原始控制原因。

最小 scale 的回归用例改名为 `legacy_decimal_float_minimum_scale_preserves_mathematical_and_carrier_contracts`。26 项分析保留旧名到新名的映射。

两份传输夹具原先重复冻结根用途，调整后由客户端消费方冻结一次。声明、可空性、身份、指针及错误输出拒绝断言不变。旧 COW 字符串对照调用独立的原始字面量、转换与解析路径时也保留实际字段元数据。

当时更新到 main 后已有 10 项满足要求，分别为 2 项长时区报错、1 项原生哈希绑定和准入、7 项 SQL 标量存在性判断。它们重新执行并单独计数。

## 保留成功预期的五项用例

```text
exec::expr::approx_top_k_actual_sql_source_tests::approx_top_k_actual_original_required_sql_complete_compilation
exec::expr::array_struct_subfield_actual_sql_source_tests::array_struct_subfield_actual_required_sql_compiler_closure
exec::expr::by_window_required_actual_sql_tests::by_window_actual_compiler_required_nonnull_int_expression_key
exec::expr::by_window_required_actual_sql_tests::by_window_actual_compiler_required_nullable_decimal_value_utf8_key
exec::expr::by_window_required_actual_sql_tests::by_window_actual_compiler_required_running_int32_decimal_key
```

前两项需要完整的 ARRAY_STRUCT_SUBFIELD 与 ARRAY_SORTBY 路径，其余三项需要 MAX_BY 和 MIN_BY 的窗口实现。当时由 C03、C14 和 BY 产品工作分别跟进，保留原始输入和成功预期。

## Paimon 测试暂停范围

当时保留生产 Provider 注册、Connector 代码、测试正文、SQL 和结果文件、Spark 写入模板及 JSON 对照。使用无实际行为的第二个 Provider 名称的通用身份与接口测试继续运行。

- 121 个 Paimon 专项 Rust 测试通过恒假 cfg 排除。Connector 同时关闭 Cargo 自动集成发现和默认库测试。显式使用 `--lib` 或 `--include-ignored` 也无法启用这些测试。
- SQL 套件记录停用原因，默认选择忽略，明确选择时在执行前拒绝。保留 6 个 SQL 文件、28 个查询块和 5 个预期结果文件。
- 13 个原生 System 场景仍能以 DISABLED 状态列出，启动夹具和角色前拒绝选择，含 6 个 Connector 场景、5 个混合目录规划场景及 2 个扫描就绪和取消场景。
- 完整 CI 停止准备 Paimon 夹具，也不再用它替换 Iceberg 的运行时和 SQL 配置。后续 TST-G18a 更新了 ADR-0155 的夹具输入规则，优先使用已有环境，缺失时选择 iceberg-rest 配方，不执行自动 BOM 验证。
- 24 个夹具 Python 测试跳过，入口拒绝执行。已有私有数据仍可以手动准备、检查完整性和清理。

暂停期间没有取得 Paimon 行为验收结论。当前读取状态参见[数据源说明](../../../user-guide/connectors/paimon.md)。

## 当时的验证结果

最终两个组件完整运行后，21 项当时要求通过的用例都通过，5 项延期预期仍在缺失的 ARRAY、top-k 和 BY 实现处失败，未出现其他失败。`final-scope-analysis-r6.json` 保留新旧名称映射和逐项判定。通过范围为 21 项。

| 最终组件 | 通过 | 失败 | 实际退出码 |
|---|---:|---:|---:|
| Frontend Application | 1654 | 0 | 0 |
| Execution | 3609 | 5，均为上列延期项 | 101 |

最终验证直接使用源码未变的 `cow-targeted-r4` Cargo 构建生成的完整 Rust 测试程序，单线程运行，无过滤。构建采用 `dev-opt` 和两个组件的 test-controls 功能。首尾源码输入摘要和两份程序的 SHA-256 一致，记录了实际等待和进程组消失情况。`full-binary-r6-build-provenance.json` 保留构建和命令来源。共享 Git 引用变化曾使不同 Cargo 调用反复编译版本组件，因此直接执行已有的完整测试程序，保留原选择和断言。

相关验证通过项为 Functions IN 7、Decimal Float64/Float32 12、SQL 根结构和类型 20、SQL 套件选择 5、System 注册选择 1、传输 3 和 COW 36。模拟 CI 编排与选择检查通过，Python 发现报告 24 个 Paimon 跳过项。显式 `--lib --include-ignored` 执行 0 项并退出 0，显式选择集成目标在运行前被拒绝并退出 101。这些结果只证明暂停机制。

## 早期失败与适用范围

- Execution r1 的借用不匹配、FE r1 的绑定键不匹配和 FE r2 的测试可见性错误都阻止了组件执行。
- r3 中 Execution 通过 3607、失败 7，FE 通过 1652、失败 2。额外的夹具问题在 r4 与 r6 前完成修正。
- r5 受当时的 25 GiB 磁盘下限影响而停止，退出 −15。保留部分输出，FE 未完整运行。之后该次工作的下限调整为 15 GiB，r6 完成两个组件的完整运行。

本轮没有完整 CI、发布矩阵、数据集 SQL 或原生端到端结论。

## 当时的本地材料与资源记录

以下位置仅用于定位产生这些记录的机器。

```text
${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/baseline26-paimon-pause/20261014T065537Z/
```

该目录当时保留命令、源码及差异和输入摘要、标准输出和错误、等待与退出、进程组观察及名称映射。前一轮 G2 原始失败保留在原目录。未确认这些材料已共享或上传。

当时只回收该会话中已停止使用、可以重新生成的缓存。r6 清理了 19,458 个非可执行缓存文件，逻辑大小为 8.36 GiB。由于还有并发磁盘活动，不能把净可用空间的全部变化都归因于本次清理。所有可执行文件的大小和修改时间不变，两份测试程序的摘要也保持一致。之前一次较慢的清理被中断，退出 143，未计成功。源码、批准记录、原始失败、夹具输入和其他会话均保留。后续构建可重新生成删除的对象文件与库。
