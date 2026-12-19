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

# TST-G2 验证记录

> 历史记录，仅说明下文所列版本和输入。当前验证流程见[选择测试](../README.md)和[测试治理](../test-governance.md)。

截至 2026-10-14，经批准保留已知失败、延期其余验证后交付 PR。验收标准保持不变。当时并未通过全部 G2 验收项。后续修复结果另见[基线修复和 Paimon 暂停记录](baseline-unit-test-repair-status.md)。

## 版本与批准范围

已完成的运行使用冻结的 Source24 输入，共 434 个文件，其中 Rust 357、TOML 62、锁文件 1、Shell 7、Markdown 7。基于 `5aadca36dcc0e0b6673e4eda5e492599d7104eb3` 和本地实现，包括已记录的 368 个修改文件。之后两处 SQL 能力注释变更有独立的运行时输入记录，确认编译输入未变。上述结果适用于记录的输入集合，不能直接归到干净的 Git 提交。

实现提交 `797e075073f1e12cf64e36472e357661a7dc1e52` 保留 Source24 的 Rust、Cargo 和 Shell 字节，另有纯文档差异。随后合入 main 的 `78a8a461dc61a60d1722bca8983a74789642f652`，含内置 Iceberg SDK 更新和此前的文档改动。整合时解决调用点格式和控制连接冲突，并将与上游重号的测试授权决策调整为 ADR-0175。按当时明确授权，整合后未重新构建或测试。

当时接受设计第 2 版和计划第 3 版。下列引用位于当时的本地工作流仓库。

| 记录 | 值 |
|---|---|
| 原批准快照 | `50438599edba9db7b2fe20ddc627383d85693105` |
| 单独批准的 26 项基线处置快照 | `ce9b46a2aa106ddc60cef87e0fd83842efebad2b` |
| 判据位置 | `NovaRocks/workflow/plans/2026-10-14-tst-g2-named-baseline-disposition-v1.md` |
| SHA-256 | `9f0dc971543ebfb0c962135fee2b2c64d61a82a03bcd6ccc753683181da66228` |

这些引用没有随 PR 上传。以下变体和混合构建结果仅对当时的输入有效。后续 CI 使用同一份 Server，FE 放置时检查发布版本，排空替换场景也使用同一份 Server，见 [ADR-0295](../../../../../adr/ADR-0295-admit-native-backends-by-release-version.md)。

## 已完成的验证

| 范围 | 实际结果 | 适用边界 |
|---|---|---|
| 普通 Server、System runner、SQL runner 和 Primary 控制版 Server | 四份 `dev-opt` 构建和构建信息命令通过 | 普通产物未报告测试能力，Primary 报告 12 项所属组件能力，无 M07 变体。核对等待、源码回执、产物摘要和原始文件保留情况 |
| 五个独立变体 | 最终源码的构建、自报、常规冲突与元数据检查、无授权冒烟测试通过 | 仅覆盖 `mem-1-m07-exact-mysql-write`、`mem-1-m07-closing-pressure`、`mem-1-m07-root-observation`、`mem-1-m07-hms-listing-observe`、`native-compatibility-test-fixture` 的既定组 |
| Compatible 及原生不兼容用例 | 构建和 `native-compatibility/other-island-hard-cut` 通过 | epoch 相同、构建身份不同。1 FE + 3 BE 在 Worker 预留前拒绝，保留角色与退出证据 |
| 组件编译保护 | 原有 12 项最终目标均实际到达 | 包含保留运行与准确补测，原阶段的失败和未知事实仍有效 |
| 变体叶目标 | 原有 9 项最终目标的保护事实已核实 | 补测检查实际最终目标 cfg，早期检查的是 Cargo 功能传播 |
| V3 原生控制、基线及结果代表组 | 原选定的 13 个场景均通过 | 复核原有动作和角色范围，未扩充场景 |
| 原生 MV 恢复 | 原有 8 个用例均通过 | 复核断言、普通 BE、各代 FE 最小授权、停止与准入关闭、清空前等待 Worker 退出、重启及清理错误传播 |
| 显式 SQL 套件 | `lnp-3a-mv-rebuild` 1/1，`lnp-3d-mv-accelerator` 7/7，`mv-storage-contract` 10/10，三条命令均退出 0 | 原生 1 FE + 3 BE，完整 verify，无过滤或录制。仅修改第 5 和第 6 条查询的能力注释，SQL 和结果不变 |
| Shell 入口 | 2 项行为检查和 6 项 Bash 语法检查通过 | 没有完整 CI 运行结论 |

上述 MV 和 SQL 运行保留角色、夹具和代理清理错误并计为失败，成功结论要求实际退出。普通 BE 没有控制声明。进程和套接字消失的观察范围包括 FE 重启。

12 项组件保护覆盖 Frontend Application、Native Adapter、MySQL Adapter、FS、Failpoint、Server、Query Application、Execution、Iceberg Connector、Worker、MV Application 和 Version。9 项叶目标包括 4 个 Frontend M07、2 个 MySQL、Query Application exact-MySQL-write、Iceberg HMS-listing-observe 和 Version native-compatibility-test-fixture。

先前的变体运行也验证了授权和退出连接。Exact 通过 166、Closing 通过 200、HMS 通过 1,498，另有原先忽略的 4 个互操作测试。这些是 Source22 留存结果，已核对与当前组件文件只有格式差异，未在 Source24 重新执行。实际授权操作和退出等待已复核，完整私有矩阵仍为 NOT_RUN。

V3 证据还有两个限制。原夹具清理了成功结果投递的运行时 wire 和 census 文件，仅留阶段摘要与原始断言。凭据代理在 Drop 中等待线程退出，但丢弃了 JoinHandle 错误，因此没有一般性的错误传播结论。

## 组件完整运行与批准的基线处置

两条库测试命令都显式使用 `dev-opt` 控制目标、`--test-threads=1`，没有过滤或跳过。实际 Cargo 退出码均为 101，原始结果均为 FAIL。

| 包 | 通过 | 失败 | 忽略 | 过滤 | 单独处置 |
|---|---:|---:|---:|---:|---|
| `novarocks-coordinator-application` | 1,649 | 3 | 0 | 0 | 已批准的 3 项基线失败 |
| `novarocks-execution` | 3,593 | 23 | 0 | 0 | 已批准的 23 项基线失败 |

独立分析结果为 `ACCEPTED_WITH_EXPLICIT_BASELINE_EXCEPTIONS_RAW_FAIL`。核验了批准的具体名称、原始 panic 原因、原测试名覆盖、批准快照及最终保留文件摘要。只对诊断原因中的标准 UUID 做归一化，另存源码位置。6 项共享锁中毒还要对应同一个在先的 percentile ABI 失败。名称相同不足以接纳新失败。

该处置仅对下列 26 项有效，构建、授权、原生、MV、SQL、清理及其他 G2 条件仍需单独验证，也不沿用 G7c 的例外。

Frontend Application 的 3 项如下。

```text
query_execution::dml::cow_closed_ast::tests::small_values_keep_original_literal_caster_and_parser_intersection
query_execution::dml::mutation_flow::tests::admitted_cow_consumer_tests::real_cow_consumer_retains_internal_window_through_session_ast_and_last_buffer
query_execution::dml::mutation_flow::tests::cow_rewrite_query_casts_variant_values_payloads
```

Execution 的 23 项如下。

```text
exec::expr::approx_top_k_actual_sql_source_tests::approx_top_k_actual_original_required_sql_complete_compilation
exec::expr::array_struct_subfield_actual_sql_source_tests::array_struct_subfield_actual_required_sql_compiler_closure
exec::expr::between_actual_sql_compiler_tests::between_actual_compiler_decimal_literals_without_integral_cast_source
exec::expr::by_window_required_actual_sql_tests::by_window_actual_compiler_required_nonnull_int_expression_key
exec::expr::by_window_required_actual_sql_tests::by_window_actual_compiler_required_nullable_decimal_value_utf8_key
exec::expr::by_window_required_actual_sql_tests::by_window_actual_compiler_required_running_int32_decimal_key
exec::expr::compiled_program::guarded::temporal_phase_tests::long_zone_data_error_is_full_until_owner_row_projection
exec::expr::inlist_required_actual_sql_tests::inlist_actual_compiler_utf8_case_truthonly_original_required_source
exec::expr::inlist_required_actual_sql_tests::inlist_actual_compiler_utf8_truthonly_original_required_predicate
exec::expr::inlist_required_actual_sql_tests::inlist_actual_compiler_utf8_value_nullable_original_region_source
exec::expr::legacy_decimal_float_cast_baseline_tests::legacy_decimal_float_original_min_scale_debug_panic_or_release_wrapping_not_fixed
exec::expr::legacy_time_source_errors_baseline_tests::original_unknown_zone_deepest_error_retains_entire_long_string
exec::expr::numeric_unary_owned_transaction_tests::numeric_unary_owned_transaction_actual_coalesce_isnull_and_if_are_consumers_of_computed_domain
exec::expr::numeric_unary_owned_transaction_tests::numeric_unary_owned_transaction_actual_sql_three_widths_frame_and_exchange_keep_public_receipt
exec::expr::numeric_unary_public_transport_tests::numeric_unary_public_transport_observed_receipt_preserves_first_control_cause
exec::expr::percentile_hash_native_n1_availability_tests::hash_native_n1_exact_admission_preserves_original_variadic_binding_and_refuses_before_fold
exec::expr::sql_scalar_presence_candidate_tests::sql_presence_candidate_completion_uses_actual_request_mode_before_fold_or_publication
exec::expr::sql_scalar_presence_candidate_tests::sql_presence_candidate_hour_literal_and_projected_column_refuse_before_fold
exec::expr::sql_scalar_presence_candidate_tests::sql_presence_candidate_invalid_pattern_is_not_prepared_or_evaluated_by_admission
exec::expr::sql_scalar_presence_candidate_tests::sql_presence_candidate_snapshot_keeps_exact_bindings_and_table_owner_separate
exec::expr::sql_scalar_presence_original_tests::sql_presence_original_hour_literal_is_bound_without_fold_or_owner_admission
exec::expr::sql_scalar_presence_original_tests::sql_presence_original_hour_projected_column_is_bound_without_fold
exec::expr::sql_scalar_presence_original_tests::sql_presence_original_invalid_regexp_literal_is_not_a_binding_error
```

Internal COW 的组件覆盖仍有缺口。原始夹具缺少 Provider 的原始读取回执，所要求的消费方与窗口性质仍未证明。MV 或 SQL 通过也不能补足该组件证据。

## 失败与延期验证

| 范围 | 交付状态 | 边界 |
|---|---|---|
| System 分配器构建与配置 | FAIL，未完成 | 触及当时的 25 GiB 磁盘保护线。Cargo 返回 −2，直接子进程等待结束后原进程组仍有编译器后代 |
| 未设置 profile 时的行为 | NOT_RUN | 前一项失败，未能启动 |
| 物理协议和限制 | NOT_RUN | 正向、限制检查及 4 项协议测试未完成 |
| 发布版普通与控制构建 | NOT_RUN | 实际构建、自报及 `debug_assertions=false` 检查未完成 |
| `runtime-filter-distributed` | NOT_RUN | 原有 8 个用例未完成 |
| 数据集 SQL | NOT_RUN | SSB 13、TPC-H 22、TPC-DS 99，合计 134 个。READY 输入验证只覆盖数据准备 |
| 最终 `local-full-ci.sh` | NOT_RUN | 未由该入口一次跑完默认 SQL、常规组件与 Server、冒烟和默认 System 阶段 |
| 私有变体完整实验矩阵 | NOT_RUN | 没有用历史私有绑定、资格摘要或回执代替实际执行 |

保留 System 分配器的资源失败与进程组未退出记录。单独的清理回执核对了残留编译器 PID 437、1156 的完整参数、SIGKILL 派发和随后消失的事实。原始 FAIL 保留，未取得已被重新接管的后代进程的等待回执，构建仍未完成。

其余验证按当时批准的范围延期。NOT_RUN 仍缺执行证据。`dev-opt` 产物信息不能证明发布行为、最终 LTO 与代码生成设置、全部依赖覆盖和编译器影响、无缓存构建、Linux 性能或 G2 全部验收。

## 历史材料索引

原始输出、等待回执、源码绑定、进程观察和独立分析位于产生记录的机器。

```text
${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/tst-g2/20261013T074919Z-d8ae151e/
```

本地文件和工作流 Git 对象没有随文档上传，PR 未确认共享可用性。下表保留原始相对路径。

| 材料 | 当时运行目录下的相对位置 |
| --- | --- |
| Source24 输入绑定 | `p06-final-source24-binding-01.json` |
| SQL 运行时注释与范围说明 | `p05-runtime-tags-compiled-input-bridge-01.json`、`p05-runtime-tag-bridge-scope-clarification-01.json` |
| 四份产物和最终保留 | `p06-current-products-refresh-02/summary.json`、`p06-current-products-refresh-02-final-retention-audit-01.json` |
| 五个变体 | `p06-final-source-variant-independent-12/summary.json` |
| Compatible 与原生用例 | `p06-compatible-build-final-source-08/result.json`、`p06-source24-native-other-island-command-12/native-case-reviewed-result-01.json` |
| 组件和叶目标保护复核 | `p06-final-owner-twelve-reviewed-02.json`、`p06-final-leaf-nine-reviewed-01.json` |
| FE 和 Execution 全量原始运行及单独处置 | `p04-current-owner-facts-and-disposition-r2-20261014T021622Z/actual-run/`、`p04-current-owner-facts-and-disposition-r2-20261014T021622Z/approved-analysis/approved-verdict.json` |
| 26 项批准回执 | `p04-named-baseline-disposition-approved-01.json` |
| 代表性原生组 | `p04-source24-native-control-group-12/command-result.json`、`p04-source24-native-baseline-result-group-12/command-result.json` |
| MV 8 项和 SQL 18 项 | `p05-source24-native-mv-group-12/command-result.json`、`p05-source24-mv-sql-{lnp-3a-mv-rebuild,lnp-3d-mv-accelerator,mv-storage-contract}-12/command-result.json` |
| MV 和 SQL 范围与生命周期复核 | `p05-mv8-and-explicit18-readonly-review-20261014T052746Z/REVIEW.md` |
| System 分配器原始失败 | `p06-remaining-matrix-facts-03/system-and-unset-profile/summary.json`、`system-allocator/actual-build.exit.json` 位于该阶段目录 |
| 单独的残留清理 | `p06-system-profile-residual-actor-cleanup-01.json` |
| Shell 检查 | `p06-current-shell-entrypoint-results-12.json` |
