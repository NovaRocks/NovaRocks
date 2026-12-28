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

# 为一个 SQL 行为选择回归测试

[测试入口](README.md) · [测试治理](test-governance.md) · [Rust 组织](rust-test-organization.md) · [SQL 规则](../../../../../tests/sql/README.md)

## 区分绑定、求值与结果展示

以 [reverse 的公开重载](../development/functions.md)为例。已存在的[函数准入用例](../../../../../tests/sql/correctness/function/sql/function_intrinsic_admission.sql)里，第 5 条即使没有返回数据也要得到数组列的类型。第 6 条传了两个参数，应当在绑定时拒绝。

```sql
-- query 5
SELECT reverse(ARRAY[1]) AS reversed_array WHERE FALSE;

-- query 6
-- @expect_trino_error=FUNCTION_NOT_FOUND,USER_ERROR
SELECT reverse(1, 2) WHERE FALSE;
```

在 CLI 中执行时这些注释不做断言。SQL runner 识别其指令。查阅[对应预期文件](../../../../../tests/sql/correctness/function/result/function_intrinsic_admission.result)，第 5 条有 `array(integer)` 和列名 `reversed_array`，没有数据行。第 6 条的预期错误已在 SQL 中指定，无需虚构一个成功结果集。

算法改动还需覆盖真实行。下面的片段可独立运行。加入已有用例时按该文件的规则分配 query 编号。

```sql
SELECT reverse('沪A') AS txt, to_hex(reverse(X'0041')) AS bytes_hex,
       reverse(ARRAY[1,NULL,3]) AS items;
```

应返回 A沪、4100 和 [3,NULL,1]。同时核对字符、二进制和数组的输入输出类型。按[结果文件规范](../../../../../tests/sql/README.md#golden-格式)记录列名、类型和单元格。值一样而类型改变也可能破坏下游。答案由 Trino 录制，两端答案不同时先用 `--mode diff` 定位，见[验证、录制与差分](../../../../../tests/sql/README.md#验证录制与差分)。

## 写入成功要验证什么

读写操作要同时检查报告给用户的计数和后续可见数据。例如[删除回归](../../../../../tests/sql/correctness/iceberg-dml/sql/rwm18_metadata_delete_row_level_fallback.sql)要求只删除一行、计划走行级路径、能在快照看到相应的删除记录，并验证剩余行。

- `@expect_update_count=0` 表示命令明确报告零行。`@expect_update_count=NULL` 要求命令返回更新类型且没有计数。一个步骤只放一条待断言的 SQL。
- `@statement_stats=nodes>=1` 可以验证有执行节点参与。要证明跨节点数据流、特定失败或清理，还需要对应的进程和协议证据。
- 先记录来源和旧快照，再检查新版本、准确行值和清理结果。提交状态未知时保留原请求证据，避免用第二次成功覆盖第一次失败。

## 选择最小且充分的入口

| 需要证明 | 应看哪一层 | 常见漏项 |
|---|---|---|
| 算法、类型规则或拒绝条件 | 负责模块的 Rust 测试，先列出目标再核对实际运行数量 | 名称过滤后零项也可能返回成功 |
| 在客户端可见的列、值、顺序和错误 | SQL 用例及对应结果，按[原生输入与运行方式](../../../../../tests/sql/README.md#原生运行与输入)验证 | 录制和验证不同，预期值需要独立核对 |
| 身份刷新、节点替换、进程重启和退出 | [System 场景](../../../../../tests/system-test-runner/README.md)及其启动、故障注入和清理记录 | 单进程模拟不能证明独立角色间的网络和生命周期 |
| 跨引擎写入和读取 | 明确记录谁写、谁读、使用的服务、文件与快照 | 同一实现写入再读回可能掩盖格式错误 |
| 文档文字、导航或示例 | [文档维护](../contributing/README.md)与实际受影响的命令 | 链接有效不能证明命令或 SQL 可以执行 |

在仓库根先定位改动会碰到的输入。下列命令不会启动原生集群。

```bash
rg -n 'reverse\(' tests/sql/correctness/function/sql/function_intrinsic_admission.sql
rg -n '^-- query (5|6|8)$' tests/sql/correctness/function/result/function_intrinsic_admission.result
rg -n '@expect_update_count|@statement_stats|RowLevelDelete' \
  tests/sql/correctness/iceberg-dml/sql/rwm18_metadata_delete_row_level_fallback.sql
```

运行验证前，按所选 runner 的说明准备同一版本的产物和实际数据。已设置程序变量时可先运行 `"$sql_runner" --list-declarations` 或 `"$runner" --list-declarations` 查看成员及输入要求。完整的选择、授权和结果合成见[测试治理](test-governance.md)。

## 怎样报告结果

将构建版本、选择的用例、实际执行数、通过和失败数、跳过原因、环境和输出位置放在一起。保留失败后的修复和重试过程，区分原始结果、已知例外和未运行项。历史样例见 [TST-G2 记录](history/tst-g2-validation-status.md)，其中的例外不能套用到当前提交。
