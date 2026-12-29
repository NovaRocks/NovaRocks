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

# TPC-DS 数据正确性

本 suite 在正常 SQL correctness runner 中执行完整查询及现有独立 expected；不是性能实验。`suite.toml` 声明 `explicit_only = true` 与 `tpc-ds` / scale `1GB` 的 prepared dataset。查询数量与选择只以当前 suite manifest 和实际 discovery 为准。

## SQL 来源

查询取自 Trino 仓库提交 `bbef87d7675`，答案由 Trino 录制。更新查询时从同一来源取，不自行改写。

- 默认取 [trino-benchmark-queries](https://github.com/trinodb/trino/tree/bbef87d7675/testing/trino-benchmark-queries/src/main/resources/sql/trino/tpcds)，它为几条查询补了排序列，结果稳定。
- `q23` 和 `q24` 取 [trino-product-tests](https://github.com/trinodb/trino/tree/bbef87d7675/testing/trino-product-tests/src/test/resources/sql-tests/testcases/tpcds)。前一份的参数在 1GB 数据上返回空结果。
- `q30` 把 `c_last_review_date_sk` 改成本数据集的列名 `c_last_review_date`。
- 同一查询的 a、b 两部分放在一个文件里，作为两个步骤。
- 函数名去掉双引号，`q2`、`q14`、`q23` 给 `FROM` 中的子查询补上别名。NovaRocks 还不接受这两种写法。

下列查询暂时保留原有 SQL，对应能力补齐后再换成 Trino 的版本：

- `q10`、`q35`：Trino 的版本在 `OR` 中使用关联 `EXISTS`，NovaRocks 还不支持。
- `q7`、`q9`、`q13`、`q18`、`q26`、`q27`、`q28`、`q47`、`q53`、`q57`、`q63`、`q85`、`q89`：`AVG(DECIMAL)` 的返回类型与 Trino 不同。

## 数据与运行

输入由既有 Spark/REST/MinIO producer 显式准备，消费者只 check READY，核对准确 dataset key、manifest、warehouse与publication identity/ETag。缺输入或校验失败非零退出，不自动 ensure。详细准备、失败材料和cleanup步骤见 [SQL入口](../../README.md)。

```bash
cargo run --locked --profile dev-opt --manifest-path tests/sql/runner/Cargo.toml --bin novarocks-sql-test -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" --suite tpc-ds --include-explicit --mode verify \
  --cluster-mode cross-process --cluster-size 3 -j 1 --cluster-launch-profile performance
```

命令从仓库根运行，`NOVAROCKS_BIN` 指向本次实际构建；`performance` 仅为clean启动配置。suite init建立正常catalog并访问已准备表，全部case依次比对结果，suite cleanup与FE/BE实际shutdown由原生owner执行。语句错误、mismatch与cleanup错误保留raw FAIL和材料，不重录expected或降低断言。

维护owner为SQL correctness领域；成本为共享全量数据和独立1FE+3BE。runner/输入绑定修改必跑三套数据集suite；相关planner/operator语义变更选择本suite；每周完整轮次由维护者手工执行，自动调度尚未交付。当前文档不是本次或P09通过收据。
