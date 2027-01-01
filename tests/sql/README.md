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

# SQL correctness entrypoint

原生 runner 仅发现 `tests/sql/correctness/`。当前阶段只维护功能与数据正确性，SQL benchmark binary、专用 workload、比较/采样协议及隐藏参数已退出；普通 elapsed 输出是运行说明。资产准入、失败保留和批准例外见 [测试治理](../../docs/guides/zh/developer-guide/testing/test-governance.md)，suite 覆盖见 [correctness map](correctness/README.md)。

## 原生运行与输入

生产验收使用 cross-process 1FE+3BE。runner 从仓库的 [FE 和 BE 角色模板](../../tools/ci/fixtures/system-scenarios-base/) 为本次运行生成角色目录，通过显式 `NOVAROCKS_BIN` 启动 Server。角色目录接收本次准入的 catalog 文件与各角色的运行参数。`--config` 指定 SQL runner 及其 fixture 输入。`all-in-one` 只作 smoke。原生 owner 为实际选中有限动作建立准确授权并拥有 spawn、READY、执行和实际 shutdown。标准 dev 的能力由实际 cfg 编入，能力不授予控制权。

先用规范 [dev-test.sh](../../tools/ci/dev-test.sh) 同次准备 workspace tests/bins，真实 Cargo JSON 绑定路径、自报和 hash。CLI 保留原 `tests/sql/runner/Cargo.toml` 与包身份，库位于其子目录；裸 `cargo run --manifest-path tests/sql/runner/Cargo.toml -- ...` 仍明确运行 SQL CLI。日常/CI 使用已准备程序，退出次级构建。完整合同见 [构建选择](../../docs/guides/zh/developer-guide/testing/test-governance.md#构建选择与控制授权)。

按 [共享 Compose 说明](../../docker/iceberg-rest/README.md) 启动服务，再读取本工作树配置。

```bash
source docker/iceberg-rest/runtime/local/env.sh
tools/ci/dev-test.sh prepare logs/sql-attempt/artifacts.json
source tools/ci/lib/build_capabilities.sh
export NOVA_CI_ARTIFACT_RECEIPT="$PWD/logs/sql-attempt/artifacts.json"
export NOVAROCKS_BIN="$(ci_bound_binary novarocks)"
sql_runner="$(ci_bound_binary novarocks-sql-test)"
"$sql_runner" \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" --suite filter --mode verify \
  --cluster-mode cross-process --cluster-size 3 \
  --results-file logs/sql-attempt/filter.results.jsonl
```

runner 根据选中成员从 `[env]` 和 `[exclusive_fixture]` 检查端点，并在生成结果、启动角色或访问所选 catalog 之前报告缺失。独占项目由调用者在自己的窗口准备，跨进程角色由 runner 管理。普通 schema 按本次运行前缀尽力清理，READY schema 只解除登记。原生记录保留实际退出、清理及 namespace 诊断。见 [ADR-0323](../../docs/adr/ADR-0323-consume-documented-sql-fixture-inputs.md)。

`[prepared_datasets."<suite>"]` 按比例配置 [READY resolver 文件](fixtures/benchmarks/README.md)。
`[reference_inputs]` 使用显式供给回执，HMS 在 `[env].hms_prepared_input` 指定 [手工准备文件](fixtures/iceberg-hms/README.md)。
这些输入路径相对 runner TOML 解析。

SQL 结果旁的 `*.effective-config.json` 记录角色模板目录摘要，以及 runner 配置与 SQL corpus 输入的摘要。

预检与正式运行共用选中成员的输入检查。用相同的 `--config`、选集和拓扑追加 `--check-run-inputs`，检查成功也不生成用例结果。只读列举不查询 Docker。

- 默认范围不使用 Spark。需要其他写入方才能产生的输入，先用 [`iceberg_table.py`](fixtures/iceberg_table.py) 经 REST 建表或改元数据，用 [`object_store.py`](fixtures/object_store.py) 放置已提交的文件。只有由 Spark 或 Iceberg Java 写出、读回本身就是被测性质时才调用 Spark，见 [ADR-0404](../../docs/adr/ADR-0404-keep-the-default-regression-free-of-spark.md)。
- 直接或间接调用 Spark 的成员声明 `spark = true` 和 `explicit_only = true`，缺后者时 runner 拒绝该声明。按该批次重载环境后检查 Compose 项目、网络、端点、defaults 和附加文件。HMS 另核对两份 defaults、回执的名称对、仓库和准备环境。主机的 `127.0.0.1:28005` 与容器的 `hms:9083` 可由同一项目映射。
- Trino 通过本机镜像检查取得不可变 ID，子进程按该 ID 启动并核对容器。缺镜像和 Docker 故障分列，不拉取。数据集沿用已有 READY 发布，按数据集及比例在每次调用中绑定一次。
- 手动整轮只有 `--scope full --sql-config PATH` 明确指向本轮配置才授权使用 HMS 回执，按 `-j 1` 执行。最后的清理会删除该名称对下的测试表。预检拒绝或未完成清理时，由准备者核实原名称并收尾。仅在专用窗口允许用 `--reset-exclusive-fixture` 重置已核实归属的 MV 项目。
- 对照原生记录的 `failure.source`、附加失败和收尾。服务故障阻断处置和续收。纠正输入后用原选集在新目录复验，HMS 重新准备并授权。历史比较保留实际绑定与稳定判据，原始错误行或更新行数差异仍可与先前通过对照。

用 `--list-declarations` 查看成员的有效条件、来源与批次要求。`--suite` 与 `--suite all` 默认选择普通成员，`--include-explicit` 扩大该范围；`--feature` 和 `--member` 可直接选择显式成员。`--check-run-inputs` 使用实际调用参数，只读检查完整选集。运行先按默认 worker 池执行普通成员，等它们及其清理退出后逐个执行整集群独占成员。`-j` 可调整普通段的 worker 数。

`--selection-group smoke`、`--selection-group targeted` 和 `--selection-group cross-process-core` 将 suite 选择限制到对应组。组归属由 suite manifest 的 `selection_groups` 与 `case_selection_groups.<stem>` 声明，逐例声明覆盖整个默认集合。`--include-explicit` 只扩大组内的资格。`--list-suites` 保留实际有命中的目录，`--list-declarations` 显示所选成员及其有效组。

suite 在 `suite.toml` 的 `[conditions]` 声明默认条件，在 `[case_conditions.<stem>]` 写逐例覆盖。声明的 `catalogs` 是该成员完整的用途集合。runner 按批次选集把用途、物理端点、warehouse 和角色凭据引用写入启动快照。每个成员用原 run 和 ordinal 分配 schema。清理入口按准确 catalog 与 schema 核对资源，FE 重启复用本批快照。

`query-lifecycle` 在独立批次启动角色。该套件在每个用例前检查进程没有分离工作，用例后核对累计计数及换进程记录。其他套件的失败写入可能仍持有清理责任，不能共用这些进程。

`fixture_case_local_views` 声明该 case 在内置 `default_catalog` 中实际需要的 schema、视图名与操作。runner 在绑定 case 变量后只允许对应视图操作。普通视图支持创建、替换和删除。明确声明的 `create-materialized-view` 让原负例到达 FE 做产品准入。这些声明只授予对象级操作，原 schema 清理仍受 catalog 和 schema 归属检查约束。

Iceberg 的 HMS 功能测试维护在 `iceberg-hms` suite，除非明确要求，否则不运行。runner 为该 suite 生成 `iceberg.catalog.type=hive_metastore` 和本次运行的 HMS warehouse 扩展。列举准入资源上界由默认 connector 组件测试保护。

普通 Hive 的 [双目录只读输入](fixtures/hive/README.md) 由独立准备者管理。
`hive` suite 整组声明 `hive_prepared_input = true`，显式选择后按成员和实际执行引擎绑定
`NOVA_HIVE_PREPARED_INPUT`。非分区 `hive_flat_orders` 和日期等值 `hive_selected_partitions` 支持双端比较，包含旧 ORC 的
`hive_reference_orders` 只在 Trino 上执行。正文、初始化和清理钩子均只允许只读语句。

HMS 的 `iceberg-hms` suite 使用封闭的 `hms-read-only-compatibility-v1` 输入。按 [HMS 准备说明](fixtures/iceberg-hms/README.md) 在独立命名空间用 Spark 建表，向本次配置提供准备回执。runner 只读列举和选择不启动 Spark。实际绑定从回执取得首个 append snapshot ID、命名空间及数据位置。清理权限随原准备记录保管。

58 步配方的 q1 核验回执，q2 观察预置的 `ice_hms`。q11 核对首次快照，q12 用同一 ID 执行数字形式的 `VERSION AS OF` 并检查三行结果。q40 复用该 catalog、命名空间、warehouse 和 V1 源文件。q51、q52 核对已存在与缺失 schema 的 RESTRICT 只读拒绝，q53 比较操作前后库存。q55 查看 MV，q56 列表，q57 检查 VIEW 空结果。q58 由 Spark 清理。准备回执、实际 SQL 和输入的摘要保存在 `tests/sql/.runtime/hms-evidence/<namespace>/`。

该 owner 在公共收尾中保管失败、取消和未使用的准备结果；清理首次派发前持久登记，同一次失败或 Unknown 不自动重派。远端 Spark settlement、原 host 进程组及 Server 的真实退出分别取证，未知状态保留原 intent，截止时间不续期。具体 fixture 操作见 [HMS fixture](fixtures/iceberg-hms/README.md)。

`--list-suites` 列出注册套件，包括 explicit-only。`--list-declarations` 输出 schema 1，包含成员及其功能、自有输入、环境输入、重项依据和暂停原因。列举不启动集群。`--suite all` 按原生 manifest 排除 explicit-only 和 DISABLED，构成常规 SQL 集合。`--list-extensions` 列出 runner 指令。执行前提供选中套件所需配置与 fixture，隔离 REST 套件仍由 runner 启停私有 fixture。 [SQL 文法扩展](../../docs/adr/ADR-0241-sole-trino-sql-dialect-and-closed-syntax-extensions.md) · [fixture 操作](../../docker/iceberg-rest/README.md)

一次调用固定拓扑和对象存储。同一实际 fixture 变体和启动配置的成员共享一批，上一批角色、代理及 fixture 真正退出后才启动下一批。MinIO 普通 REST 使用私有 REST 和私有 MinIO。READY 批次在私有 REST 登记已核对的表并继续读原共享 MinIO。声明私有 MV 隔离的成员使用专用 REST。发布代理只替换引擎的 REST 端点，Spark 等同批 producer 沿用物理端点。OSS 的普通 REST 使用机器级服务。独占 MV 成员可使用 [OSS 独占项目](../../docker/iceberg-rest/README.md#阿里云-oss-开发机)，例如 `iceberg-ivm/iceberg_mv_demand_filter`。此时按独占配置绑定角色凭据和存储类型。孤儿文件用例按批次选择存储，经 REST 确认原表路径后，在 OSS 上使用任务 SDK 写入并核实对象已删除。要求 READY 数据集或发布 hook 的成员仍需相应输入。

`-- @tags=test-capability:mv-index-first-scan-hold` 仅用于本用例明确重启的 FE。runner 在该代启动前授权，首轮在读取目录名单前等待。把标签放在需要冷索引或独占前台故障的首、末步骤上，单步只标一次。该代最后一个标记步骤后释放，下一代须独立声明。自动发现和后台发布顺序由 System 场景验证。

能力需求来自 merge/过滤后真正选中的有限步骤、已有指令与原生 capability tag；普通 SQL 仍使用同一主产物，内部断言不能因缺测试产物而跳过。feature 编入、profile、suite 名或旧环境不授予控制，裸测试 CALL 也没有自动权限。`test-capability:mv-document-observation` 只声明非破坏观察，不授予 wipe；未知 `test-capability:` 值明确拒绝。`mv_storage_contract_shared_document_revisions.sql` query 5/6 已就近声明此 tag，并保留原六个普通标签；两步只请求非破坏观察，SQL/expected/oracle 不变。G2 的完整 storage-contract 十个 case 已通过，验证范围与未运行项见 [G2 验证记录](../../docs/guides/zh/developer-guide/testing/history/tst-g2-validation-status.md)。

每次 FE/BE launch/restart 在 spawn 前读真实产物自报，保存原双流、实际退出和角色映射；会话绑定实际 Process 与准确 statement/动作目标。自报的 profile 声明、binary cfg、package 局部事实及 null/unknown 分列，明确不作发布认证。缺授权、错误产物、原期限到期和实际资源/进程清理失败都保留原始失败，不能用未命中注入的正常结果代替通过。

`mv-storage` 和 `iceberg-ivm` 用独立 REST 文档图、成功提交数、实际行和终页判断刷新效果。发布对由同一快照的私有记录和标准记录组成，当前记录损坏时验证点名访问被拒、改写跳过和删除重建。核验失败保留本句计数，后续普通刷新从实际表头重新规划。擦除仅在本次 FE 启动和整个 MV Accelerator family 获得明确授权、停止准入并等实际工作退出后进行。隔离要求见 [正确性用例说明](correctness/README.md#mv-受控过渡与后续迁移)。

## SQL 方言与用例作者

正向用例使用 Trino SQL。具名属性、过程参数和系统表由消费层核对。单一文法及能力准入见
[ADR-0261](../../docs/adr/ADR-0261-trino-sql-without-syntax-extensions.md)。

步骤内的 `;` 用于分隔 SQL。runner 分句后逐条提交。文法拒绝用例保留触发错误的原文，并声明
`SYNTAX_ERROR,USER_ERROR`。文法已接收、能力尚未支持的构造声明 `NOT_SUPPORTED,USER_ERROR`。
列、属性及其它业务错误按实际具名分类断言。

字符串用单引号，界定标识符用双引号。关系有别名时，用该别名限定列。
`WITH SESSION` 作用于整条根查询，也适用于被 `EXPLAIN ANALYZE` 解释的查询。例如
`WITH SESSION task_concurrency = 1 SELECT CAST(1 AS integer) AS "value";`。

## 验证、录制与差分

| 入口 | 执行的引擎 | 用途 |
|---|---|---|
| `--mode verify` | 默认 NovaRocks，`--engine trino` 改为只执行 Trino | 核对一个引擎与仓库答案。只有 NovaRocks 的结果可作回归证据 |
| `--mode record` | 所选步骤的答案来源，`--engine` 可只取其一 | 写入答案。已有文件需加 `--update-expected` |
| `--mode diff` | 两个引擎 | 分别报告 NovaRocks 对答案、Trino 对答案、NovaRocks 对 Trino，不写文件 |

```bash
# Compare one statement. No case file or recorded answer is needed.
"$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" --mode diff \
  --cluster-mode cross-process --cluster-size 3 --sql "SELECT CAST(1 AS decimal(3, 1)) / 3"

# Check the recorded answers of a suite against Trino alone. NovaRocks does not start.
"$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" --mode verify --engine trino --suite join

# Replace the rows that Trino owns in one case.
"$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" --mode record --engine trino \
  --suite join --only join_map_type --update-expected
```

### 答案来源与步骤指令

普通步骤的行由 Trino 给出。例外写在 SQL 脚本中，紧邻所属步骤。放在文件前言时由各步骤继承，步骤内的声明优先。

| 指令 | NovaRocks | Trino | 行答案来源 |
|---|---|---|---|
| 无 | 执行 | 执行 | Trino |
| `-- @non_trino=<理由>` | 执行 | 执行 | NovaRocks |
| `-- @skip_trino=<理由>` | 执行 | 跳过 | NovaRocks |
| `-- @only_trino=true` | 跳过 | 执行 | Trino |

理由写明 Trino 的答案或执行为何不适用，不能为空。两端恢复一致时，报告会提示复核 `@non_trino`。用单端步骤分别准备等价的数据，再用共同步骤断言。

`@expect_trino_error` 和 `@expect_update_count` 保留在 SQL 中，录制不生成它们。只声明 `@expect_error` 一类 NovaRocks 错误文本的步骤，差分会列出 Trino 的错误名供作者补写。`@skip_result_check=true` 的步骤只核对成败，在报告中单独计数。计划、日志与通道断言只在 NovaRocks 端检查。

Trino 执行时略过 `novarocks_` 开头的会话属性，其余设置与查询照常执行，报告列出略过的项。

### 出现分歧以后

只读语句的分歧不影响后续步骤，其余步骤继续对照和录制。会改变状态的语句出现成败分歧时，该例停在这里，只执行清理。后面未执行的步骤标为前序已分歧，有这样的步骤时该例算失败。`@non_trino` 不豁免这一条。普通 `--mode verify` 在首个失败处停止该例。

录制在一条用例的全部所选步骤都取得答案后，一次替换整个文件，未选步骤逐字不变。来源引擎拒绝语句、机制检查失败或执行中断时，原文件保持不变。答案写入后清理失败，本次调用仍以失败退出，已写的答案保留。录制只执行一次，不证明结果稳定，提交前要复核差异。

### 单节点 Trino 参照

需要 Trino 的调用启动一个单节点容器，结束时停止并移除。镜像版本只在 [versions.json](../../docker/fixture-inputs/versions.json) 声明。普通 `verify` 不启动它。反复调试时，可以用 `--reference-url http://127.0.0.1:<port>` 连接已经启动的 Trino。runner 只清理自己建立的命名空间，不停止该服务，运行记录写入它的地址和自报版本。所选用例需要的 catalog 若未配置，预检会列出缺少的名称。

近似函数的合法结果可能随节点数变化。HyperLogLog 一类函数出现差异时，先核对节点数的影响，再判断是否为产品问题。

### 行序与容差

产生结果的语句有顶层 `ORDER BY` 时逐行比较，否则按多重集合比较。窗口、聚合和子查询内部的排序不算。排序键有并列时补足排序键。`-- @order_sensitive=true|false` 可以显式改变，标准基准查询保留原文时用它声明无序。

只有 REAL 和 DOUBLE 使用相对误差，分别为 6 位和 12 位有效数字。DECIMAL、整数和看起来像数字的文本精确比较。

### 配置对照

`--verify-profile global-runtime-filter-off` 对 `suite.toml` 中 `[profiles.global-runtime-filter-off]` 声明的成员各验证两次，一次使用普通设置，一次关闭动态过滤，两次核对同一份答案。一条专门用例核对基线创建了过滤通道、关闭侧没有创建。`--results-file X.jsonl` 写入汇总，两侧的完整记录在 `X.baseline.jsonl` 和 `X.global-runtime-filter-off.jsonl`。它不属于普通回归。

来源、停写与比较规则见 [ADR-0433](../../docs/adr/ADR-0433-record-sql-expectations-from-the-engine-that-owns-each-step.md)。

## MySQL 兼容性用例

[MySQL 语料](correctness/mysql/README.md)记录每种输入的手算预期与待校准项。当前用例属于显式重项，可以分别在 NovaRocks 和 Trino 上验证读取、对象管理、分阶段写入、直接修改和按键变更。写入用例在引擎各自的私库中准备数据并独立读回。首次运行前按[镜像供给说明](../../docker/fixture-inputs/README.md#mysql-参照环境)准备对应平台的本地别名。只查声明时不需要服务。

```bash
"$sql_runner" --feature mysql --engine trino --list-declarations
"$sql_runner" --mode verify --engine trino --member sql-case:mysql/orders \
  --mysql-version 8 --mysql-version 9 --check-run-inputs
```

预检通过后去掉 `--check-run-inputs` 执行。两次订单验证共用同一个成员 ID 和行答案，JSONL 的批次、镜像 ID 与服务版本区分两条线。同一选择中的普通用例仍只跑一次。纯 MySQL 用例无需 REST 环境，`cross_catalog` 使用已准备的 REST 环境。录制每次只选一条版本线，使用独立结果目录。录制不会改动原生步骤的断言。

用例作者在 `[conditions]` 声明目录与 `engine_scope`。单端使用 `{ engines = ["trino"], reason = "..." }` 并给出原因。产品支持某一例后，在对应的 `[case_conditions.<case>]` 覆盖为 `engine_scope = { engines = ["novarocks", "trino"] }`。省略该字段会继承原限制。只有确实依赖某一版本的用例才填写 `mysql_versions = [9]` 和 `mysql_version_reason`。

参照 [receipt.sql](correctness/mysql/sql/receipt.sql) 连续编号。每个 `-- @mysql_native` JSON 指令紧跟 `-- query N`，正文到下一个编号为止。`prepare` 使用 `case/setup` 在私库准备数据。引擎 SQL 以 `${mysql_db}` 引用本端私库，`${case_db}` 仍归 Iceberg。`read` 使用 `case/observer` 或 `shop/observer` 的新连接，按顺序精确核对表头和字符串行，空集写 `"rows":[]`。需要区分 SQL NULL、文本 NULL 和二进制值时用 `IS NULL`、`HEX` 或 `OCTET_LENGTH` 明确表达。

失败时先按成员和批次查 `oracle.mysql_native` 中的步骤、执行端及实际值，再看引擎的 `step_comparison`。原生写入失联后结果未知，不重发。该例停止且不能发布候选。服务仍可用时继续其他用例。批末分别检查 `reference_exit` 和 `mysql_exit`，所有私库随当批数据卷回收。

## Trino 错误断言

```sql
-- @expect_trino_error=MISSING_COLUMN_NAME,USER_ERROR
CREATE TABLE ${case_db}.missing_name AS SELECT CAST(1 AS integer);
```

两项必填，去掉参数周围空白后，分别精确比较本次实际 Trino 错误的 `errorName` 与 `errorType`。默认步骤包含一条可执行 SQL。多语句步骤必须给出第三个字段，形如 `@expect_trino_error=SYNTAX_ERROR,USER_ERROR,2`。一基序号须指向步骤末条可执行 SQL，前面的语句均须按序提交并成功完成。注释和引号内分号沿原词法 splitter 处理。空步骤、shell、同一步其他报错指令和未显式指定序号的多语句步骤均拒绝。该断言不进行外层重试或 transient commit 重试；成功、HTTP／transport／本地控制失败、额外错误和任一字段不符都失败，消息文本不能替代结构化错误。

verify、record 与 diff 共用同一判定和 `expected_error` oracle。执行调用返回本次所有 attempt／statement 的实际提交、完成、typed result 与失败；后续查询不改写前次事实。基础设施失败停止普通后继；多个错误不能被首个匹配错误变成通过。解析与 HTTP 边界回归属于原 runner 常规 Rust 测试，复用其本地独占 peer 与退出 owner，不需额外 fixture。

## 计划中的估算行

结果文件保存整段计划时，runner 把 `Estimates` 和 `Reorder joins cost` 两种行里的字节数和成本换成占位符，保留行数和 `?`。这些数字随数据文件的列宽和计价节点数变化，与计划是否正确无关。

```text
Estimates: {rows: 1000 (<SIZE>), cpu: <COST>, memory: <COST>, network: ?}
```

录制和比较都会替换本次输出，不会改动已有的结果文件。整行不符合格式时原样保留，比较因此失败。`@explain_contains` 和 `@result_contains` 检查替换前的文本，可以断言具体数字。

```sql
-- @exact_explain_estimates=true
EXPLAIN SELECT k FROM ${case_db}.fixed_width;
```

`@exact_explain_estimates=true` 关闭替换，结果文件保存真实数字。只用于所有列都定长、并且固定了 `cost_estimation_worker_count` 的用例。目前由 `optimizer/cost_model_explain` 使用。

## Trino 更新计数断言

```sql
-- @expect_update_count=3
DELETE FROM ${case_db}.events WHERE day_key = 20260101;
```

`@expect_update_count` 接受非负十进制整数或 `NULL`。整数精确匹配实际完成响应的 `updateCount`，包括 0。`NULL` 要求响应带 `updateType` 且解码后无 `updateCount`。每步须有一条可执行 SQL。空步、shell、多语句和同一步的预期报错均拒绝。

### 语句执行统计

```sql
-- @statement_stats=nodes>=1,processedRows>0
SELECT id FROM example.orders;

-- @statement_stage_exists=nodes>=2,processedRows>0
SELECT a.id FROM example.orders a JOIN example.items b ON a.id = b.order_id;
```

`@statement_stats` 读取当前语句无 `nextUri` 的 Trino 页。`@statement_stage_exists` 在该页 `rootStage.subStages` 的后代中寻找一个满足整条指令的阶段。示例中的阶段谓词表示至少两个 BE 接管了这同一阶段的 Task，并且该阶段合计至少处理了一行。若要验证指定 exchange 或每台 BE 的工作，使用能识别相应事件的证据。

数值字段使用 `=`、`>=` 或 `>` 和非负十进制整数。查询和阶段共有 `nodes`、`totalSplits`、`queuedSplits`、`runningSplits`、`completedSplits`、`processedRows`、`processedBytes`、`physicalInputBytes`。查询另有 `internalNetworkInputBytes`、`physicalWrittenBytes` 和布尔字段 `scheduled`。阶段另有 `failedTasks` 和布尔字段 `done`。布尔字段使用 `=true` 或 `=false`。一行用逗号连接谓词，同一步可以写多行，各行都须通过。

原错误或结果检查通过后，runner 检查这一步的终页，包括匹配预期错误后的终页。查询级检查要求所有声明的字段都有值。阶段字段缺失时，runner 继续检查其余候选。字段类型错误、查询比较失败或没有合格阶段都会使断言失败。失败关联本次 query id 和实际 attempt，有终页统计时保留原始 JSON。定义列举与运行预检都会拒绝空指令、shell 和多语句步骤。

两种指令的 `nodes` 下界参与最少 BE 条件推导。`--list-declarations` 显示生效条件及来源。语句统计可在普通池和外部 Trino 端点使用。仍有进程日志窗口、重启或故障控制要求的步骤继续使用对应的隔离。见 [ADR-0311](../../docs/adr/ADR-0311-assert-sql-stats-on-the-original-statement.md)。

verify 和 record 都从原语句的完成响应取得实际计数，在 `update_count` oracle 中保留 query ID、命令类别、预期和实际计数。计数不符时直接判失败。

### 原语句查询详情

`@statement_detail` 沿本步骤初始 Trino 页的 `infoUri` 查询同一 ID。runner 使用原认证，每次 GET 保存原始响应和语句归属。成功、错误与预期错误步骤沿原 SQL 结果断言。出现晚到的 Task 实退事实时，仅在所需证据仍可能到达及原步骤期限未过时重查。

选择范围 `output`、`analyzed`、`all` 分别定位原输出 attempt、EXPLAIN ANALYZE 的被分析执行和该语句的全部实际执行。按 `scan`、`multicastSink` 或 `partitionedJoin.probeInput` 定位节点。扫描可以加 `relation` 指定全限定名称。按 `metric` 查标准行数或算子 owner 的具名计数。`distinctBe>=2` 要求两个不同的 BE 各有正值，并参与原生最少 BE 条件推导。`sum=0` 和其他精确合计要求可能贡献者的完整证据。缺字段、丢失、截断与裁剪不记零。

`aggregate/aggregate_filter_two_phase` 的 EXPLAIN ANALYZE 步骤随原 golden 验证下面的断言。范围只取被分析执行，`outputPositions` 只取 scan。同一个 BE 的多个 Task 只计一台。

```sql
-- @statement_detail=scope=analyzed,node=scan,metric=outputPositions,distinctBe>=2
```

`cte/cte_multicast_consumer_layouts` 用 `rowsPublished` 观察实际发布的行，仍用 `source_finished` 日志证明源的自然结束，因此保留日志独占。

SQL runner 启动的测试 FE 使用 `query.max-history=171`。1FE+3BE 探索批在同一 FE 上以默认 10 个 worker 混跑 19 个成员。最长取证窗口的保守上界约为 1.754 秒，同长度窗口内最多可能完成 169 条语句，单个目标最多可能有 56 条后继完成。配置额外保留用于核对结束顺序的一条查询和目标本身。出现 `detail pruned before observation` 时，按结果记录的 query ID 核对同 FE 结束顺序、生效配置和 GET 时间窗口。产品部署的保留规则见 [ADR-0312](../../docs/adr/ADR-0312-observe-query-details-from-the-original-statement.md)。

## golden 格式

golden 保存按 Trino 列类型解码后的规范值，不是 CLI 显示文本。格式见 [ADR-0210](../../docs/adr/ADR-0210-sql-golden-is-canonical-rendering-of-typed-trino-results.md)，来源见[验证、录制与差分](#验证录制与差分)，实现由 runner 的 [golden 模块](runner/library/src/golden/mod.rs) 统一拥有。

### section 与块

每个参与结果比较的 step 都写 `-- query N`，步骤号递增且不重复，单结果文件也不能省略。section 之间恰好一个空行；没有返回列的 step 可使用空 section；有列但零行的结果仍写类型行与列名。同一步的每条返回行语句各写一个类型块，不能把后一个表头拼成数据。以下示例以 `\t` 表示真实制表符：

```text
-- query 1
-- types\tbigint\tvarchar\tmap(integer, varchar)
id\tnote\tattrs
1\tNULL\t{"1":"x","2":"y"}
2\t"NULL"\t{}

-- query 3
-- shell
0
""
done

-- query 4
```

类型块以 `-- types<TAB>完整类型…` 开始，后接名称行和数据行。类型、名称与每行数据的列数相同，至少一列。类型保留 decimal 精度/标度、时间精度和 row 字段声明，如 `decimal(10, 2)`、`timestamp(6)`、`row("select" bigint)`。名称使用字符串规则。shell 块保存退出码和逐行 stdout，空输出行写 `""`；退出码与输出仍逐行严格比较。

第 0 列以 `-- ` 开头的行是元数据，只接受 `query`、`types`、`shell`、`legacy`；数据字符串以 `--` 开头时必须加引号。新增块或来源头属于显式格式扩展。

### 单元格与规范校验

| 类型或值 | 规范文本 |
|---|---|
| SQL NULL | `NULL`；字符串 `NULL` 写 `"NULL"`，空串写 `""` |
| boolean、整数 | `true/false`、十进制整数 |
| real、double | JDK 19+ `Float.toString/Double.toString` 规则，例如 `2.0`、`1.0E20`、`4.9E-324`、`-0.0`；非有限值写 `NaN/Infinity/-Infinity` |
| varchar、char、decimal、date、time、timestamp、json | 原字符串；按下面条件裸写或加 JSON 引号，时间精度保留 wire 原文 |
| varbinary | base64 文本，再使用同一字符串规则 |
| array、map、row | 紧凑 JSON；row 按位置写数组；map 键按 wire 文本转成字符串，并按键文本 UTF-8 字节序排序 |
| variant | 内联 JSON 原文，保留成员顺序；json 内容也不重排 |
| unknown | 只接受 `NULL` |

字符串仅在非空、不等于 `NULL`、不以 `"` 或 `--` 开头、不含 C0/DEL/反斜杠且没有尾部空白时裸写。前导空白可以裸写，因此 EXPLAIN 缩进保留。其余写 JSON 字符串：使用 `\"`、`\\`、`\b\f\n\r\t`，其余 C0 与 DEL 写大写十六进制 `\u00XX`；非 ASCII 和 `/` 原样保留。嵌套字符串总有引号，嵌套 SQL NULL 为 `null`，非有限浮点为 JSON 字符串。map 排序只是文件表示，不放宽比较。

runner 先展开 fixture/catalog 占位符，再按类型解析并重新渲染，要求逐字相同；额外空白、非规范转义、未排序 map、错误宽度和未知类型会明确失败。手工编辑后先运行所属 suite。文本断言使用解码后的字符串内容，其余单元格使用规范文本；多个块按语句顺序连接。类型与名称严格相等，结果行按[行序与容差](#行序与容差)比较。

### 语料级会话声明

[corpus.toml](correctness/corpus.toml) 是语料输入，内容为：

```toml
[session]
time_zone = "Asia/Shanghai"
```

声明缺失或有未知键即启动失败。runner 每次请求发送该时区，客户端能力固定为 `PARAMETRIC_DATETIME,VARIANT`。每个用例持有独立 catalog/schema/属性，逐页累积会话变化，成功结束才应用；每步覆盖 `query_timeout`。FE 重启后保留会话事实并重建 HTTP 连接池。固定请求时区不宣称已经交付新的 SQL 时区语义。

回归套件按连接配置初始化会话。需要固定计算宽度的用例在 SQL 中显式使用 `SET SESSION task_concurrency = 4` 或 `WITH SESSION task_concurrency = 4`。跨端重放对两端保留相同设置。CLI 外加 `--target-session-sql` 属于 DIAGNOSTIC。

### 旧格式块与转换

迁移暂时允许 `-- legacy` 块，其名称和数据仍是原 TSV 转义，内容不加类型、不猜测类型：

```text
-- query 6
-- legacy
old_value
3
```

正常 verify 到达旧块时，语句失败沿现有错误处理，语句成功则报“旧格式期望待转换”，不当作通过。`diff` 仍比较两个引擎，并报告仓库检查缺口。留存的旧块由语料维护者逐块处理。[ADR-0210](../../docs/adr/ADR-0210-sql-golden-is-canonical-rendering-of-typed-trino-results.md) 记录了它们当初保留的依据。

`--convert-legacy` 把实际类型化结果按旧格式渲染，在原排序和容差政策下等于旧期望时才生成类型块，保留旧行序和占位符。它同样遵守步骤的答案来源和停写规则，任一所选块不等价时整个文件保持不变。

下列命令使用前文已绑定的 `$sql_runner`、`NOVAROCKS_BIN` 和 fixture 配置，分别执行受旧期望约束的转换、普通 verify 和只读旧块清单。转换报告不等于普通 verify 通过。

```bash
# Export baseline_variant_offset_seconds from the recorded baseline UTC offset.
"$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" --suite join \
  --mode record --convert-legacy \
  --legacy-variant-offset-seconds "$baseline_variant_offset_seconds" \
  --cluster-mode cross-process --cluster-size 3

"$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" --suite join \
  --mode verify --cluster-mode cross-process --cluster-size 3

"$sql_runner" --suite all --list-legacy-goldens
```

`--legacy-variant-offset-seconds <i32>` 在转换时必填。值来自基线主机的实际记录，不能从语料请求时区推导。基线、转换与判定核对在同一台具备完整 fixture、READY 数据集和足够空间的 macOS 或 Linux 验收主机上执行；保留各次源码、程序自报、fixture、实际主机和原始结果。偏移必须取自该主机的实际基线记录，不能用当前默认偏移补造基线事实。列出命令每行输出一个旧块 JSON，包含 suite、case、step 和块序号；停用 suite 的残余同样要纳入最终清单。每块的等价核对、处置覆盖、协议边界改写和新旧判定都保存在本次独占尝试中，原始失败与后续复跑分别保留。

## 开发选择与逐 case 证据

开发入口按功能与自有输入选择。多个 `--feature <id>` 与 `--member sql-case:<suite>/<stem>` 可取并集，列举和执行使用同一选择。源文件与规范 golden 是成员输入，suite 配置和钩子是容器输入。删除仍由存活成员使用的 golden 会留下验证义务。显式重项、暂停、不稳定和已知失败各有独立语义。 [开发声明格式与入口](../../docs/guides/zh/developer-guide/testing/test-governance.md#功能声明发现与开发入口) · [处置登记](../../tools/ci/baselines/dispositions.json)

`--check-run-inputs` 使用执行选择和配置，只读校验可在启动前确认的 profile、拓扑、fixture、数据集和参考输入。实际运行只有一次原生调用，按所选成员的 profile 和 fixture 条件分批。各操作使用自身期限。旧的 `--suite/--only` 仍用于具名执行或直接诊断。

加 `--results-file /absolute/local/new-attempt/sql.results.jsonl` 写出独占 JSONL。run 记录写明执行的引擎、参照身份和配置对照的一侧。run 先记录调用和选择，各批在启动角色前记录本批成员和配置，逐个追加 case。suite 保留 init、cleanup 和输入确认，一次调用的 end 汇总各批的收束结果。原 SQL golden、断言、日志和退出码保持权威。case 记录声明与实际执行的 oracle、有效 verify 开关、输入摘要、失败特征和快照引用。

case的`diagnostics`独立保存publication故障中原查询的错误、部分执行和保留状态，不进入`oracle.required/executed`。保留诊断不授予正确性断言或完整`R_old`输入资格；真实保留失败仍使原case失败，不能靠诊断字段伪造PASS。

开发结论要求固定选择中的全部活动成员在同一次完整侧调用中通过 verify 并实际收束。手动回归按 suite 归组，逐批核验计划成员、执行、退出与清理。`--scope full` 包含所有活动 SQL 成员，显式 System 仍有缺口，`--from` 只在新目录生成 SQL 报告。见[测试流程](../../docs/guides/zh/developer-guide/testing/workflow.md)。`--mode diff`、`--engine trino`、`--sql`、`--verify-profile`、`--no-verify`、record/update、自定义 epsilon、关闭 oracle 或改变断言策略的结果保留为诊断。结束确认输入改变、失败、取消和清理违约分别保留。

## 受管进程与原始双流

cluster-harness 继续拥有 FE/BE 的应用生命周期、1FE+NBE 拓扑、readiness、准确授权与 restart；共享 test-support 的独立 monitor 拥有具体 OS Child、进程组信号与实际 wait。runner、IDE 或外层测试异常退出后，monitor 仍履行失联回收；失联和清理错误继续保留，不因最终未发现残留进程变成通过。普通成功退出、原始断言和日志检查完成后才释放诊断，正式材料仍由外层正式入口保留。

角色的输出定位文件指向 run-owned `stdout.log`、`stderr.log` 和监护记录，不能把 locator 当 combined log。runner/harness 通过原始 source handle 读取，失败材料关联真实位置；实时完整 UTF-8 行诊断上限为 1 MiB，超限明确失败并保留原始字节，不截断完整 SQL golden 输出。snapshot 拒绝替换/截短的日志文件。完整 capture 消费原期限，timeout/复制失败后的原始双流保留在 `diagnostic_root`。

受原查询期限约束的 shell 走 `ManagedCommand`/capture；共享运行中未单独指定query期限的shell仍受原fixture预算；没有fixture预算的私有路径由原owner运行。Docker/fixture owner、stdin 协议 helper、listing observer 和专用 fencing helper 也不被这份共享接线自动接管。嵌在 nextest 中首次启动 runner 前，外层测试必须先 `ensure_run_retention(deadline)` 并保留继承上下文；直接运行 SQL CLI 无需伪造 nextest 身份。普通保留默认最近三次已收束调用；活动和未完成材料不淘汰，正式材料不受该窗口影响。

容器运行状态根及正式证据根需 bind-mount 支持的本地文件系统；overlay 不作锁语义 fallback。详细 API、保留/释放责任、macOS 排查与 native Linux x86_64 尚未补齐的验证见 [test-support README](../test-support/README.md)。规范 Rust 的 nextest 与正式原始结果接口见 [CI README](../../tools/ci/README.md)；这些机械验证不替代本 suite 的真实 fixture 和 1FE+3BE 验收。

### Iceberg 扫描载体观察

普通 Iceberg 数据和 change-window 扫描会检查授权 split 的 Parquet footer。顶层物理
字符串列在全部非空行组都有完整字典编码证据时发布字典，证据不足时发布 view。普通变长
二进制与聚合物化视图私有状态表的字符串沿各自的 view 声明发布。

Iceberg reader 的首批行数、字节上限和列载体由原 Connector、Coordinator 和 Worker 的 Rust 测试验证。
`NOVAROCKS_CONNECTOR_SCAN_FIRST_CHUNK` 仍记录每个已调度 split 实际发布首个非空 Chunk 的
connector、plan node、split 序号与行数。需要检查不同 BE 各自产生 Chunk 的用例继续使用
`@be_log_be_count_at_least`，由进程日志窗口保持独占。

## SSB/TPC 数据正确性

`ssb`、`tpc-h`、`tpc-ds` 与其他 suite 共用正常成员发现、结果比对和真实退出检查；分别消费 scale `1`、`1`、`1GB` 的共享 READY 数据。仅以完整 成员的 `prepared_dataset` 绑定输入，不读取旧测量 scenario/window 定义。

输入 owner 先显式准备。下例变量需要替换成仓库外独占尝试目录和真实 suite/scale，不在 verify 的错误恢复路径自动供给：

```bash
python3 tests/sql/fixtures/benchmarks/resolve_benchmark_fixture.py \
  --suite "$suite" --scale "$scale" --shared-root "$NOVA_ENV_SHARED_BENCHMARK_ROOT" > "$attempt/resolved-dataset.json"
tests/sql/fixtures/benchmarks/bootstrap_benchmark_data.sh \
  --suite "$suite" --scale "$scale" --resolved-dataset "$attempt/resolved-dataset.json" --ensure
```

同次 publication、真实 Spark image/BOM、schema与对象布局由既有输入 owner 核对。消费者只运行 `--check`，核对 READY 的 dataset key、manifest URI、publication identity/ETag及实际 warehouse；缺失、失效或不匹配即非零退出，不启动集群或重写数据。新对象存储需重新显式供给，共享 READY 不属于 worktree purge。

```bash
"$sql_runner" \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" --suite ssb,tpc-h,tpc-ds --include-explicit --mode verify \
  --cluster-mode cross-process --cluster-size 3 --cluster-launch-profile performance
```

`performance` 是 clean harness 启动配置，支持 release binary、拒绝 fault 注入。三套数据正确性 suite 是 explicit-only，维护者每周执行完整轮次。只改选择、相容批次或证据时，用 TPC-H `q2` 验证混合批次。改动触及 READY 解析、publication/ETag、物理 warehouse/fixture 或原输入绑定作者时，使用对应 READY 配置完整执行三套，保存各套的原生结果和清理。 [SSB](correctness/ssb/README.md) · [TPC-H](correctness/tpc-h/README.md) · [TPC-DS](correctness/tpc-ds/README.md)

## 失败、材料与退出

语句失败与 mismatch 非零退出，原始 FAIL 保留。未传 `--write-actual-dir` 也由失败材料根保存 case/expected/actual/diff；默认根为 `logs/sql-test-failures`，可用 `--failure-artifact-dir` 或现有环境变量选择真实独占材料位置。FE/BE 日志、suite hook错误、primary error和cleanup error分别记录，cleanup失败不能被结果 PASS 覆盖。每次重跑换新材料根，不自动复跑或删除旧失败。

suite init失败仍执行所属cleanup一次；case失败不跳过正常cleanup；runner拥有实际cluster shutdown和残留进程核对。执行成功、SQL ERR、取消、owner排空、进程退出是不同事实。定向通过不覆盖全量 raw FAIL，批准的本次例外与运行结果分别表达。

### 案例的夹具归属

在套件的 `suite.toml` 中按案例声明额外输入。路径从仓库根目录起算，
使用 `/` 分隔。独占文件用 `member`，共享文件用 `container`，
每个实际使用者都要登记。原生清单列举时会检查案例名和路径，
并把声明追加到该案例的 `owned_inputs`。例如

```toml
[case_fixture_inputs]
example = [{ path = "tests/sql/fixtures/example/setup.py", kind = "member" }]
```
