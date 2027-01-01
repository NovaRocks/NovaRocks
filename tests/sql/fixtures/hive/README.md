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

# 普通 Hive 双目录输入

显式用例让 NovaRocks 和 Trino 484 通过同一台 Hive Metastore 读取两个同名库。需要
[共享 MinIO、Spark](../../../../docker/iceberg-rest/README.md) 和
[独立 HMS 项目](../../../../docker/iceberg-hive/README.md)。先在同一个 Docker
环境中完成供给和启动，再从仓库根目录执行。准备者写入数据并负责回收，
运行器只读取准备回执。开发默认回归不需要启动这些服务。

## 准备与使用

先按 [SQL 测试说明](../../README.md) 取得同一版本的 `sql_runner`。用
`image:trino` 供给本机平台的 484 镜像。HMS 4.0.0 镜像内只有 JRE 8，准备者使用 REST-MV 已供给的
`image:gradle-builder`（linux/amd64，JDK 17），从原 HMS 容器提取客户端依赖，
离线编译 Java 8 管理端。加载本工作树生成的两份环境，
保留 `NOVAROCKS_SQL_TEST_CONFIG` 中指向共享环境文件的 `env.spark_env_file`。
输入目录必须尚不存在。下例为单个读者保留查询和清理各自的退出状态。

```bash
source docker/iceberg-rest/runtime/local/env.sh
source docker/iceberg-hive/runtime/local/env.sh
mkdir -p logs
attempt=$(mktemp -d "$PWD/logs/hive.XXXXXXXX")
producer=tests/sql/fixtures/hive/fixture.py
export NOVA_HIVE_PREPARED_INPUT="$attempt/input/ready.json"
primary=0
python3 "$producer" prepare --run-dir "$attempt/input" || primary=$?
if [ "$primary" -eq 0 ]; then
    "$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" --mode diff \
      --cluster-mode cross-process --cluster-size 3 --member sql-case:hive/hive_flat_orders \
      --member sql-case:hive/hive_selected_partitions \
      --member sql-case:hive/hive_redirect_direct \
      --member sql-case:hive/hive_redirect_both \
      --results-file "$attempt/flat.jsonl" || primary=$?
fi
if [ "$primary" -eq 0 ]; then
    "$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" --mode verify --engine trino \
      --member sql-case:hive/hive_reference_orders \
      --results-file "$attempt/results.jsonl" || primary=$?
fi
cleanup=0
if [ -f "$attempt/input/owned.json" ]; then
    python3 "$producer" cleanup --run-dir "$attempt/input" || cleanup=$?
fi
printf 'attempt=%s primary=%s cleanup=%s\n' "$attempt" "$primary" "$cleanup"
test "$primary" -eq 0 && test "$cleanup" -eq 0
```

[非分区用例](../../correctness/hive/result/hive_flat_orders.result)在两个引擎上分别核对 3 行与 2 行输入，区分空值和文本 `NULL`，覆盖仅用于过滤的列、重复输出和计数。NovaRocks 进程使用回执中的宿主机地址，环境文件提供 `AWS_S3_ACCESS_KEY_ID` 和 `AWS_S3_SECRET_ACCESS_KEY`。容器内的 Trino 使用同一服务的容器地址。[日期分区用例](../../correctness/hive/result/hive_selected_partitions.result)在两端分别核对 2026 年 1 月 1 日的明细、合计 35 与 400、只投影日期时的实际行数。需要旧 ORC 的宽查询只发往 Trino。
改用 `--reference-url` 时由服务所有者配置相同的两个目录并负责停机。
实际版本和两个目录中外表的位置都必须与本次准备相符。独立的 10 条预期
保存在 [hive_reference_orders.result](../../correctness/hive/result/hive_reference_orders.result)，
只运行 Trino 不能证明 NovaRocks 已经支持 Hive。

### 同库混合表

`hive_redirect_direct` 与 `hive_redirect_both` 使用各自的独立批次，在默认和具名 HMS 目录中分别安装 `hive/iceberg`、`hive_named/iceberg_named`。两端先核对回执中的当前退款快照。直读批次还要求两种跨格式读取都被拒绝。双向批次从 Hive 核对 Iceberg 快照，从 Iceberg 核对普通表行数，然后交换两张表的入口计算净额。默认和具名目录的预期分别为 33 和 380。生产者在登记表时逐一核对 HMS 指针及其指向文件中的表 UUID 和当前快照。

外接 Trino 时，每次只选择一种配置的成员，分别提供相符的服务。Runner 只读取外接目录。两端必须保留准备者的库和对象，最后由同一准备者统一清理。

## 核对与中断恢复

- `owned.json` 在第一次写入前保存运行身份、各侧表名、源行、位置和服务映射。
  共享的 `hive` 目录只新增本次库，`nrh_<run_id>` 是本次独占目录。
  两边都使用 `sales_<run_id>`，由 `${hive_schema}` 展开。
- `files.json` 保留 Spark 直接读取的列和行，以及两张 Iceberg v2 退款表的
  UUID、当前快照和元数据路径。订单旧分区在 `warehouse` 桶，格式为 ORC，
  新分区是 `novarocks` 桶中另一个位置的 Parquet。两边都从 HMS 取得日期。
- `hms.json` 保存原生客户端读回的表、分区存储描述和金额统计。
  `ready.json` 在回读完成后发布，附带两桶的对象清单。各读者共用这一份回执，
  禁止把它用作写入授权。核对 `results.jsonl` 中的引擎、版本、逐句结果和退出状态。
- 中断后先确认所有读者及准备进程已退出，再在原环境对同一目录重试
  `cleanup`。即使尚未发布 `ready.json`，也可以从 `owned.json` 恢复。
  退出时收回回执，核对已发布的库存与 HMS 身份，再删除本轮登记和独占前缀。
  若发现变化，保留差异与现场。各次回收记录位于 `cleanup-*/`，
  `cleaned.json` 表示回收完成。不要删除共享项目、共享桶或其他轮次的库。

## 投影分区

两个目录各有一张 `projected_orders`。生产脚本只登记表、四个分区列和投影参数，回读时核对 HMS 的分区名列表为空。Parquet 只放到 `projected/cn/03/2024/02/29/a/`。首个目录的两行金额为 11、24，命名目录为 110、240。租户 b 没有对象。[独立预期](../../correctness/hive/result/hive_partition_projection.result) 分别校验步长与补零、UTC 闰日和缺失目录。此用例继承 Hive 套件的显式运行条件。

## 标量演进与时间

两个目录的 `scalar_orders` 都把 `units` 写在 `amount` 前，文件使用 INT，表按相反顺序声明 BIGINT。默认目录第一行按名读取金额为 25，按位为 2。两个读者显式使用 UTC。Spark 用微秒值写 INT96 并回读核对，纳秒查询的末三位应为零。真正带纳秒尾数的远期日期由 [System 文件样本](../../system-test-runner/src/scenarios/hive_temporal_files.rs) 独立写入。[SQL 用例](../../correctness/hive/sql/hive_scalar_evolution.sql) 随 Hive 套件显式选择。

`nested_orders` 的三行依次包含空的父值、有编号的父值和编号为空的父值。两个目录文件都只写 `customer.id INT`，表声明为 `STRUCT<id:BIGINT,city:STRING>`。同时写入 NULL、空集合和含 NULL 元素的集合。Spark 回读时按 `seq` 核对完整结构。[显式查询](../../correctness/hive/sql/hive_nested_projection.sql) 比较下推开关与两个目录的值。[默认 System 场景](../../system-test-runner/src/scenarios/hive_nested_projection.rs) 另用独立写入的列块对照 Worker 的实际读取范围。
