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

# 按用途设置、检查和撤销 Session 属性

[全部会话属性](session.md) · [部署选项](keys.md) · [会话与客户端](../sql-statements/metadata.md)

每个属性的公开基准来自默认构建。使用 `SHOW SESSION LIKE '属性名'` 对照本连接的 Value 和 Default，随后逐项设置、运行观察语句、重置并再查。下方 SET 和 RESET 是两个操作，两者之间请执行所需查询。主机参数、会话设置和某个计划能否采用优化分别判断。以 `lake.` 开头的项只作用于这个 Iceberg Catalog。

使用文件授权时，先确认[系统和目录的设置权限](../security/access.md#系统规则和目录规则)。同一属性从 SQL、请求头或单句覆盖传入，都要检查设置权限。

## 修改前后都查一次

在同一连接使用默认部署做对照。第二个连接在第一条 SET 后单独运行 SHOW，仍应看到本连接自己的值。HTTP 调用方要[处理响应头](../clients/http.md)，否则下一句看不到本次设置。

```sql
SHOW SESSION LIKE 'enable_dynamic_filtering';
SET SESSION enable_dynamic_filtering = false;
SHOW SESSION LIKE 'enable_dynamic_filtering';
SET SESSION enable_dynamic_filtering = true;
SET SESSION enable_dynamic_filtering = false;
RESET SESSION enable_dynamic_filtering;
SHOW SESSION LIKE 'enable_dynamic_filtering';
SET SESSION task_concurrency = 4;
SHOW SESSION LIKE 'task_concurrency';
RESET SESSION task_concurrency;
```

动态过滤在默认部署中依次为 true、false、true。RESET 删除整项覆盖，若部署默认是 false，重置后回到 false。[`task_concurrency`](#task_concurrency) 设为 4 会请求四路计算，3 会报 INVALID_SESSION_PROPERTY。RESET 恢复部署选择。

### 怎样验证动态过滤真正进入计划

在已执行 `USE lake.demo_shop` 的独占 REST Schema 中运行。使用新的 sales 和 t 名字。需要控制写入时先检查[建表权限](../sql-statements/create-table-as.md)。

```sql
CREATE TABLE sales AS SELECT x AS id, mod(x,3) AS k
FROM (VALUES sequence(1,8000)) t(a) CROSS JOIN UNNEST(a) u(x);
CREATE TABLE t AS SELECT * FROM (VALUES (BIGINT '1','a'),(BIGINT '2','b')) z(k,title);
SET SESSION novarocks_explain_detail = 'VERBOSE';
SET SESSION enable_dynamic_filtering = true;
EXPLAIN SELECT count(*) FROM sales s JOIN t r ON s.k=r.k WHERE r.title='a';
SELECT count(*) FROM sales s JOIN t r ON s.k=r.k WHERE r.title='a';
SET SESSION enable_dynamic_filtering = false;
EXPLAIN SELECT count(*) FROM sales s JOIN t r ON s.k=r.k WHERE r.title='a';
SELECT count(*) FROM sales s JOIN t r ON s.k=r.k WHERE r.title='a';
RESET SESSION enable_dynamic_filtering;
RESET SESSION novarocks_explain_detail;
DROP TABLE t;
DROP TABLE sales;
```

本例在 1 FE + 3 BE 上，两次计数都是 2667。打开时 VERBOSE 计划出现 `RUNTIME FILTER GRAPH` 与动态过滤通道，关闭后不再出现。计划、数据和版本会改变是否放置。比较实际扫描量还要查 [Profile](../performance/profile.md)，不能只看过滤通道。

## 系统属性

[enable_dynamic_filtering](lookup.md#enable_dynamic_filtering) 控制动态过滤是否可用，部署来源和重置方法见该条目。以下未声明固定基准的属性，先查 SHOW SESSION 的两列。空白可表示没有设置覆盖，不能当成数值零。

## 隐藏不可访问列

### `hide-inaccessible-columns`

<!-- doc:config config.properties -->

在协调节点的 `config.properties` 中设置，类型为布尔值，默认 `false`。设为 `true` 后，所有会话使用星号查询时都隐藏没有读取权限的列。

### `hide_inaccessible_columns`

<!-- doc:session 系统 -->

系统会话属性，类型为 `boolean`，默认值继承协调节点的 `hide-inaccessible-columns`。

```sql
SHOW SESSION LIKE 'hide_inaccessible_columns';
SET SESSION hide_inaccessible_columns = true;
WITH SESSION hide_inaccessible_columns = false SELECT * FROM profiles;
RESET SESSION hide_inaccessible_columns;
```

上例适用于部署值为 false 的环境。WITH SESSION 只覆盖本句。部署值为 true 时，请求头、SET SESSION 和 WITH SESSION 都不能关闭隐藏，尝试关闭会得到 `INVALID_SESSION_PROPERTY`。RESET 恢复部署值。

只有 id 可读时，开启隐藏后 `SELECT p.* AS (x) FROM profiles p` 只输出 id。没有可见列时报 `TABLE_NOT_FOUND`。关闭隐藏后，星号包含所有普通列，列权限不足会导致查询失败。直接写 `p.profile` 或 `p.profile.*` 始终检查 profile 列的读取权限。列掩码在字段展开前生效。

## 语句和诊断

### `max_recursion_depth`

<!-- doc:session 系统 -->

`integer`，正整数。公开基准为 `10`，来源为部署 `max-recursion-depth。限制递归展开深度。用同一递归查询比较可达层数，先检查停止条件。

`SET SESSION max_recursion_depth = 6` · `RESET SESSION max_recursion_depth`

### `skip_redundant_sort`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `true`，来源为部署 `optimizer.skip-redundant-sort`。开启时，子查询、整条括号查询，以及 `INSERT` 和 `CREATE TABLE AS` 的源查询中，没有同层 `LIMIT`、`OFFSET` 或 `FETCH` 的 `ORDER BY` 不会执行。`UPDATE`、`DELETE`、`MERGE` 语句里的子查询和物化视图定义里的子查询同样适用。排序键引用的列仍要存在，也仍要有读取权限。

设为 false 后这些排序会执行，但表里的行仍然没有顺序，读取时要自己写 `ORDER BY`。用 `EXPLAIN` 查看计划中是否还有 `SORT BY`。Trino 对这种写法会返回 `REDUNDANT_ORDER_BY` 警告，NovaRocks 暂不返回。

`SET SESSION skip_redundant_sort = false` · `RESET SESSION skip_redundant_sort`

### `optimize_metadata_queries`

<!-- doc:session 系统 -->

`boolean`，默认 `false`。打开后，如果查询只依赖分区键并且能取得全部匹配分区的键值，Hive 可以直接用分区值计算 `min`、`max`、`approx_distinct` 和去重聚合等结果。**空分区也会贡献键值。** 例如 1 月 1 日有两行，1 月 2 日的分区已经登记但没有文件。下面的查询在默认设置下得到 1 日，开启优化并命中后得到 2 日。

```sql
SELECT max(ds) FROM hive.sales.daily;
WITH SESSION optimize_metadata_queries = true
SELECT max(ds) FROM hive.sales.daily;
```

同时查询 `count(*)`、使用采样或按普通数据列过滤时，仍需要读文件。只获得候选分区名时也会继续扫描。可用 `EXPLAIN (TYPE DISTRIBUTED)` 检查对应的 `SCAN` 是否改为 `VALUES`。需要依据真实行判断最新日期时，请保持关闭。

`SET SESSION optimize_metadata_queries = true` 修改当前会话。`RESET SESSION optimize_metadata_queries` 恢复部署默认值。

### `optimizer.optimize-metadata-queries`

<!-- doc:config config.properties -->

在 FE 的 `config.properties` 中设置 [`optimize_metadata_queries`](#optimize_metadata_queries) 的默认值，默认 `false`，修改后重启 FE。Worker 校验该项，规划由 FE 完成。

### `optimize_top_n_ranking`

<!-- doc:session 系统 -->

`boolean`，默认 `true`。对带 `ORDER BY` 且能确定排名上界的窗口，允许在排序时提前截取候选。关闭后仍执行窗口和原有筛选。[NEAREST](../sql-statements/join.md#用-nearest-查成交时的最新报价) 仍为每条左行取最近的一条。没有窗口排序的行号上界优化不受该属性影响。

用 `SHOW SESSION LIKE 'optimize_top_n_ranking'` 查看当前值和默认值。执行 `SET SESSION optimize_top_n_ranking = false` 后，可在单句开头用 `WITH SESSION optimize_top_n_ranking = true` 覆盖。执行 `RESET SESSION optimize_top_n_ranking` 恢复部署默认值。

### `optimizer.optimize-top-n-ranking`

<!-- doc:config config.properties -->

在 FE 的 `config.properties` 中设置 [`optimize_top_n_ranking`](#optimize_top_n_ranking) 的默认值，默认 `true`，修改后重启 FE。Worker 校验该项，规划由 FE 完成。

### `optimizer.optimize-top-n-row-number`

<!-- doc:config config.properties -->

Trino 的旧配置名，与 [`optimizer.optimize-top-n-ranking`](#optimizeroptimize-top-n-ranking) 设置同一个布尔值。新配置建议使用后者。SQL 会话统一使用 `optimize_top_n_ranking`。

### `distributed_sort`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `true`，来源为部署 `distributed-sort`。它管理 `ORDER BY` 和没有 `PARTITION BY` 的窗口、行模式所需的全局排序。带 `LIMIT` 的 `ORDER BY` 只保留前几行，不受它影响。

排序键相同的行没有固定次序，开启或关闭都可能改变它们的先后。需要稳定结果时，在 `ORDER BY` 末尾加上能区分各行的列。用 `EXPLAIN` 查看计划，开启时排序带有 `scope=Lane`，上面还有一步 `MergeLanes`。

`SET SESSION distributed_sort = false` · `RESET SESSION distributed_sort`

### `execution_policy`

<!-- doc:session 系统 -->

`varchar`，取值区分大小写。公开基准为 `phased`，来源为部署 `query.execution-policy`。决定一条查询的各个扫描什么时候开始分派数据。

| 取值 | 行为 |
| --- | --- |
| `phased` | 连接的构建侧扫描分派完全部数据后，才开始分派探测侧。构建侧的数据较少占住探测侧的队列和内存 |
| `all-at-once` | 所有扫描同时开始分派 |

两种取值的结果相同，动态过滤的等待也照常进行。其他文本可以设置，下一条需要执行的查询才报 `No execution policy <取值>`。

从 [EXPLAIN ANALYZE](../sql-statements/explain-analyze.md#扫描等了什么) 的 `builds` 可以看到探测侧因此等了多久。等得久而构建侧很大时，用同一查询对照 `all-at-once`。

`SET SESSION execution_policy = 'all-at-once'` · `RESET SESSION execution_policy`

### `query_max_planning_time`

<!-- doc:session 系统 -->

`varchar`，非负时长文本。公开基准为 `10.00m`，来源为部署 `query.max-planning-time`。限制每一段规划的时间，从名称解析和权限检查完成后开始，到计划或 EXPLAIN 文本生成为止，包括等待元数据和统计信息。排队、解析和执行的时间不计入。CTAS、物化视图刷新和 OPTIMIZE 一条语句有多段规划，每段单独计时。到期后语句报 `EXCEEDED_TIME_LIMIT`，消息中带有本次限制，例如 `Query exceeded the maximum planning time limit of 30.00s`。规划很慢的语句先用 EXPLAIN 单独试，再决定简化 SQL 还是调高限制。

`SET SESSION query_max_planning_time = '30s'` · `RESET SESSION query_max_planning_time`

### `required_workers_count`

<!-- doc:session 系统 -->

`integer`，正整数。公开基准为 `1`，来源为部署 `query-manager.required-workers`。需要 BE 的语句在开始规划前，至少要有这么多台合格的 BE。只读系统表和不读表的语句最多等 1 台。普通 EXPLAIN、DDL 和只改元数据的 DELETE 不等待。设得比集群台数大时，语句会等满最长等待后报 `GENERIC_INSUFFICIENT_RESOURCES`。

`SET SESSION required_workers_count = 3` · `RESET SESSION required_workers_count`

### `required_workers_max_wait_time`

<!-- doc:session 系统 -->

`varchar`，非负时长文本。公开基准为 `5.00m`，来源为部署 `query-manager.required-workers-max-wait`。限制一条语句等待 BE 的时间，一条语句最多等一次。等待不计入规划时间，但计入 `query_max_run_time`。设为 `0s` 时台数不足立即报错，消息会写明等了多久、要求几台、当时有几台。

`SET SESSION required_workers_max_wait_time = '30s'` · `RESET SESSION required_workers_max_wait_time`

### `query_max_run_time`

<!-- doc:session 系统 -->

`varchar`，非负时长文本。公开基准为 `100.00d`，来源为部署 `query.max-run-time`。限制整条语句从排队到结束的总时间。`0s` 可以设置，但不会为下一句留下正常执行时间。

`SET SESSION query_max_run_time = '10m'` · `RESET SESSION query_max_run_time`

### `query_priority`

<!-- doc:session 系统 -->

`integer`，内置默认值为 `1`。可以通过 `SET SESSION`、`X-Trino-Session` 或顶层查询的 `WITH SESSION` 设置。请求头中的非法整数和 SQL 中超出 INTEGER 范围的值均返回 `INVALID_SESSION_PROPERTY`（14）。

顶层查询的会话属性在申请名额前一起生效。任何一项求值或授权失败，整条语句都不会排队。`EXECUTE` 和 `EXECUTE IMMEDIATE` 使用目标查询的覆盖值。`EXPLAIN` 和 `EXPLAIN ANALYZE` 按外层会话排队。

默认组按先到先服务（FIFO）调度。调高优先级不会插队。能立即运行时允许零和负数。需要等待时，队列已满会返回 `QUERY_QUEUE_FULL`（131074）。还有等待位时，非正值返回 `GENERIC_INTERNAL_ERROR`（65536），消息为 `Query priority must be positive`。

`SET SESSION query_priority = 3` · `WITH SESSION query_priority = 7 SELECT 1` · `RESET SESSION query_priority`

提交时还可用 `X-Trino-Resource-Estimate` 提供独立的 `EXECUTION_TIME`、`CPU_TIME` 和 `PEAK_MEMORY`，例如 `CPU_TIME=1s,PEAK_MEMORY=1GB`。时间换算为毫秒，内存换算为字节。完全同名时取最后一个已解码值。大小写不同的同一资源须换算后相等，例如 `CPU_TIME=1s,cpu_time=1000ms`。编码错误、名称未知、值无效、值冲突或换算结果超出有符号 64 位整数范围都会在登记查询前返回 HTTP 400。默认组不按估计值排序。[文件资源组](../administration/resources.md#启用文件资源组)可按估计值选组，排队后的顺序取决于各级调度策略。

### `novarocks_explain_detail`

<!-- doc:session 系统 -->

`varchar`，NORMAL、VERBOSE、CONTRACT、LOGICAL、LOGICAL_VERBOSE。公开基准为 `NORMAL`，来源为内置。控制 EXPLAIN 的详细程度，分别用于默认、详细、契约或相应逻辑计划展示。前三种都显示每个节点的[估算行](../sql-statements/explain.md#估算行)。保留同一 SQL 的两次输出比较。

`SET SESSION novarocks_explain_detail = 'VERBOSE'` · `RESET SESSION novarocks_explain_detail`

### `novarocks_sql_mode`

<!-- doc:session 系统 -->

`varchar`，逗号分隔的模式名或十进制位值。公开基准为 `32`，来源为内置。当前处理 ONLY_FULL_GROUP_BY 和 ERROR_IF_OVERFLOW。32 对应前者。再次赋值会整体替换，能保存其他文本不代表开启其他语义。核对分组表达式和定点溢出处理。

`SET SESSION novarocks_sql_mode = 'ONLY_FULL_GROUP_BY'` · `RESET SESSION novarocks_sql_mode`

### `task_concurrency`

<!-- doc:session 系统 -->

`integer`，显式值为 1 到 1073741824 中的 2 的幂。SHOW SESSION 只展示 FE 显式配置的默认值，未配置时留空。显式设置会把计算宽度请求发送给 Worker，即使它和展示默认值相同。RESET 后各 Worker 恢复使用自己的[部署设置](runtime-keys.md#taskconcurrency)或自动值。计划可能要求单路。

`SET SESSION task_concurrency = 4` · `RESET SESSION task_concurrency`

### `max_drivers_per_task`

<!-- doc:session 系统 -->

`integer`，1 到 2147483647，默认留空。会话值只能收紧 BE 的 Task 扫描上限。设为 8 而某 BE 上限为 4 时，SHOW SESSION 显示 8，该 BE 实际最多同时处理 4 份 Split。设为 1 可以保留多路 Probe 和写入，只限制同一 Task 的普通扫描。核对[实际宽度和峰值](../performance/profile.md#扫描与计算并行度)。

`SET SESSION max_drivers_per_task = 1` · `RESET SESSION max_drivers_per_task`

## 连接顺序与代价

### `rewrite_filtering_semi_join_to_inner_join`

<!-- doc:session 系统 -->

`boolean`，默认值来自 FE 的 [过滤改写设置](#optimizerrewrite-filtering-semi-join-to-inner-join)。开启时，独立 IN 直接筛选行可以使用普通等号。关闭后，两个非空值按完整值的身份比较。两种设置都不会让顶层 NULL 通过正向过滤。投影取值、NOT IN 和相关查询的语义见[谓词](../sql-language/predicates.md)。

下面两句在默认配置下分别返回 0 和 1。第二句的覆盖只对这一条语句生效。

```sql
SELECT count(*) FROM (VALUES nan()) t(x) WHERE x IN (VALUES nan());
WITH SESSION rewrite_filtering_semi_join_to_inner_join = false
SELECT count(*) FROM (VALUES nan()) t(x) WHERE x IN (VALUES nan());
```

### `join_distribution_type`

<!-- doc:session 系统 -->

`varchar`，取值不区分大小写。默认值来自 FE 的 [`join-distribution-type`](#join-distribution-type)。在普通等值连接上，可用以下三种策略。

| 取值 | 规划行为 |
| --- | --- |
| `AUTOMATIC` | 先按[单份大小上限](#join_max_broadcast_table_size)判断构建侧能否广播，再比较可用方案的代价。 |
| `PARTITIONED` | 按连接键分区。已有分区满足要求时可直接复用。 |
| `BROADCAST` | 将构建侧复制到各接收端，跳过自动广播的大小和统计要求。 |

策略不固定连接顺序，也不能改变连接本身支持的分布。全外连接不能广播。`NULL AWARE LEFT ANTI` 和 `NULL AWARE LEFT MARK` 可以按等值相关键分区。同一相关键的所有候选，包括成员值为 NULL 的行，都到达同一个接收端。没有可用的相关键时，每个接收端必须看到完整的构建侧，规划器只能选择广播或单点。

`SET SESSION join_distribution_type = 'PARTITIONED'` · `RESET SESSION join_distribution_type`

要对照同一查询的分区与广播计划，参见[连接键热点示例](../performance/skew.md)。计划中的 `HASH JOIN (BROADCAST` 和 `HASH JOIN (PARTITIONED` 就是选中的分布方式。

### `join_max_broadcast_table_size`

<!-- doc:session 系统 -->

`varchar`，带单位的非负数据量，默认值来自 FE 的 [`join-max-broadcast-table-size`](#join-max-broadcast-table-size)。自动选择时，优化器按有统计依据的行数乘以实际输出列的估算行宽，计算单份构建输入的大小。缺少行数依据或大小超过上限时，该方向不能自动广播。等于上限时仍可参与比较。`0B` 排除正大小的可选自动广播。

`SET SESSION join_max_broadcast_table_size = '32MB'` · `RESET SESSION join_max_broadcast_table_size`

把构建侧交换节点 `Estimates` 括号里的输出字节数与上限对照。行数为 `?` 时不能自动广播。连接等节点的行数可能来自推测，这时即使显示的大小低于上限，也可能不满足统计要求。该上限不计副本数和哈希表开销，也不改变执行时的内存限制。压缩率很高的字符串列可能被低估，遇到这种情况可以对该查询指定 `PARTITIONED`。

### `cost_estimation_worker_count`

`integer`，最小值为 1。这个隐藏属性不在 `SHOW SESSION` 中列出。未设置时，优化器按本次查询准入时的实际 BE 数量计价。要观察更多副本对计划的影响，可执行 `SET SESSION cost_estimation_worker_count = 16`，对照广播交换节点 `Estimates` 中的 `network`，它等于单份大小乘以这个数。随后执行 `RESET SESSION cost_estimation_worker_count`。该设置只影响代价估算，不改变单份大小上限或实际调度的节点。

### `optimizer.rewrite-filtering-semi-join-to-inner-join`

<!-- doc:config config.properties -->

在 FE 的 `config.properties` 中设置 [过滤改写会话属性](#rewrite_filtering_semi_join_to_inner_join) 的默认值，取 `true` 或 `false`，默认 `true`。重启 FE 后可用 `SHOW SESSION LIKE 'rewrite_filtering_semi_join_to_inner_join'` 查看默认值和当前值。

### `join-distribution-type`

<!-- doc:config config.properties -->

在 FE 的 `config.properties` 中设置 [`join_distribution_type`](#join_distribution_type) 的默认值。默认 `AUTOMATIC`，也可配置为 `BROADCAST` 或 `PARTITIONED`。例如，配置 `join-distribution-type=PARTITIONED` 并重启 FE 后，在新连接中执行 `SHOW SESSION LIKE 'join_distribution_type'`，确认 Default 为 `PARTITIONED`。

### `join-max-broadcast-table-size`

<!-- doc:config config.properties -->

在 FE 的 `config.properties` 中设置 [`join_max_broadcast_table_size`](#join_max_broadcast_table_size) 的默认值。默认 `100MB`，即 104,857,600 字节。例如，配置 `join-max-broadcast-table-size=32MB` 并重启 FE 后，若会话覆盖了上限，执行 `RESET SESSION join_max_broadcast_table_size` 会恢复到 `32MB`。

### `join_reordering_strategy`

<!-- doc:session 系统 -->

`varchar`，不区分大小写。默认 `AUTOMATIC`，来源为部署。决定优化器能在多大程度上改变 FROM 中内连接的书写顺序。

| 取值 | 行为 |
| --- | --- |
| `NONE` | 保持书写顺序。 |
| `ELIMINATE_CROSS_JOINS` | 只消除可以避免的笛卡尔积，其余保持书写顺序。 |
| `AUTOMATIC` | 先消除可以避免的笛卡尔积，再按代价从全部可用顺序中选择。 |

这项设置不决定哪一侧作构建输入。外连接、半连接和聚合两侧的连接分别重排。视图、派生表和只引用一次的 CTE 中的内连接，会与外面的连接一起重排。参与连接的某张表缺少行数统计时，含有它的连接保持原有顺序，不含它的下层连接仍可重排。

重排后，视图里的计算可能在连接之前执行。例如视图输出 `100 / weight`，原来会被连接淘汰的一行如果 `weight` 为 0，查询可能报除零错误。遇到时可以选用下面任一种办法：

- 用 `TRY` 或 `TRY_CAST` 包住可能失败的计算。
- 在视图里先过滤坏数据，如 `WHERE weight <> 0`。条件只用同一张表的列，并且自身不会报错。
- 对这条查询设置 `join_reordering_strategy = 'NONE'`。

`SET SESSION join_reordering_strategy = 'NONE'` · `RESET SESSION join_reordering_strategy`

### `max_reordered_joins`

<!-- doc:session 系统 -->

`integer`，2 到 62。默认 `8`，来源为部署。限定一次重排最多包含多少个连接，8 个连接即 9 张表。更大的查询照常执行，分段重排，跨段的顺序不会尝试。调大后规划时间可能快速增长，事实表连接很多维表，或者许多表用同一个键相连时尤其明显。只在 `AUTOMATIC` 下生效，不限制笛卡尔积的消除。

`SET SESSION max_reordered_joins = 10` · `RESET SESSION max_reordered_joins`

### `optimizer.join-reordering-strategy`

<!-- doc:config config.properties -->

在 FE 的 `config.properties` 中设置 [`join_reordering_strategy`](#join_reordering_strategy) 的默认值。默认 `AUTOMATIC`，也可配置为 `ELIMINATE_CROSS_JOINS` 或 `NONE`。修改后重启 FE。

### `optimizer.max-reordered-joins`

<!-- doc:config config.properties -->

在 FE 的 `config.properties` 中设置 [`max_reordered_joins`](#max_reordered_joins) 的默认值。默认 `8`，可取 2 到 62 的整数。修改后重启 FE。

### `novarocks_disable_optimizer_rules`

<!-- doc:session 系统 -->

`varchar`，逗号分隔的规则名，空字符串不禁用。公开基准为 `空字符串`，来源为内置。逐条排除规则以定位计划变化。名称能写入不证明规则实际存在或命中。先留原计划并在实验后立即重置。`ChooseHashJoinBuildSide` 控制半连接、反连接和左右外连接能否改用保留侧建哈希表，禁用后只用默认的一侧。

`SET SESSION novarocks_disable_optimizer_rules = 'FoldConstant'` · `RESET SESSION novarocks_disable_optimizer_rules`

## 改写和谓词

### `novarocks_enable_cbo_table_prune`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `false`，来源为内置。控制基于代价的表裁剪。只有能证明结果等价的候选才可能省掉输入，检查扫描表和最终行。

`SET SESSION novarocks_enable_cbo_table_prune = true` · `RESET SESSION novarocks_enable_cbo_table_prune`

### `novarocks_enable_common_subexpr_reuse`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `true`，来源为内置。允许复用公共子表达式。用包含重复计算的查询检查投影表达式及实际计算开销。

`SET SESSION novarocks_enable_common_subexpr_reuse = false` · `RESET SESSION novarocks_enable_common_subexpr_reuse`

### `novarocks_enable_connector_static_predicate_pushdown`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `true`，来源为内置。允许向 Connector 提供静态谓词。核对计划里的扫描约束和剩余过滤，部分下推仍需要行级复核。

`SET SESSION novarocks_enable_connector_static_predicate_pushdown = false` · `RESET SESSION novarocks_enable_connector_static_predicate_pushdown`

### `novarocks_enable_eliminate_agg`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `false`，来源为内置。允许消除可证明冗余的聚合。对比聚合节点和重复行结果，不能据此跳过任意 GROUP BY。

`SET SESSION novarocks_enable_eliminate_agg = true` · `RESET SESSION novarocks_enable_eliminate_agg`

### `novarocks_enable_global_runtime_filter_cross_exchange`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `true`，来源为内置。允许在交换两端放置全局运行时过滤。需先启用动态过滤，检查构建端与探测端的通道。

`SET SESSION novarocks_enable_global_runtime_filter_cross_exchange = false` · `RESET SESSION novarocks_enable_global_runtime_filter_cross_exchange`

### `novarocks_enable_materialized_view_rewrite`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `true`，来源为内置。允许透明物化视图改写。检查基表查询的实际计划与源数据状态，不会替代刷新命令。

`SET SESSION novarocks_enable_materialized_view_rewrite = false` · `RESET SESSION novarocks_enable_materialized_view_rewrite`

### `novarocks_enable_query_rewrite_table_prune`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `false`，来源为内置。在查询改写阶段考虑裁剪不需要的表。用相同的投影和关联条件比较输入关系。

`SET SESSION novarocks_enable_query_rewrite_table_prune = true` · `RESET SESSION novarocks_enable_query_rewrite_table_prune`

### `novarocks_enable_table_prune_on_update`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `false`，来源为内置。针对 UPDATE 规划中的表裁剪。先在独占 V3 表上比较计划与更新前后行集。

`SET SESSION novarocks_enable_table_prune_on_update = true` · `RESET SESSION novarocks_enable_table_prune_on_update`

### `novarocks_enable_ukfk_opt`

<!-- doc:session 系统 -->

`boolean`，true 或 false。公开基准为 `false`，来源为内置。允许利用唯一键和外键相关事实做优化。需有可用约束，不能靠开关声明数据唯一。

`SET SESSION novarocks_enable_ukfk_opt = true` · `RESET SESSION novarocks_enable_ukfk_opt`

## 过滤预算

### `novarocks_global_runtime_filter_build_max_size`

<!-- doc:session 系统 -->

`bigint`，非负字节数。公开基准为 `67108864`，来源为内置。过滤器构建输入的最大规模条件。结合估算量和实际计划检查，另查最小规模。

`SET SESSION novarocks_global_runtime_filter_build_max_size = 33554432` · `RESET SESSION novarocks_global_runtime_filter_build_max_size`

### `novarocks_global_runtime_filter_build_min_size`

<!-- doc:session 系统 -->

`bigint`，非负字节数。公开基准为 `131072`，来源为内置。过滤器构建输入的最小规模条件。与上限共同决定候选是否合适。

`SET SESSION novarocks_global_runtime_filter_build_min_size = 65536` · `RESET SESSION novarocks_global_runtime_filter_build_min_size`

### `novarocks_global_runtime_filter_probe_min_selectivity`

<!-- doc:session 系统 -->

`double`，双精度数。公开基准为 `0.5`，来源为内置。探测端的最小选择性条件。实际比较应按比例解释，SET 接受超出 0 到 1 的数值也不证明这种估算有意义。

`SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.4e0` · `RESET SESSION novarocks_global_runtime_filter_probe_min_selectivity`

### `novarocks_global_runtime_filter_probe_min_size`

<!-- doc:session 系统 -->

`bigint`，非负字节数。公开基准为 `102400`，来源为内置。探测端最小规模条件。核对探测侧大小、过滤通道和实际读取。

`SET SESSION novarocks_global_runtime_filter_probe_min_size = 51200` · `RESET SESSION novarocks_global_runtime_filter_probe_min_size`

## Iceberg 目录属性

### `expire_snapshots_min_retention`

<!-- doc:session Iceberg -->

`varchar`，非负时长文本。公开基准为 `7.00d`，来源为部署 `iceberg.expire-snapshots.min-retention。到期快照清理的最低保留期。谨慎提高下限后验证更短的过程参数被拒绝。过程省略参数仍有自己的缺省值。

`SET SESSION lake.expire_snapshots_min_retention = '14d'` · `RESET SESSION lake.expire_snapshots_min_retention`

### `remove_orphan_files_min_retention`

<!-- doc:session Iceberg -->

`varchar`，非负时长文本。公开基准为 `7.00d`，来源为部署 `iceberg.remove-orphan-files.min-retention。孤儿文件清理的最低保留期。不要为了通过检查降低保留期，先核对长写入与共享路径。

`SET SESSION lake.remove_orphan_files_min_retention = '14d'` · `RESET SESSION lake.remove_orphan_files_min_retention`

### `dynamic_filtering_wait_timeout`

<!-- doc:session Iceberg | Hive -->

`varchar`，填带单位的非负时长。控制本目录的扫描在分派首批数据前最多等多久。重置后沿用目录配置。

- Iceberg 的默认值来自 [`iceberg.dynamic-filtering.wait-timeout`](connector-keys.md#icebergdynamic-filteringwait-timeout)，未配置时为 `1.00s`。
- Hive 的默认值来自 [`hive.dynamic-filtering.wait-timeout`](connector-keys.md#hivedynamic-filteringwait-timeout)，未配置时为 `0.00m`。默认立即枚举，文件开读前仍会检查新到的条件。

构建侧完成得稍晚、而过滤能跳过大量文件时，可以调大。查询很短、等待占了大部分耗时时，设为 `0s`。实际等了多久看 [EXPLAIN ANALYZE](../sql-statements/explain-analyze.md#扫描等了什么) 的 `dynamicFilters`。

`SET SESSION lake.dynamic_filtering_wait_timeout = '5s'` · `RESET SESSION lake.dynamic_filtering_wait_timeout`

### `incremental_refresh_enabled`

<!-- doc:session Iceberg -->

`boolean`，true 或 false。公开基准为 `true`，来源为部署 `iceberg.incremental-refresh-enabled`。关闭后，即使输入未变，REFRESH 也从当前输入全量重算。打开时能否增量还取决于定义、快照和既有状态。

`SET SESSION lake.incremental_refresh_enabled = false` · `RESET SESSION lake.incremental_refresh_enabled`

### `max_partitions_per_writer`

<!-- doc:session Iceberg -->

`integer`，正整数，不能超过当前目录允许的最大值。公开基准为 `100`，来源为部署 `iceberg.max-partitions-per-writer。限制每个写入器打开的分区数。默认目录允许 1 到 100。跨分区写入遇限时先核对分区基数。

`SET SESSION lake.max_partitions_per_writer = 64` · `RESET SESSION lake.max_partitions_per_writer`

### `statistics_enabled`

<!-- doc:session Iceberg | Hive -->

`boolean`，默认 `true`。Iceberg 和 Hive 分别沿用 `iceberg.table-statistics-enabled` 和 `hive.table-statistics-enabled`。关闭后规划器跳过该目录的表统计和已缓存统计。对象解析和授权照常执行。Iceberg 的 `SHOW STATS` 保留可见列和汇总行，统计字段为 NULL。Hive 仍按扫描条件选择分区。

`SET SESSION lake.statistics_enabled = false` · `RESET SESSION lake.statistics_enabled`

### `collect_extended_statistics_on_write`

<!-- doc:session Iceberg -->

`boolean`，公开基准为 `true`，目录配置为 `iceberg.extended-statistics.collect-on-write`。新建表、无快照或已知记录数为零时，写入会收集所有合格列的不同值数。其他追加只更新已有统计的列。缺少记录数时按后一条规则处理。新增列可以先用 [ANALYZE](../sql-statements/analyze.md) 测量。关闭时已有统计仍可读取。最终位置为 S3 Tables 表桶根的表不随写收集统计。

`SET SESSION lake.collect_extended_statistics_on_write = false` · `RESET SESSION lake.collect_extended_statistics_on_write`

### `parquet_max_read_block_row_count`

<!-- doc:session Iceberg | Hive -->

`integer`，128 至 65536 行。公开基准为 `8192`，来源为部署 `parquet.max-read-block-row-count`。控制 Parquet 单次读取块的行数。对宽表同时观察读取大小和内存。

`SET SESSION lake.parquet_max_read_block_row_count = 4096` · `RESET SESSION lake.parquet_max_read_block_row_count`

### `parquet_max_read_block_size`

<!-- doc:session Iceberg | Hive -->

`varchar`，非负数据量文本。公开基准为 `16MB`，来源为部署 `parquet.max-read-block-size`。指定 Parquet 读取块大小。0B 能被记录，正常读数据使用正大小，配合行数限制观察。

`SET SESSION lake.parquet_max_read_block_size = '8MB'` · `RESET SESSION lake.parquet_max_read_block_size`

### `parquet_use_column_index`

<!-- doc:session Iceberg | Hive -->

`boolean`，true 或 false。Hive 默认沿用目录的 `parquet.use-column-index`，未指定时为 `true`。Iceberg 默认由执行节点决定，SHOW SESSION 的 Default 为空时仍可能启用。检查文件有无列索引和可利用的谓词。

`SET SESSION lake.parquet_use_column_index = false` · `RESET SESSION lake.parquet_use_column_index`

## 受限取值

### `resource_overcommit`

<!-- doc:session 系统 -->

`boolean`，只允许 false。公开基准为 `false`，来源为内置。true 返回 NOT_SUPPORTED，不能靠此项要求资源超额分配。改查部署中的查询和节点内存上限。

`SET SESSION resource_overcommit = false` · `RESET SESSION resource_overcommit`

### `spooling_enabled`

<!-- doc:session 系统 -->

`boolean`，只允许 false。公开基准为 `false`，来源为内置。true 返回 NOT_SUPPORTED。客户端继续按 Trino 结果页的 nextUri 消费。

`SET SESSION spooling_enabled = false` · `RESET SESSION spooling_enabled`

### `max_split_size`

`varchar`，默认取自 [`hive.max-split-size`](connector-keys.md#hivemax-split-size)。指定正的数据大小作为权重计算的分母。该属性隐藏，仍可在会话中设置。

`SET SESSION shop.max_split_size = '32MB'` · `RESET SESSION shop.max_split_size`

### `parquet_max_split_size`

`varchar`，默认取自 [`hive.parquet.max-split-size`](connector-keys.md#hiveparquetmax-split-size)。指定正的数据大小来调整可拆 Parquet 文件的分段。该属性隐藏，仍可在会话中设置。

`SET SESSION shop.parquet_max_split_size = '64MB'` · `RESET SESSION shop.parquet_max_split_size`

### `size_based_split_weights_enabled`

<!-- doc:session Hive -->

`boolean`，默认取自 [`hive.size-based-split-weights-enabled`](connector-keys.md#hivesize-based-split-weights-enabled)。设为 `false` 后按相同权重分配各段。

`SET SESSION shop.size_based_split_weights_enabled = false` · `RESET SESSION shop.size_based_split_weights_enabled`

### `minimum_assigned_split_weight`

<!-- doc:session Hive -->

`double`，默认取自 [`hive.minimum-assigned-split-weight`](connector-keys.md#hiveminimum-assigned-split-weight)。按大小计算时生效，取值须大于 0 且不超过 1。

`SET SESSION shop.minimum_assigned_split_weight = 0.1` · `RESET SESSION shop.minimum_assigned_split_weight`

### `ignore_absent_partitions`

<!-- doc:session Hive -->

`boolean`，默认取自 [`hive.ignore-absent-partitions`](connector-keys.md#hiveignore-absent-partitions)。设为 `true` 后，普通目录筛选结果为空时跳过额外的目录存在性检查。清单中引用的文件仍须存在。

`SET SESSION shop.ignore_absent_partitions = true` · `RESET SESSION shop.ignore_absent_partitions`

### `query_partition_filter_required`

<!-- doc:session Iceberg | Hive -->

Hive 从 [`hive.query-partition-filter-required`](connector-keys.md#hivequery-partition-filter-required) 取得默认值。用 `SET SESSION shop.query_partition_filter_required = true` 要求 shop 的分区表查询至少过滤一个分区列。

`boolean`，公开基准为 `false`，来源为部署 `iceberg.query-partition-filter-required`。启用后逐次检查[分区表扫描](../connectors/iceberg/partitioning.md#要求分区过滤)。

`SET SESSION lake.query_partition_filter_required = true` · `RESET SESSION lake.query_partition_filter_required`

### `query_partition_filter_required_schemas`

<!-- doc:session Iceberg | Hive -->

Hive 的名单由 [`hive.query-partition-filter-required-schemas`](connector-keys.md#hivequery-partition-filter-required-schemas) 设置。例如 `SET SESSION shop.query_partition_filter_required_schemas = ARRAY['sales']`。两个连接器分别按自己的目录设置检查。

`array(varchar)`，公开基准为 `[]`，来源为部署 `iceberg.query-partition-filter-required-schemas`。开启过滤要求时，空数组覆盖所有 Schema。非空数组只约束列出的 Schema。名称转为小写，不能含空字符串或 NULL。

`SET SESSION lake.query_partition_filter_required_schemas = ARRAY['sales']` · `RESET SESSION lake.query_partition_filter_required_schemas`

## 同一个用户的不同连接

```sql
SHOW SESSION LIKE 'lake.incremental_refresh_enabled';
SET SESSION lake.incremental_refresh_enabled = false;
SHOW SESSION LIKE 'lake.incremental_refresh_enabled';
SELECT count(*) FROM system.runtime.nodes;
RESET SESSION lake.incremental_refresh_enabled;
SHOW SESSION LIKE 'lake.incremental_refresh_enabled';
```

前提是当前连接可见 lake。另开一个连接检查第一项 SHOW，部署默认 true 时，原连接的临时 false 不会传给新连接。节点查询只确认这期间能正常发 SQL。需要判断刷新是否发生时按[物化视图](../connectors/iceberg/materialized-views.md)准备数据，执行 REFRESH 并核对行数和结果。

[完整索引](session.md)保留所有公开的无执行效果与不支持项。前者仍会校验输入，例如 initial_splits_per_node。后者不能用于开启功能，例如 `SET SESSION spill_enabled=true` 会报 NOT_SUPPORTED。迁移时先删去不适用的覆盖，查当前版本明确有效的属性。

### `sorted_writing_enabled`

<!-- doc:session Iceberg -->

`boolean`，公开基准为 `true`，来源为部署 `iceberg.sorted-writing-enabled`。关闭后，新数据文件按无序写出，表上的 [`sorted_by`](../connectors/iceberg/table-properties.md#sorted_by) 定义保持不变。

`SET SESSION lake.sorted_writing_enabled = false` · `RESET SESSION lake.sorted_writing_enabled`

## Hive 目录

### `projection_pushdown_enabled`

<!-- doc:session Hive -->

默认沿用 `hive.projection-pushdown-enabled`，未配置时为 `true`。用 `SET SESSION shop.projection_pushdown_enabled = false` 可对照整列读取结果。用 `RESET SESSION shop.projection_pushdown_enabled` 恢复 shop 的部署值。参见[嵌套字段](catalogs.md#读取嵌套字段)。

### `partition_statistics_sample_size`

<!-- doc:session Hive -->

`integer`，至少为 `1`。默认沿用 `hive.partition-statistics-sample-size`，未配置时为 `100`。例如 `SET SESSION shop.partition_statistics_sample_size = 2` 让每次扫描最多用两个已选分区估算。尚未完成分区选择时不抽取前缀样本。

### `ignore_corrupted_statistics`

<!-- doc:session Hive -->

`boolean`，默认沿用 `hive.ignore-corrupted-statistics`，未配置时为 `false`。开启后遇到 `HIVE_CORRUPTED_COLUMN_STATISTICS` 时以未知估计继续规划。不会忽略文件损坏或 HMS 服务错误。

### `parquet_ignore_statistics`

<!-- doc:session Hive -->

`boolean`，默认 `false`。检查文件统计是否影响读取时可临时开启，查询仍执行原过滤。 目录可用 `parquet.ignore-statistics` 指定默认值。

### `parquet_use_bloom_filter`

<!-- doc:session Hive -->

`boolean`，默认 `true`。允许用 Bloom 过滤器排除行组。留在候选集中的行仍需判断。 目录可用 `parquet.use-bloom-filter` 指定默认值。

### `parquet_small_file_threshold`

<!-- doc:session Hive -->

`varchar`，填带单位的数据量，最大 `15MB`。默认 `3MB`。例如 `SET SESSION shop.parquet_small_file_threshold = '0B'` 可观察分段读取。 目录可用 `parquet.small-file-threshold` 指定默认值。

### `parquet_use_column_names`

<!-- doc:session Hive -->

默认沿用目录的 `hive.parquet.use-column-names`，未配置时为 `true`。`SET SESSION shop.parquet_use_column_names = false` 会让 shop 按顶层位置读 Parquet，文件列顺序改变时可能取到另一列。`RESET SESSION shop.parquet_use_column_names` 恢复目录设置。

### `timestamp_precision`

<!-- doc:session Hive -->

用 `SET SESSION shop.timestamp_precision = 'MICROSECONDS'` 可把 shop 的普通时间戳列展示为 `timestamp(6)`。默认 `MILLISECONDS` 对应 `timestamp(3)`，`NANOSECONDS` 对应 `timestamp(9)`。语句的 `WITH SESSION` 可以覆盖本次请求，`RESET SESSION shop.timestamp_precision` 将后续请求恢复到 shop 的部署值。时间戳分区键始终为 `timestamp(3)`。
