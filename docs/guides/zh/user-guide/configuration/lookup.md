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

# 从参数名找到配置文件和生效范围

[配置入口](README.md) · [部署支持矩阵](config-support.md) · [会话属性](session.md) · [角色目录](roles.md)

## 先判断改动针对谁

只想在一个连接里比较两次查询时，从 `SHOW SESSION` 开始。在配置文件里改变部署默认值时，先找键对应的文件，再对每个受影响的角色做预检。不要在两处之间机械地替换连字符和下划线。

| 目的 | 部署位置 | 当前连接 |
|---|---|---|
| 允许放置动态过滤器 | FE 的 `config.properties` 中 `enable-dynamic-filtering` | `enable_dynamic_filtering` |
| 递归展开深度 | `max-recursion-depth` | `max_recursion_depth` |
| 整条语句允许的运行时间，含排队 | `query.max-run-time` | `query_max_run_time` |
| 一段规划允许的时间 | `query.max-planning-time` | `query_max_planning_time` |
| 规划前要求的 BE 台数 | `query-manager.required-workers` | `required_workers_count` |
| 等待 BE 的最长时间 | `query-manager.required-workers-max-wait` | `required_workers_max_wait_time` |
| Iceberg 增量刷新 | `catalog/lake.properties` 中 `iceberg.incremental-refresh-enabled` | `lake.incremental_refresh_enabled` |
| 每个写入器可处理的分区数 | `iceberg.max-partitions-per-writer` | `lake.max_partitions_per_writer` |
| Parquet 读取批次行数、大小和页索引 | `parquet.max-read-block-row-count`、`parquet.max-read-block-size`、`parquet.use-column-index` | `lake.parquet_max_read_block_row_count`、`lake.parquet_max_read_block_size`、`lake.parquet_use_column_index` |
| Iceberg 物化视图刷新后过期 | `iceberg.materialized-views.refresh-snapshot-retention-period`、`iceberg.materialized-views.refresh-max-snapshots-to-expire` | 无 |
| 维护最小保留期 | `iceberg.expire-snapshots.min-retention`、`iceberg.remove-orphan-files.min-retention` | `lake.expire_snapshots_min_retention`、`lake.remove_orphan_files_min_retention` |

表中的 lake 换成实际 Catalog 名。会话值只对携带它的请求生效。调整维护保留期前要检查正在写入的文件、其他引擎和历史查询，详见[维护](../connectors/iceberg/maintenance.md)。

## 读懂部署矩阵

在[完整矩阵](config-support.md)搜索完整键名。`File` 是相对角色配置目录的文件，`Roles` 是解析该键的角色。`Component` 指实现组件。`Impact` 和 `Recovery or description` 帮助判断移除或迁移时的影响。

| Status | 怎样操作 |
|---|---|
| `required` | 选用对应组件或模式时必须提供。例如 HMS 的 metastore 地址只与该模式有关 |
| `supported` | 有声明，还需核对允许值、依赖项和启用条件。某些布尔键只接受关闭状态 |
| `mapped` | 配置经过映射。例如 `iceberg.rest-catalog.warehouse` 用于 REST 初始仓库选择 |
| `accepted-no-effect` | 可接受但没有对应执行效果。`node-scheduler.include-coordinator` 不能让 FE 变成 BE，`tracing.enabled` 也不能据此证明已采集链路 |
| `resource-protection (delete if unavailable)` | 先检查相应资源保护能否建立，评估移除后失去的限制。不要为了通过启动检查直接删除内存保护 |
| `unsupported (delete explicit key)` | 该显式键不受支持。即使值写为 false 也可能被拒绝，先找受支持的替代项或确认不再依赖原功能 |

`fs.hadoop.enabled`、`fs.local.enabled`、`fs.gcs.enabled` 和 `fs.azure.enabled` 均不能设为 true。FE 默认使用[元数据内存缓存](../storage/properties.md#icebergmetadata-cacheenabled)。若为目录开启 `fs.cache.enabled`，请在各角色安装[本地磁盘管理器](../administration/resources.md#文件系统缓存)。`iceberg.security` 的实例策略见[目录授权](connector-keys.md#icebergsecurity)，`hive.metastore.authentication.type` 仅接受 `NONE`。[REST 会话](connector-keys.md#icebergrest-catalogsession)可选 `NONE` 或 `USER`。连接身份与目录访问见[安全边界](../security/README.md)。

## 声明角色和允许设置的角色

索引的角色列来自程序声明。同一键出现在两个角色中，可能只有一个角色能执行它的资源保护。以 [`query.max-memory-per-node`](query-keys.md#querymax-memory-per-node) 为例，复制一套已经能通过预检的 FE 和 BE 目录，在副本的 `config.properties` 分别省略该行和写入 `query.max-memory-per-node=25%`。不要重复声明。保持原环境变量和角色独立的凭据，下面的 `L` 指向启动器，`RUN` 指向有 `fe` 和 `be1` 子目录的副本。

```bash
"$L" run --etc-dir "$RUN/fe" --print-config --format json
"$L" run --etc-dir "$RUN/be1" --print-config --format json
```

| 配置 | FE | BE |
|---|---|---|
| 省略 | prepared | prepared，采用默认比例 |
| 显式 25% | rejected，`diagnostics` 中为 `unfulfilled-protection` | prepared，`origin` 为 explicit，`value.state` 为 effective |

分别运行，预期 FE 的第二次检查退出码为 1。BE 的有效字节数取决于它自己的进程内存上界和池配置。恢复 FE 副本，去掉该行并复检。只有 BE 需要非默认值时才改 BE 的实际配置。预检不会启动服务或发布配置。

## 常用参数按职责查找

| 要处理的问题 | 从这些键或文件开始 |
|---|---|
| 安装身份、监听和公告 | `node.properties` 中的 `node.id`、`node.environment`、`node.bind-ip`、`node.internal-address`。区分主监听端口与 [BE 的 Control、Data 端口](../security/internal-communication.md) |
| 目录和凭据 | 每个角色的 `catalog/*.properties` 保存公共设置，`novarocks/catalog-extensions/*.properties` 保存同名扩展。`iceberg.rest-catalog.prefix` 参与 REST 寻址，`s3.endpoint` 用于对象访问 |
| 日志和认证 | `log.path`、`log.levels-file`、`log.max-size`、`log.max-total-size` 控制位置和保留。`password-authenticator.config-files` 选择认证器，身份映射分别查 `http-server.authentication.insecure.user-mapping` 与 `http-server.authentication.password.user-mapping` 下的 file、pattern |
| HTTPS | `http-server.https.port`、`http-server.https.keystore.path`、`http-server.https.ssl-context.refresh-time`。`http-server.net.max-idle-time` 是连接空闲时限，与 SQL 客户请求间隔分开核对 |
| 资源和传输 | `query.max-memory`、`query.max-total-memory`、`query.max-memory-per-node` 与 `memory.heap-headroom-per-node` 分别有全查询和进程范围。`sink.max-buffer-size`、`exchange.max-buffer-size` 分别涉及发送和接收。详见[资源](../administration/resources.md) |
| 分片的缓存亲和 | FE 通过 [node-scheduler.cache-preferred-hosts-count 和 node-scheduler.optimized-local-scheduling](query-keys.md#分片的缓存亲和) 调整范围偏好。磁盘缓存仍由各目录的 `fs.cache.enabled` 选择 |
| 查询执行 | `novarocks.properties` 的 `novarocks.runtime.` 前缀涵盖运行线程、任务准备、扫描、交换、结果保留与等待。先定位[瓶颈](../performance/README.md)，不要把线程数等同于查询并行度 |

## 做一次只影响当前连接的试验

用新开的 CLI 顺序执行。不要在现有业务连接里覆盖原有的自定义值。

```sql
SHOW SESSION LIKE 'query_max_run_time';
SET SESSION query_max_run_time = '30s';
SHOW SESSION LIKE 'query_max_run_time';
RESET SESSION query_max_run_time;
SHOW SESSION LIKE 'query_max_run_time';
```

核对第二次结果中的 Value 和 Default，最后一次应恢复该连接起始时的默认设置。`RESET` 会移除当前覆盖值，无法还原之前手工设置的另一项覆盖。`query.client.timeout` 约束取页间隔，查询有新的运行时限也要持续取页。

## 发布静态改动

沿用[部署](../deployment/README.md)中的 `L` 和 `RUN`。以下示例假设四个独立的角色目录都已创建，首次试用只有两个目录时相应缩小循环范围。使用与目标进程相同的版本、身份和环境。

```bash
for role in fe be1 be2 be3; do
  "$L" run --etc-dir "$RUN/$role" --print-config --format json |
    jq -e '{outcome, diagnostics} | select(.outcome == "prepared")' || break
done
```

某个角色没有输出时，对它单独运行原命令，去掉 jq 过滤，检查 `diagnostics` 中的文件名、行号、属性和原因。错误位于该属性选中的另一份文件时，`content` 给出文件内的位置：`path` 是 JSON 字段，如 `rules[1].pattern`，不能定位到字段时改用 `line` 和 `column`，`reason` 说明原因。资源组文件的错误另有 `file` 给出文件路径，路径来自敏感引用时省略。预检通过后按[升级与回退](../administration/lifecycle.md)重启，确认预期节点全部符合调度条件，再用当前连接和实际表验证变化。

## 从键名核对配置

### `node.id`

<!-- doc:config node.properties -->

在每个 FE 和 BE 的 `node.properties` 中分别指定稳定的安装标识，例如 `node.id=demo-be1`。同一集群的实例要能区分，重启时继续使用原安装标识。不要把进程 ID 当作安装标识，也不要复制其他实例的整份目录。在上面的预检中核对来源，再在 [workers 列表](../administration/cluster.md)中核对工作节点的身份。节点 ID 是非空文本。缺省时请核对预检报告中的最终身份，部署时显式设置有利于重启后识别同一节点。

原始矩阵将 `config.properties` 中的同名项标为不支持，实际公共配置会合并来源。实测仅在 `config.properties` 设置也能通过，两个文件都设置时采用 `node.properties` 中的值。放到 `novarocks.properties` 会因未声明的角色属性被拒绝。用预检报告的 `file`、`origin` 和有效值确认实际读取的定义，修改后重启并检查节点列表。

### `enable_dynamic_filtering`

<!-- doc:session 系统 -->

布尔属性，公开基准为 `true`，实际默认值来自部署键 `enable-dynamic-filtering`。在专用连接执行 `SET SESSION enable_dynamic_filtering = false`，再查 `SHOW SESSION LIKE 'enable_dynamic_filtering'`。用同一条有选择性的连接查询比较[过滤与扫描指标](../performance/profile.md)，随后执行 `RESET SESSION enable_dynamic_filtering`。启用只允许优化器在适合的计划中使用动态过滤，无法保证任意连接都减少扫描行。

### `task.concurrency` 和 `task_concurrency`

[`task.concurrency`](runtime-keys.md#taskconcurrency) 写在各角色的 `config.properties`。[`task_concurrency`](session-usage.md#task_concurrency) 在当前会话覆盖两端的计算宽度请求。两者都接受 4、拒绝 3。单独调扫描请使用 `max_drivers_per_task`。用[执行统计](../performance/profile.md#扫描与计算并行度)核对每个 Task 实际选择。

### 用错误位置和错误单位检验预检

复制一份练习目录，每次只改一项，运行上方预检后恢复。以下各项都应被拒绝。开始前先在未修改的目录执行一次，确认环境变量和其他文件本来可用。

| 修改 | 预期要查的原因 |
|---|---|
| 在 novarocks.properties 增加 `node.id=bad` | 不是此文件声明的角色属性 |
| 在 BE 的 config.properties 增加 `query.max-concurrent-queries=1` | 选择了不可用的角色 |
| 在 BE 的 config.properties 增加 `sink.max-buffer-size=1ms` | 要求数据量 |
| 将 FE 的 `query.max-queued-queries` 设为 0 | 至少需要一个等待名额 |
| 去掉所有来源的 `node.environment` | 缺少必填环境名 |
| 在 Iceberg 公共文件设置 `fs.hadoop.enabled=true` | 只允许关闭 |
| 在 FE 设置 `query.max-memory-per-node=25%` | 协调节点无法提供 worker 池的保护，移到 BE 后重新核验 |

配置预检覆盖文件与值的检查。运行时才会检查的情况还包括端口实际绑定、线程与栈资源、服务能否访问、BE 能否放置和具体的表读写。对照[角色目录](roles.md)验证一次完整启动和查询。
