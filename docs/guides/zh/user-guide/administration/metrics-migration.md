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

# 部署指标迁移

下表保留更名时的映射。当前版本只对控制和 Root 记录入口活动。普通请求的排队时长与最早等待时间已退役，当前观测方法见[内部通信入口](resources.md#内部通信入口容量与观测)。

每个 `/metrics` 抓取目标公布一个 `novarocks_node_info` gauge，值为 1，`role` 为 `coordinator` 或 `worker`。Prometheus 可使用部署自带的目标标签，也可以用 `job,instance` 关联这个本地角色样本。例如，下式保留两个角色各自从进程观察到的出站 RPC 流数量，并在结果中附上部署角色。

```promql
novarocks_rpc_lane_streams{direction="outgoing",dimension="used"}
  * on(job, instance) group_left(role) novarocks_node_info
```

若抓取配置中的目标键采用其他标签，使用该配置保证每个抓取目标唯一的标签集合。只看当前可放置的 worker 数时，查询协调端的 `novarocks_eligible_workers`。公告已到达但首次拉取尚未核实进程时，登记计入 `novarocks_worker_registrations`。

以下为 119 个旧静态指标族的迁移对照。直方图查询同样替换完整指标名前缀，保留 `_bucket`、`_sum`、`_count` 及原标签。两个旧资格 gauge 指向同一个新样本，旧查询同时相加时改为直接读取 `novarocks_eligible_workers`。

共享控制运行时指标将协调端旧的 class Debug 标签统一为 `lifecycle`、`control`、`ordinary`、`timer`。资源 `credits_held`、`max_step_work`、`*_max_ns` 和 `lock_attempts` 分别改用 `input_credits_held`、`maximum_step_work`、`*_maximum_ns` 和 `blocking_lock_attempts`。旧拒绝原因按 snake_case 表达，如 `ScopeClosed` 改为 `scope_closed`。另一个抓取端已有的对应值保持原拼写。共享 stream 指标按 `lane,direction,dimension` 查询，协调端的原 stream 样本对应 `outgoing,used`。

事件类标签只在原观察者登记或采到事件时出现。按下表注明的来源观察可用性，缺样本表示没有相关测量。

| 旧指标 | 新指标 | 抓取端 | TYPE | 标签 | 单位 | 可用条件 | HELP |
|---|---|---|---|---|---|---|---|
| `novarocks_backend_announce_total` | `novarocks_worker_announce_total` | coordinator | counter | `outcome` | 计数 | 按原观测来源及标签事件 | Cumulative outcomes of worker announcements handled by the coordinator registry. |
| `novarocks_backend_connector_write_debug_faults_total` | `novarocks_connector_write_debug_faults_total` | worker | counter | `kind` | 计数 | 开发控制构建且观测到对应故障入口 | Cumulative debug-only connector write faults that reached their bound attempt. |
| `novarocks_backend_connector_write_root_prepared_set_peak` | `novarocks_connector_write_root_prepared_set_peak` | worker | gauge | `dimension` | 按 `dimension` 区分条目与 bytes | 按原观测来源及标签事件 | Peak prepared write set observed by a root aggregation on this worker. |
| `novarocks_backend_connector_write_writer_aborts_total` | `novarocks_connector_write_writer_aborts_total` | worker | counter | `outcome` | 计数 | 按原观测来源及标签事件 | Cumulative completed connector writer abort calls on this worker, by outcome. |
| `novarocks_backend_connector_write_writer_opens_total` | `novarocks_connector_write_writer_opens_total` | worker | counter | `outcome` | 计数 | 按原观测来源及标签事件 | Cumulative connector write writer opens on this worker, by outcome. |
| `novarocks_backend_connector_write_writer_totals` | `novarocks_connector_write_writer_totals` | worker | counter | `unit` | 按 `unit` 区分行与提交 fragment | 按原观测来源及标签事件 | Cumulative connector write writer rows and commit fragments on this worker. |
| `novarocks_backend_control_plane_pollers` | `novarocks_control_plane_pollers` | worker | gauge | `worker`, `resource` | 按 `resource` 区分进度次数、阶段编码或单调时间 ns | `novarocks_control_plane_snapshot_available=1`，时间或定时器字段还须有本轮值 | Independent raw samples of actual poller slots. Phase: 0 initializing, 1 timer, 2 Core, 3 host, 4 idle, 5 loop exited (not joined). Timestamps use the original Worker monotonic nanoseconds, not Unix time. Indexed due lateness excludes pending/deferred Tick delivery. No health threshold, coherent snapshot or physical-exit receipt is implied. |
| `novarocks_backend_control_plane_snapshot_available` | `novarocks_control_plane_snapshot_available` | worker | gauge | — | 0/1 | 按原观测来源及标签事件 | Whether this scrape has the original pool's representable raw sample. Missing timestamps/timer samples are omitted; zero Tick is a valid sampled time. Availability is not a health verdict. |
| `novarocks_backend_control_runtime_capacity_refusals` | `novarocks_control_runtime_capacity_refusals` | 两端 | gauge | `reason` | 计数 | `source=counters` 的本轮原始计数可用 | Cumulative original control-runtime capacity refusals by typed category, including ordinary capacity exhaustion. |
| `novarocks_backend_control_runtime_inputs` | `novarocks_control_runtime_inputs` | 两端 | gauge | `class`, `resource` | 按 `resource` 区分次数、额度、工作量与 ns | `source=counters` 的本轮原始计数可用，时长还须有原样本 | Original input and step diagnostics by class. Timing is in nanoseconds, and handoff timing includes pre-lock waiting. An unavailable timing sample is omitted. |
| `novarocks_backend_control_runtime_inventory` | `novarocks_control_runtime_inventory` | worker | gauge | `resource` | 按 `resource` 区分记录数与区间时刻 ns | `source=inventory_interval` 的本轮完整区间可用 | Freshly completed bounded traversal over canonical ledger records, covering an observation interval rather than a coherent instant. Work phases are lease phases, not physical executor queues. Missing/incomplete intervals are omitted; no cached or default zero inventory is exported. |
| `novarocks_backend_control_runtime_ledger` | `novarocks_control_runtime_ledger` | 两端 | gauge | `resource` | 计数 | `source=counters` 发布共用账本，worker 额外公布可得的 `inventory_page` 进度 | Original control-runtime ledger observations including lock attempts, capacity transactions and scope failures. |
| `novarocks_backend_control_runtime_observation_available` | `novarocks_control_runtime_observation_available` | 两端 | gauge | `source` | 0/1 | 仅发布抓取端支持并报告的来源 | Whether this scrape obtained a representable control-runtime observation from the named source. |
| `novarocks_backend_control_runtime_observation_errors` | `novarocks_control_runtime_observation_errors` | worker | gauge | `source`, `reason` | 计数 | 当前诊断读取产生原错误才发布对应标签 | Typed diagnostic errors in this scrape. A failed optional inventory observation omits its interval without suppressing other original metric owners. |
| `novarocks_backend_control_runtime_work_labels` | `novarocks_control_runtime_work_labels` | worker | gauge | `label`, `state` | 计数 | `source=inventory_interval` 取自本轮完整区间 | Original Work headers by fixed label over a freshly completed inventory interval. Live and unresolved counts are diagnostic, never exit receipts or capacity. |
| `novarocks_backend_eligible` | `novarocks_eligible_workers` | coordinator | gauge | — | 计数 | 按原观测来源及标签事件 | Number of workers eligible for placement in new queries. |
| `novarocks_backend_endpoint_ownership` | `novarocks_worker_endpoint_ownership` | coordinator | gauge | `state` | 计数 | 按原观测来源及标签事件 | Number of worker processes by verified Data endpoint ownership. |
| `novarocks_backend_exchange_flow_limits` | `novarocks_exchange_flow_limits` | worker | gauge | `limit` | `transport_timeout_ms` 为毫秒 | `novarocks_exchange_flow_snapshot_available=1` | Frozen exchange flow configuration; independent of payload and process memory capacity. |
| `novarocks_backend_exchange_flow_positions` | `novarocks_exchange_flow_operations` | worker | gauge | `state` | 计数 | `novarocks_exchange_flow_snapshot_available=1` | Live receivers, pending credit demands, custody preparation and active consumer decoders from their original owners. |
| — | `novarocks_exchange_receive_window_bytes` | worker | gauge | `state` | bytes | `novarocks_exchange_flow_snapshot_available=1` | Outstanding wire payload bytes across receive instances with the largest occupied window and configured per-instance limit. |
| — | `novarocks_exchange_send_buffer_bytes` | worker | gauge | `state` | bytes | `novarocks_exchange_flow_snapshot_available=1` | Retained payload bytes across outputs and the configured per-output send buffer threshold. |
| `novarocks_backend_exchange_flow_snapshot_available` | `novarocks_exchange_flow_snapshot_available` | worker | gauge | — | 0/1 | 按原观测来源及标签事件 | Whether original receiver ledgers and sender activity were sampled without waiting. Busy is unavailable, never zero usage. |
| `novarocks_backend_exchange_grant_events_total` | `novarocks_exchange_grant_events_total` | worker | counter | `event` | 计数 | 按原观测来源及标签事件 | Exchange observation feed events by fixed protocol event; no query or stream identity labels. |
| `novarocks_backend_exchange_send_activity` | `novarocks_exchange_send_activity` | worker | gauge | `resource` | 按 `resource` 区分调用数、bytes 与等待流数 | `novarocks_exchange_flow_snapshot_available=1` | Original sender scheduler calls and bytes remain charged until actual call guard exit; waiting streams hold no shared permit. |
| `novarocks_backend_exchange_unit_replays_total` | `novarocks_exchange_unit_replays_total` | worker | counter | — | 计数 | `novarocks_exchange_flow_snapshot_available=1` | Idempotent Unit/End admissions observed by the original receiver receipt owner, including replay during retained custody preparation and consumption. |
| `novarocks_backend_execution_quiescence` | `novarocks_execution_quiescence` | worker | gauge | `resource` | 按 `resource` 区分原所有者计数与 bytes | `novarocks_execution_quiescence_snapshot_available=1` | Original execution custody and physical Root borrows over a bounded interval; node_execution_records/root_channels/root_metadata_bytes are cold diagnostic inventory, not an exit receipt or a release of their original fees. |
| `novarocks_backend_execution_quiescence_snapshot_available` | `novarocks_execution_quiescence_snapshot_available` | worker | gauge | — | 0/1 | 按原观测来源及标签事件 | Whether this scrape sampled all original execution custodians. Unavailable omits the whole family, never a stale or default zero observation. |
| `novarocks_backend_heartbeat_total` | `novarocks_worker_heartbeat_total` | coordinator | counter | `outcome` | 计数 | 按原观测来源及标签事件 | Cumulative outcomes of coordinator heartbeat probes to workers. |
| `novarocks_backend_identity_verified` | `novarocks_worker_identity_verified` | coordinator | gauge | — | 计数 | 按原观测来源及标签事件 | Number of worker processes whose identity was verified through a coordinator heartbeat. |
| — | `novarocks_file_cache_enabled` | worker | gauge | — | 0/1 | 始终 | 本节点是否已启用范围缓存 |
| — | `novarocks_file_cache_budget_bytes` | worker | gauge | — | bytes | 始终 | 启动时从查询池外预留的容量 C |
| — | `novarocks_file_cache_indexed_bytes` | worker | gauge | — | bytes | 始终 | 索引内键和副本的保留容量 W |
| — | `novarocks_file_cache_tagged_bytes` | worker | gauge | — | bytes | 仅启用时 | 服务观察的有符号标记字节 L |
| — | `novarocks_file_cache_over_budget_bytes` | worker | gauge | — | bytes | 仅启用时 | 有符号读数超过预算的部分 max(L − C, 0) |
| `novarocks_backend_memory_attributed_bytes` | `novarocks_memory_attributed_bytes` | worker | gauge | `band`, `class` | bytes | 按原观测来源及标签事件 | Signed independent lane samples by fact band and responsibility class. Pinned batching can temporarily make samples negative; these are not physical measurements. |
| `novarocks_backend_memory_attribution_faults_total` | `novarocks_memory_attribution_faults_total` | worker | counter | `kind` | 计数 | 按原观测来源及标签事件 | Cumulative attribution diagnostics sampled from fixed shards; observation never rejects SQL. |
| `novarocks_backend_memory_attribution_reconcile_bytes` | `novarocks_memory_attribution_reconcile_bytes` | worker | gauge | — | bytes | 按原观测来源及标签事件 | Signed tagged-band live request bytes minus tagged lane facts including unattributed. Pending slot balances and in-flight events can explain a nonzero sample; this is not a settlement proof. |
| `novarocks_backend_memory_attribution_sample_unixtime_seconds` | `novarocks_memory_attribution_sample_unixtime_seconds` | worker | gauge | — | 秒 | 实际采样取得壁钟时刻时存在 | Attribution sample time, absent when wall-clock time is unavailable; not a coherent snapshot timestamp. |
| `novarocks_backend_memory_attribution_sequence_sum` | `novarocks_memory_attribution_sequence_sum` | worker | gauge | — | 采样序列号之和 | 按原观测来源及标签事件 | Wrapping sum of independently sampled lane publication sequences; not a settlement or freshness proof. |
| `novarocks_memory_batch_pinned_slots` | `novarocks_memory_bound_threads` | worker | gauge | — | 计数 | 线程归属 slot pin 的独立采样 | 量子为 1 MiB，读取 pin 计数可估算尚未上报的字节上界。 |
| — | `novarocks_memory_pool_capacity_bytes` | worker | gauge | — | bytes | 有 Worker 池 | Worker 当前有效容量 E。 |
| — | `novarocks_memory_layout_bytes` | worker | gauge | component | bytes | 启动布局 | process、headroom、cache、pool 对应 P、H、C、B。 |
| — | `novarocks_memory_waits_total` | worker | counter | — | 次 | 已安装运行时 | 真实停放次数。 |
| — | `novarocks_memory_waits_active` | worker | gauge | — | 个 | 已安装运行时 | 正在等待的 driver。 |
| — | `novarocks_memory_wait_seconds_total` | worker | counter | — | 秒 | 已安装运行时 | 已结束等待的累计时长。 |
| — | `novarocks_memory_wait_ends_total` | worker | counter | reason | 次 | 已安装运行时 | 按恢复或退出原因分类。 |
| — | `novarocks_memory_pressure_sample_bytes` | worker | gauge | stage, source | bytes | 分项可用时 | 最近周期初读和重采，缺测见同前缀 sample_available。 |
| — | `novarocks_memory_pressure_sample_timestamp_milliseconds` | worker | gauge | stage | ms | 有采样时 | 原采样 Unix 时间。 |
| — | `novarocks_memory_pressure_allocator_epoch` | worker | gauge | stage | epoch | 刷新成功时 | 分配器统计代次。 |
| — | `novarocks_memory_pressure_decision_bytes` | worker | gauge | component | bytes | 最近周期 | 缓存抵扣、目标和有效容量等。 |
| — | `novarocks_memory_pressure_purge` | worker | gauge | outcome | 标志 | 最近周期 | 同步回收结果。 |
| — | `novarocks_memory_process_protection_submissions_total` | worker | counter | — | 次 | 原进程 | 实际发起次数，包括首因竞争失败。 |
| — | `novarocks_memory_pool_accounted_bytes` | worker | gauge | — | bytes | 有 Worker 池 | 池内已上报的查询和残留字节。 |
| — | `novarocks_memory_pool_residual_bytes` | worker | gauge | — | bytes | 有 Worker 池 | 已关闭 scope 的仍存活字节。 |
| — | `novarocks_memory_query_contexts` | worker | gauge | — | 计数 | 有 Worker 池 | 当前打开的 QueryId 内存上下文数。 |
| — | `novarocks_memory_query_accounted_bytes` | worker | gauge | — | bytes | 有 Worker 池 | 池已计减去残留，两个计数独立采样。 |
| `novarocks_backend_memory_lane_record_capacity` | `novarocks_memory_lane_record_capacity` | worker | gauge | — | 计数 | 按原观测来源及标签事件 | Maximum record-store positions, including immortal unattributed records. |
| `novarocks_backend_memory_lane_record_high_water` | `novarocks_memory_lane_record_high_water` | worker | gauge | — | 计数 | 按原观测来源及标签事件 | Sampled total published positions across the immortal prefix and both dynamic regions. |
| `novarocks_backend_memory_lane_record_region` | `novarocks_memory_lane_record_region` | worker | gauge | `region`, `state` | 计数 | 按原观测来源及标签事件 | Independent record occupancy samples by region and retention state; not a coherent heap snapshot. |
| `novarocks_backend_memory_lane_record_region_capacity` | `novarocks_memory_lane_record_region_capacity` | worker | gauge | `region` | 计数 | 按原观测来源及标签事件 | Maximum dynamic record-store positions in each isolated region. |
| `novarocks_backend_memory_lane_record_region_residual_bytes` | `novarocks_memory_lane_record_region_residual_bytes` | worker | gauge | `band`, `region` | bytes | 按原观测来源及标签事件 | Signed tagged and R1 small byte samples on retained residual records by isolated region; strong handles can retain records with zero bytes. |
| `novarocks_backend_memory_lane_record_segment_requested_bytes` | `novarocks_memory_lane_record_segment_requested_bytes` | worker | gauge | — | bytes | 按原观测来源及标签事件 | Requested backing of published record segments; excludes inline/control storage and is not resident memory. |
| `novarocks_backend_memory_lane_records` | `novarocks_memory_lane_records` | worker | gauge | `class`, `production` | 计数 | 按原观测来源及标签事件 | Record counts from a bounded prefix sample by responsibility and production state; not an instantaneous coherent snapshot. |
| `novarocks_backend_memory_lane_records_draining` | `novarocks_memory_lane_records_draining` | worker | gauge | — | 计数 | 按原观测来源及标签事件 | Hook-external draining queue length sampled independently. |
| `novarocks_backend_memory_ledger_blind_spot_bytes` | `novarocks_memory_ledger_blind_spot_bytes` | worker | gauge | — | bytes | 按原观测来源及标签事件 | Signed small-band live request bytes minus explicit R1 small facts; independent samples may transiently be negative. |
| `novarocks_backend_memory_observation_metadata_bytes` | `novarocks_memory_observation_metadata_bytes` | worker | gauge | — | bytes | 原样本提供观察元数据估算时存在 | This BE authority's observation-control storage estimate (registry backing and record/lane/member fees), absent when unsupplied. S1 excludes this diagnostic from capacity C. |
| `novarocks_backend_memory_unattributed_bytes` | `novarocks_memory_unattributed_bytes` | worker | gauge | `role` | bytes | 按原观测来源及标签事件 | Signed tagged bytes in immortal unattributed source records by registered thread role. |
| `novarocks_backend_process_allocator_info` | `novarocks_process_allocator_info` | 两端 | gauge | `allocator` | 0/1 | 注册了进程分配器观测后存在 | The allocator serving this process; the value is always 1. |
| `novarocks_backend_process_allocator_memory_bytes` | `novarocks_process_allocator_memory_bytes` | 两端 | gauge | `statistic` | bytes | 仅发布分配器提供的统计 | Memory statistics in bytes reported by the process allocator. Statistics may overlap. An unavailable statistic is omitted. |
| `novarocks_backend_process_allocator_setting` | `novarocks_process_allocator_setting` | worker | gauge | `setting` | 按分配器设置单位 | 仅发布分配器提供的设置 | Allocator settings that took effect in this worker process, one series per setting; absent when the allocator publishes none. |
| `novarocks_backend_process_counted_live_bytes` | `novarocks_process_counted_live_bytes` | worker | gauge | `band` | bytes | 按原观测来源及标签事件 | Live inner requested bytes by user-layout size band; tagged includes source-token bytes. Independent counter samples are not physical measurements. |
| `novarocks_backend_process_counted_operations_total` | `novarocks_process_counted_operations_total` | worker | counter | `band`, `kind` | 计数 | 按原观测来源及标签事件 | Successful alloc, dealloc and realloc calls and failed requests by size band. Cross-band resize is one realloc and never a fabricated alloc/free pair. |
| `novarocks_backend_process_counted_requested_bytes_total` | `novarocks_process_counted_requested_bytes_total` | worker | counter | `band`, `flow` | 计数 | 按原观测来源及标签事件 | Cumulative requested byte flows within each band, including whole-block cross-band migration; token bytes are included. Band flows are not the delta-only process total. |
| `novarocks_backend_process_physical_memory_bytes` | `novarocks_process_physical_memory_bytes` | 两端 | gauge | `source` | bytes | 仅发布实际取得的 OS 来源 | Physical memory in bytes as reported by the operating system. Sources may overlap. An unavailable source is omitted. |
| `novarocks_backend_process_visible_memory_bytes` | `novarocks_process_visible_memory_bytes` | worker | gauge | `bound` | bytes | 已知本进程内存约束来源时存在 | The memory bound this worker process plans against, labelled by what binds it: the cgroup limit or physical memory. |
| `novarocks_backend_protocol_retention` | `novarocks_protocol_retention` | worker | gauge | `owner`, `resource` | 按 `resource` 区分记录数与估算 bytes | 对应 `owner` 的 `novarocks_protocol_retention_snapshot_available=1` | Original retained-owner records and metadata_bytes_estimate over independent nonblocking samples. Estimates cover documented inline fields/container elements only; indirect Arc backing, tree/hash nodes and allocator overhead are unmeasured, never actual allocation/RSS or capacity. Compact node executions and failed custodians may overlap after cold owner failure. |
| `novarocks_backend_protocol_retention_snapshot_available` | `novarocks_protocol_retention_snapshot_available` | worker | gauge | `owner` | 0/1 | 按原观测来源及标签事件 | Whether this scrape obtained the original nonblocking owner inventory. Missing/busy/poisoned owners omit that owner's rows, never stale or default zero records. |
| `novarocks_backend_query_execution_resources` | `novarocks_query_execution_resources` | worker | gauge | `resource` | 按 `resource` 区分执行资源的原单位 | 按原观测来源及标签事件 | Worker query execution resources as reported by their owning component. |
| `novarocks_backend_registry_entries` | `novarocks_worker_registrations` | coordinator | gauge | — | 计数 | 按原观测来源及标签事件 | Number of registered worker Control addresses, including addresses with no observed process. |
| `novarocks_backend_reported_state` | `novarocks_worker_reported_state` | coordinator | gauge | `state` | 计数 | 按原观测来源及标签事件 | Number of worker processes by self-reported process state. |
| `novarocks_backend_root_ownership` | `novarocks_root_ownership` | worker | gauge | `resource` | 按 `resource` 区分原所有者计数与 bytes | `novarocks_root_ownership_snapshot_available=1` | Original registered Root owners over one nonblocking bounded interval. Channel logic shares its own lock; physical counters and Contexts are independent samples, not coherent totals or exit receipts. |
| `novarocks_backend_root_ownership_snapshot_available` | `novarocks_root_ownership_snapshot_available` | worker | gauge | — | 0/1 | 按原观测来源及标签事件 | Whether the original Node supplied a complete current Root sample. Busy, moved or unavailable owners omit the whole family; no stale or default zero sample is substituted. |
| `novarocks_backend_rpc_async_first_poll_lag_seconds` | `novarocks_rpc_async_first_poll_lag_seconds` | worker | histogram | `class` | 秒 | 按原观测来源及标签事件 | Delay between the RPC Tower call and first poll of its admission future. |
| `novarocks_backend_rpc_blocking_queue_wait_seconds` | `novarocks_rpc_blocking_queue_wait_seconds` | worker | histogram | `method` | 秒 | 按原观测来源及标签事件 | Time from ordinary RPC spawn_blocking submission to closure start. |
| `novarocks_backend_rpc_ingress_frame_limit_bytes` | `novarocks_rpc_ingress_frame_limit_bytes` | worker | gauge | `class` | bytes | 按原观测来源及标签事件 | Configured per-message decoded request limit; this is a rule, not concurrent utilization. |
| `novarocks_backend_rpc_ingress_last_progress_unixtime_seconds` | `novarocks_rpc_ingress_last_progress_unixtime_seconds` | worker | gauge | `class` | 秒 | 按原观测来源及标签事件 | Last RPC gate transition, as Unix time seconds. |
| `novarocks_backend_rpc_ingress_oldest_wait_since_unixtime_seconds` | `novarocks_rpc_ingress_oldest_wait_since_unixtime_seconds` | worker | gauge | `class` | 秒 | 按原观测来源及标签事件 | Start time of the oldest currently waiting Request, or zero when none. |
| `novarocks_backend_rpc_ingress_rejections_total` | `novarocks_rpc_ingress_rejections_total` | worker | counter | `class`, `reason` | 计数 | 按原观测来源及标签事件 | Cumulative RPC gate and frame rejections. |
| `novarocks_backend_rpc_ingress_request_body_bytes` | `novarocks_rpc_ingress_request_body_bytes` | worker | histogram | `class`, `outcome` | bytes | 按原观测来源及标签事件 | Observed RPC unary request body bytes before Prost construction; incomplete bodies are recorded separately. |
| `novarocks_backend_rpc_ingress_slots` | `novarocks_rpc_ingress_slots` | worker | gauge | `class`, `phase`, `dimension` | 位置数 | 按原观测来源及标签事件 | Current and configured RPC ingress slots by method class and phase. |
| `novarocks_backend_rpc_ingress_wait_microseconds_total` | `novarocks_rpc_ingress_wait_microseconds_total` | worker | counter | `class` | µs | 按原观测来源及标签事件 | Cumulative wait for an RPC running slot, in microseconds. |
| `novarocks_backend_rpc_lane_connections` | `novarocks_rpc_lane_connections` | 两端 | gauge | `lane` | 计数 | 只报告来自本进程原 lane observer 的测量 | Live RPC connections bound to a lane until the connection IO is dropped. |
| `novarocks_backend_rpc_lane_streams` | `novarocks_rpc_lane_streams` | 两端 | gauge | `lane`, `direction`, `dimension` | 位置数 | 只报告已有方向和维度，coordinator 只发布 outgoing/used | RPC stream positions by lane and direction, including usage and limits where observed. The outgoing limit is per connection. |
| `novarocks_backend_rpc_response_backings` | `novarocks_rpc_response_backings` | worker | gauge | `class`, `kind` | 计数 | 按原观测来源及标签事件 | Response bodies and handed-off DATA backings still retaining their ingress permit. |
| `novarocks_backend_rpc_transport_attributed_bytes` | `novarocks_rpc_transport_attributed_bytes` | worker | gauge | — | bytes | 存在 original RPC attribution owner 时发布；coverage 看伴随指标 | Signed tagged allocation bytes observed for the shared RPC transport service. |
| `novarocks_backend_rpc_transport_attribution_covered` | `novarocks_rpc_transport_attribution_covered` | worker | gauge | — | 0/1 | 安装 original RPC attribution owner 后存在 | Whether the shared RPC transport service obtained observation lanes. |
| `novarocks_backend_rpc_transport_positions` | `novarocks_rpc_transport_positions` | 两端 | gauge | `class`, `kind`, `dimension` | 位置数 | 只报告本进程实际观察的类别和位置 | RPC live connection and handshake positions by class and kind, including usage and limits. |
| `novarocks_backend_rpc_transport_refused_connections_total` | `novarocks_rpc_transport_refused_connections_total` | 两端 | counter | `class` | 计数 | 按原观测来源及标签事件 | Cumulative RPC connections refused for lack of a connection or handshake position. |
| `novarocks_backend_saturation_source_available` | `novarocks_saturation_source_available` | worker | gauge | `source` | 0/1 | 按原观测来源及标签事件 | Whether a named local saturation source currently has an implemented readout; absent future owners are zero, not free capacity. |
| `novarocks_backend_task_execution_tasks_created_total` | `novarocks_task_execution_tasks_created_total` | worker | counter | — | 计数 | 按原观测来源及标签事件 | Cumulative EES tasks first accepted by this worker. |
| `novarocks_backend_task_preparation` | `novarocks_task_preparation` | worker | gauge | `resource`, `dimension` | 按 `resource` 区分位置数、线程数与 bytes | `novarocks_task_preparation_snapshot_available=1` | Actual preparation charges and independently sampled original physical fair-queue occupancy. Charges include retained/exiting holders; queue/worker counts do not prove whole exit. |
| `novarocks_backend_task_preparation_snapshot_available` | `novarocks_task_preparation_snapshot_available` | worker | gauge | — | 0/1 | 按原观测来源及标签事件 | Whether both original preparation owners supplied a current nonblocking sample. Busy snapshots omit usage and limits; no zero or cached observation is substituted. |
| `novarocks_backend_task_result_terminals_total` | `novarocks_task_result_terminals_total` | worker | counter | `terminal` | 计数 | 按原观测来源及标签事件 | Cumulative accepted task result terminals, by terminal. |
| `novarocks_backend_topology_revision` | `novarocks_worker_topology_revision` | coordinator | gauge | — | 修订号 | 按原观测来源及标签事件 | Current revision of the eligible worker process and endpoint set. |
| `novarocks_backend_worker_admission` | `novarocks_worker_admission` | worker | gauge | `resource` | 计数 | `novarocks_worker_admission_snapshot_available=1` | Original committed Issued/Redeemed grants not yet terminal (logical_live_grants). This metadata count grants no capacity and proves no physical exit. |
| `novarocks_backend_worker_admission_snapshot_available` | `novarocks_worker_admission_snapshot_available` | worker | gauge | — | 0/1 | 按原观测来源及标签事件 | Whether all original admission fields were available without blocking. Busy, poisoned or unrepresentable observations omit the whole family; no stale or default zero grant count is substituted. |
| `novarocks_backend_worker_node_resources` | `novarocks_worker_node_resources` | worker | gauge | `resource` | 按 `resource` 区分任务、字节、请求与 NodeExecution | `novarocks_worker_node_snapshot_available=1` | Actual charged units independently sampled from the original Worker Node ledger. Includes retained/exiting holders; not coherent cross-dimension totals, queue/running counts or exit receipts. |
| `novarocks_backend_worker_node_snapshot_available` | `novarocks_worker_node_snapshot_available` | worker | gauge | — | 0/1 | 按原观测来源及标签事件 | Whether this scrape has the actual Worker Node charged-resource observation owner. Unavailable resource observations are omitted, never reported as zero usage. |
| `novarocks_coordinator_base_ready` | `novarocks_coordinator_base_ready` | coordinator | gauge | — | 0/1 | 按原观测来源及标签事件 | Whether the coordinator currently admits base workloads. |
| `novarocks_coordinator_catalog_source_mode` | `novarocks_coordinator_catalog_source_mode` | coordinator | gauge | `mode` | 0/1 | 按原观测来源及标签事件 | Selected catalog desired-state source mode as a one-hot gauge. |
| `novarocks_coordinator_catalogs` | `novarocks_coordinator_catalogs` | coordinator | gauge | `state` | 计数 | 按原观测来源及标签事件 | Catalog bootstrap aggregate counts by sanitized state. |
| `novarocks_coordinator_control_runtime_capacity_refusals` | `novarocks_control_runtime_capacity_refusals` | 两端 | gauge | `reason` | 计数 | `source=counters` 的本轮原始计数可用 | Cumulative original control-runtime capacity refusals by typed category, including ordinary capacity exhaustion. |
| `novarocks_coordinator_control_runtime_capacity_waits` | `novarocks_control_runtime_capacity_waits` | coordinator | gauge | `resource` | 计数 | 分别由 `waits`、`wait_counters` 判定实时账本与累计值可用性 | Original logical wait inventory, registered dimension domains and consumed release hints. A hint never proves capacity is available. |
| `novarocks_coordinator_control_runtime_host_turns` | `novarocks_control_runtime_host_turns` | coordinator | gauge | `resource` | 按 `resource` 区分次数与 ns | `source=host` 的当前快照可用 | Cumulative finite metadata host-turn units/handoffs and elapsed observations. Handoff completion is not physical exit. |
| `novarocks_coordinator_control_runtime_inputs` | `novarocks_control_runtime_inputs` | 两端 | gauge | `class`, `resource` | 按 `resource` 区分次数、额度、工作量与 ns | `source=counters` 的本轮原始计数可用，时长还须有原样本 | Original input and step diagnostics by class. Timing is in nanoseconds, and handoff timing includes pre-lock waiting. An unavailable timing sample is omitted. |
| `novarocks_coordinator_control_runtime_ledger` | `novarocks_control_runtime_ledger` | 两端 | gauge | `resource` | 计数 | `source=counters` 发布共用账本，worker 额外公布可得的 `inventory_page` 进度 | Original control-runtime ledger observations including lock attempts, capacity transactions and scope failures. |
| `novarocks_coordinator_control_runtime_logical` | `novarocks_control_runtime_logical` | coordinator | gauge | `resource` | 按 `resource` 区分记录数、期限存在性与期限 ns | `source=logical` 的当前快照可用，期限须已观测 | Normal Core-return diagnostics of live original logical actors. Not runtime commit, capacity, or actual-exit proofs. Retirement may reduce sums; an absent deadline is explicit and unavailable samples are omitted. |
| `novarocks_coordinator_control_runtime_observation_available` | `novarocks_control_runtime_observation_available` | 两端 | gauge | `source` | 0/1 | 仅发布抓取端支持并报告的来源 | Whether this scrape obtained a representable control-runtime observation from the named source. |
| `novarocks_coordinator_control_runtime_pending_effects` | `novarocks_control_runtime_pending_effects` | coordinator | gauge | `state` | 计数 | `source=effects` 的当前快照可用 | Original pending/claimed handoff inventory and unindexed input gap, obtained from canonical runtime routing observations. |
| `novarocks_coordinator_control_runtime_transport_keyed` | `novarocks_control_runtime_transport_keyed` | coordinator | gauge | `backend`, `dimension`, `resource` | 按 `dimension` 区分原资源单位 | `source=transport_keys` 的当前快照可用，只报告仍活跃的键 | Original live backend-key dimension usage/limits. Retired keys disappear. Samples are diagnostic intervals and never admission grants. |
| `novarocks_coordinator_control_runtime_transport_process` | `novarocks_control_runtime_transport_process` | coordinator | gauge | `dimension`, `resource` | 按 `dimension` 区分原资源单位 | `source=transport_process` 的当前快照可用 | Nonblocking original process dimension usage/limits; unavailable samples are omitted. |
| `novarocks_coordinator_drain_deadline_time_seconds` | `novarocks_coordinator_drain_deadline_time_seconds` | coordinator | gauge | — | 秒 | 按原观测来源及标签事件 | Unix timestamp at which coordinator drain reaches its deadline, or zero before drain. |
| `novarocks_coordinator_drain_elapsed_seconds` | `novarocks_coordinator_drain_elapsed_seconds` | coordinator | gauge | — | 秒 | 按原观测来源及标签事件 | Elapsed time spent draining the coordinator, or zero before drain. |
| `novarocks_coordinator_drain_started_time_seconds` | `novarocks_coordinator_drain_started_time_seconds` | coordinator | gauge | — | 秒 | 按原观测来源及标签事件 | Unix timestamp at which coordinator drain began, or zero before drain. |
| `novarocks_coordinator_eligible_backends` | `novarocks_eligible_workers` | coordinator | gauge | — | 计数 | 按原观测来源及标签事件 | Number of workers eligible for placement in new queries. |
| `novarocks_coordinator_process_allocator_info` | `novarocks_process_allocator_info` | 两端 | gauge | `allocator` | 0/1 | 注册了进程分配器观测后存在 | The allocator serving this process; the value is always 1. |
| `novarocks_coordinator_process_allocator_memory_bytes` | `novarocks_process_allocator_memory_bytes` | 两端 | gauge | `statistic` | bytes | 仅发布分配器提供的统计 | Memory statistics in bytes reported by the process allocator. Statistics may overlap. An unavailable statistic is omitted. |
| `novarocks_coordinator_process_physical_memory_bytes` | `novarocks_process_physical_memory_bytes` | 两端 | gauge | `source` | bytes | 仅发布实际取得的 OS 来源 | Physical memory in bytes as reported by the operating system. Sources may overlap. An unavailable source is omitted. |
| `novarocks_coordinator_rpc_lane_connections` | `novarocks_rpc_lane_connections` | 两端 | gauge | `lane` | 计数 | 只报告来自本进程原 lane observer 的测量 | Live RPC connections bound to a lane until the connection IO is dropped. |
| `novarocks_coordinator_rpc_lane_streams` | `novarocks_rpc_lane_streams` | 两端 | gauge | `lane`, `direction`, `dimension` | 位置数 | 只报告已有方向和维度，coordinator 只发布 outgoing/used | RPC stream positions by lane and direction, including usage and limits where observed. The outgoing limit is per connection. |
| `novarocks_coordinator_rpc_transport_positions` | `novarocks_rpc_transport_positions` | 两端 | gauge | `class`, `kind`, `dimension` | 位置数 | 只报告本进程实际观察的类别和位置 | RPC live connection and handshake positions by class and kind, including usage and limits. |
| `novarocks_coordinator_rpc_transport_refused_connections_total` | `novarocks_rpc_transport_refused_connections_total` | 两端 | counter | `class` | 计数 | 按原观测来源及标签事件 | Cumulative RPC connections refused for lack of a connection or handshake position. |
| `novarocks_coordinator_serving_state` | `novarocks_coordinator_serving_state` | coordinator | gauge | `state` | 0/1 | 按原观测来源及标签事件 | Coordinator serving lifecycle state as a one-hot gauge. |
| `novarocks_coordinator_workload_active` | `novarocks_coordinator_workload_active` | coordinator | gauge | `kind` | 计数 | 按原观测来源及标签事件 | Active workloads admitted by the coordinator, by kind. |
| `novarocks_coordinator_workload_admission_rejected_total` | `novarocks_coordinator_workload_admission_rejected_total` | coordinator | counter | `kind` | 计数 | 按原观测来源及标签事件 | Total rejected coordinator workload admissions by kind. |
| `novarocks_coordinator_workload_completed_during_drain_total` | `novarocks_coordinator_workload_completed_during_drain_total` | coordinator | counter | `kind` | 计数 | 按原观测来源及标签事件 | Total workloads admitted by the coordinator that completed while draining. |
| `novarocks_coordinator_workload_drain_deadline_cancelled_total` | `novarocks_coordinator_workload_drain_deadline_cancelled_total` | coordinator | counter | `kind` | 计数 | 按原观测来源及标签事件 | Total workloads admitted by the coordinator cancelled at the drain deadline. |

## Worker 池指标迁移

用 `novarocks_memory_query_contexts` 查看打开的上下文，用
`novarocks_memory_pool_residual_bytes` 查看 scope 关闭后仍存活的字节。
旧 `novarocks_memory_work_records`、`novarocks_memory_work_bytes` 与
`novarocks_memory_work_observation_revision` 已退出。旧批量阈值、余额估算和
`novarocks_memory_settlement_*` 同步退出。RSS、分配器和归属读数各自沿原采样源。
`novarocks_memory_observation_metadata_bytes` 报告进程仍持有的 Service 观测分片元数据，由 headroom 承担。

## 查询停止后仍在运行的工作

分别抓取 coordinator 和每个 worker 的 `/metrics`。两个指标按本进程的角色初始化，正常情况下读数为零。先确认目标存活、抓取成功且版本支持这些指标，再判断是否有工作未退出。

| 指标 | 标签 | 如何判断 |
| --- | --- | --- |
| `novarocks_detached_work_current` | `kind` | 当前已分离且尚未确认退出的工作数。包括退出证据已失、保留到进程退出的原件 |
| `novarocks_detached_work_total` | `kind`、`reason` | 进程启动以来首次分离的累计次数。迟到退出只降低在途量，重复取消和关停不重复计数 |

coordinator 的 `kind` 有 `statement`、`publication`、`artifact_cleanup`、`success_residual`、`logical_cleanup`、`internal_compute` 和 `blocking`。worker 有 `task`、`node_execution` 和 `root_producer`。`reason` 取 `deadline`（终止期限到达）、`unproven_exit`（不能证明退出）或 `shutdown`（关闭时首次记录）。只计仍在执行或退出未决的工作。父项只在等同一个子项时，不另算一次。一次查询可能有多项工作，不能据此统计失败查询数。

查看最近五分钟新增分离的目标、种类和原因。

```promql
sum by (job, instance, kind, reason) (
  increase(novarocks_detached_work_total[5m])
)
```

查看哪些种类在同一目标连续五分钟的所有采样中均有未退出工作。

```promql
min_over_time(novarocks_detached_work_current[5m]) > 0
```

窗口可按抓取间隔和[本地终止期限](resources.md#本地终止期限)调整。累计量增加而在途量回零，说明期间有分离，之后已观察到退出。持续非零也可能由不同工作接续造成。用日志核对具体工作，留意进程重启会重置读数。

### 按查询定位

1. 在受影响实例的[应用日志](launcher.md#数据目录与日志)查 WARN `NOVAROCKS_DETACHED_WORK`。记录 `query_id`、`kind`、`reason`、`waited_ms` 和 `effects`。查询 ID 只进日志，不作 Prometheus 标签。分布式计算可在 FE 的 `Client statement logical execution reservation` 记录中，从 `client_query_id` 找到对应的执行 `query_id`，再查各 BE。一次语句可能涉及多段执行。
2. 同一进程内按 ID、种类和时间查 INFO `NOVAROCKS_DETACHED_WORK_EXITED` 及 `outcome`。该记录表示本地工作已确认退出，不改变语句终态。若出现 `NOVAROCKS_PROCESS_STOP`，另按 `category`、`component`、`detail` 排查共享故障。
3. 写入先查 FE 的 `effects`。查询历史中的终态与错误不能代替外部效果取证。已确认提交和 `CommitUnknown` 均禁止盲目重试。先核对实际表头、快照或文件删除结果。部分已确认删除可与后续批次结果未知并存。BE 的 `effects=none` 不代表 FE 未提交。
4. 在途量不回落时对照 worker 的 `novarocks_memory_pool_accounted_bytes` 和 `novarocks_memory_pool_residual_bytes`。仍被工作引用的内存归原查询，最后一个 Scope 持有者退出后，剩余分配才转入 residual。二者不能相加。若工作和资源持续积累并影响服务，保存日志与指标，按[启停顺序](lifecycle.md#启停顺序)在维护窗口重启受影响进程。
5. 在途量为零但查询无进展时，确认是否已进入终止阶段，再检查结果背压、准入队列、执行资源占用和共享线程栈。单次同步阻塞可能连计时调度都无法执行，零值不能单独证实或排除它。

后台实例可以用下面的命令从日志筛选本次分离与迟到退出。将路径和 ID 换成目标角色实际使用的值。

```bash
grep -F 'NOVAROCKS_DETACHED_WORK' /path/to/server.log | grep -F 'query_id=<id> '
```

## Worker 文件缓存指标

关闭时启用状态、C 和 W 均为零，L 和超额指标缺席。启用时逐出立即减少 W，仍被读者持有的副本在最后一个引用释放时才退还分配。构造中的副本也可能计入 L。标记分配沿用 512 B 边界，跨线程释放可能产生短暂负值。各项采样时刻可不同，不能把 W 与 L 相加或将 L 当作 RSS。请按 Worker 对照[容量配置](resources.md#worker-文件缓存)和节点池容量。

## 发送与发布观测

先按版本隔离抓取目标，再同步切换告警、面板和管理客户端。旧查询在新目标上会缺样本。缺样本不能当成零。下面的 PromQL 示例按五分钟窗口展示速率或增量，窗口可按抓取周期调整。

| 原查询或选择条件 | 同版替换 | 读数含义 |
|---|---|---|
| `novarocks_exchange_dispatch_events_total` | `sum by (event) (rate(novarocks_exchange_send_events_total[5m]))` | BE 发给传输前累计，七种事件不变，重发单元也计入总单元 |
| `novarocks_exchange_dispatched_wire_bytes_total` | `sum by (kind) (rate(novarocks_exchange_send_wire_bytes_total[5m]))` | 字节每秒。`all` 已包含 `replay`，不能相加 |
| `novarocks_dml_publication_terminal_total{phase="pre_dispatch"}` | `increase(novarocks_dml_publication_terminal_total{phase="initial"}[5m])` | FE 结算前尚未登记发布可能性 |
| 同一终态指标的 `phase="dispatch_possible"` | `increase(novarocks_dml_publication_terminal_total{phase="publication_possible"}[5m])` | FE 结算前已登记发布可能性 |

DML 的 `family`、`disposition`、`finalization` 不变。明确拒绝和调用前中止均可能从 `initial` 结束，阶段不能换算成提交调用次数。Exchange 的发送数也不能换算成对端已确认数。测试专用的 Task 车道深度没有生产替代指标。

`GET /novarocks/v1/catalogs/activity` 保持原鉴权，响应 `schema_version` 从 1 升为 2。根汇总、catalog 和 generation 的阶段值 `pre_dispatch`、`dispatch` 分别改为 `publication_preparation`、`publication_execution`。后者含本地步骤，可与证据阶段重叠。catalog 与 generation 事件 `pre_dispatch_cancelled`、`pre_dispatch_timed_out` 改为 `publication_preparation_cancelled`、`publication_preparation_timed_out`。无观察来源仍返回空观察。当前 `/novarocks/v1/cluster` 使用 schema 7，`/novarocks/v1/workers` 使用 schema 5。表维护状态 `PRE_DISPATCH_FAILED` 改为 `PRE_EFFECT_FAILED`，`CANCELLED_BEFORE_DISPATCH` 改为 `LOCALLY_CANCELLED`，SQL 诊断保持原分类。

整组同版更新或使用隔离的蓝绿环境。仅保留 `novarocks.runtime.task-dispatch-control-permits`。删除普通发送许可、队列及参与票据监控，按[参与创建、断流和关闭](queries.md#参与创建断流和关闭)核对新时限。Iceberg 数据变更证据只读写 V4，`publication.phase` 的 `dispatched` 改为 `with_facts`，`marker_only` 不变。冻结事实不能证明请求已发。未结操作由原版本的原进程处理，不能转交另一版本重新解释。回退时同步恢复程序、场景、监控和读取器，保留原操作证据，不重写湖上 marker。

## 内存记录分区

`novarocks_memory_lane_record_region_capacity` 及同组记录数和残留字节指标保持原标签。
`region="funding"` 是查询记录区的历史名称，包含 Task 与按需开立的算子等查询子域。
`region="observation"` 指服务观测区。两区独立回收，沿用原时间序列。
活跃、残留保留和待回收以记录条数计。尚有强引用的记录即使存活字节为零也可能占用位置。
