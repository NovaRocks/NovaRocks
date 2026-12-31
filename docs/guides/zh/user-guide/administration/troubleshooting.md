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

# 从连接失败查到一条查询

[集群运维](README.md) · [客户端取页和取消](../clients/http.md) · [指标](metrics-migration.md) · [发布状态](../connectors/iceberg/lake-publication.md)

下列命令用于[本机独立部署](../deployment/README.md)的 1 FE + 3 BE。使用远程部署时替换地址和身份。记录问题发生的时间、构建版本、安装名和进程 ID，便于把不同节点的日志对上。

## 先看监听和调度资格

```bash
FE=http://127.0.0.1:18040
USER_HEADER='X-Trino-User: root'
for path in livez readyz; do
  curl -sS -o /dev/null -w "$path %{http_code}\n" "$FE/$path"
done
curl -fsS -H "$USER_HEADER" "$FE/novarocks/v1/cluster" |
  jq '{schema_version, serving_state, cluster,
       queue: (.workload.governance | {admitted_queries, queued_queries})}'
curl -fsS -H "$USER_HEADER" "$FE/novarocks/v1/workers" |
  jq '.workers[] | {node_id, process_id, control_endpoint, endpoint,
       identity_verified, eligible, last_heartbeat_result, status_detail}'
```

正常情况下两个探针都是 200，集群报告 `eligible_worker_count` 为 3，成员列表有三个期望的安装名和独立进程 ID。只启动一个 BE 的本机试用期望数量为 1。

| 现场情况 | 下一步 |
|---|---|
| 连接被拒绝 | 从角色日志的 READY 行确认实际地址和端口。查看 `bin/launcher status --etc-dir DIR`，检查监听冲突和启动预检 |
| 存活为 200，就绪为 503 | 核对是否正在排空、是否已有可调度 BE。对照 `serving_state` 和[启停顺序](lifecycle.md) |
| 就绪为 200，节点数不足 | 至少一个合格 BE 即可满足基础就绪条件。对照部署清单，先查缺席节点的公告、`discovery.uri` 和 FE 主监听，再查已登记节点的 Control 可达性、版本与身份 |
| 管理返回 401 或 403 | 同时核对认证方式、协议、身份和接口权限。健康探针成功无法证明管理请求已认证 |
| 能运行常量，读表失败 | 比较 FE 和各 BE 的同名 Catalog、扩展、目录服务和[存储路径](../storage/README.md)。连接不同节点的本机地址可能指向不同服务 |

## 从 SQL 找到查询 ID

```sql
SELECT coordinator, state, count(*) AS nodes
FROM system.runtime.nodes
GROUP BY coordinator, state ORDER BY coordinator;
SELECT query_id, state, "user", source, queued_time_ms, planning_time_ms,
       error_type, error_code
FROM system.runtime.queries
ORDER BY created DESC, query_id DESC LIMIT 10;
```

第一条检查当前可见角色。第二条可能包含自身。用客户端返回的 ID 找原请求，历史会按容量和保留期裁剪。共享结果时先删除身份和敏感业务信息。

如果保留了客户端给出的 `id`，可以用同一身份读取详情。启用[网页界面](web-ui.md)后，响应中的 `infoUri` 打开的是网页。以下示例沿用本机地址，把变量换成真实 ID。

```bash
QID='replace_with_your_query_id'
curl -fsS -H "$USER_HEADER" "$FE/v1/query/$QID?pruned=true" |
  jq '{queryId, state, errorCode, storageUnavailable,
       queued: .queryStats.queuedTime,
       control: (.nova | {resourceGroupWaitMillis, releaseReason})}'
```

| 迹象 | 检查方向 |
|---|---|
| 排队时间占主要部分 | 在慢查询发生时同时查 `queued_queries`、`admitted_queries` 与[资源配置](resources.md)。事后队列为空不能排除当时排过队 |
| 规划慢 | 查 Catalog 访问、表和文件数量、统计获取与连接顺序，保留同一快照的 EXPLAIN |
| 执行慢 | 启用网页时，先从[阶段和 Task](web-ui.md#阶段和-task) 找到慢的分区。再核对[执行剖析](../performance/profile.md)中扫描、数据交换和等待。先确定慢在什么环节再调整会话 |
| 网页能打开查询，点开 Task 报 404 或 503 | 按[常见问题](web-ui.md#常见问题)核对明细保留期、节点和进程。查询详情里的阶段统计不受影响 |
| 服务已返回数据，客户端还在等 | 检查是否继续请求 `nextUri`、终页是否已到、代理和应用是否中断读取 |
| 详情返回 410 或缺明细 | 核对 FE 实例、查询 ID 和[历史保留](queries.md#查询详情与历史)。缺字段不能按零耗时处理 |

## 取消、停机与写入结果

在[HTTP 练习](../clients/http.md)中，取消自己的等待查询后可按 ID 查到 `FAILED` 和 `USER_CANCELED`。运行中的普通查询也可用 `CALL system.runtime.kill_query('查询ID')`。先确认目标和授权，尤其避免把观察查询误当成业务查询。

- 取消请求得到确认后，继续检查执行和清理。外部写入若已派发，先用快照、引用和目标数据判断结果，切勿靠取消返回码决定重复写入。
- worker 日志出现 `connector writer cleanup failed` 时，可能有未提交的数据文件没有删掉。它们不在任何快照里，查询读不到。先确认没有提交未决的写入，再按 Iceberg 的[孤儿文件回收](../connectors/iceberg/maintenance.md)处理，不要手工按文件名删除。
- 正常停机先摘除入口，再停 FE，最后停 BE。对照 `client_drain_started` 之后的进度和等待时间。如果日志出现 `NOVAROCKS_ROLE_FINAL_TIMEOUT`，即使进程返回码为 0 也应保留排空和最终清理的完整日志。
- 确认安装目录对应进程已停、监听已释放。重启后核对进程 ID 已变化、全部预期节点恢复资格，再读实际业务表。遇到持续未退出工作时记录[终止后指标](metrics-migration.md#查询停止后仍在运行的工作)与节点时间。
