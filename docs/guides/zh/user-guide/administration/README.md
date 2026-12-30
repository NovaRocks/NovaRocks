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

# 集群运维

[多用户授权和排队实操](multi-user.md) · [排队与取消实操](queue.md) · [管理端点与指标](observations.md) · [网页界面](web-ui.md) · [按故障恢复](recovery.md)

[用户手册](../README.md) · [部署集群](../deployment/README.md) · [身份与安全](../security/README.md)

排查前记录请求时间、访问的主机和端口、HTTP 状态码及查询 ID。先确认请求到了哪个进程，再看查询能否在所需的节点上运行。

## 从症状查起

| 现象 | 先看什么 | 修正后如何确认 |
|---|---|---|
| 连接被拒绝或连到 BE | 用 [launcher](launcher.md#管理进程) 核对实例，查看该目录的 `launcher.log`、`server.log` 与 READY 主端口 | 改用 FE 主监听，先读 `/v1/info`，再提交 SQL |
| 探针正常，SQL 或管理请求返回 401、403 | 对照[身份与请求](../security/README.md)检查用户、认证方法、协议和入口 | 用允许的身份从同一客户端重试，检查当前用户和管理响应 |
| 节点不足，或查询报 `NO_NODES_AVAILABLE`、worker 台数不足 | 从 [workers](cluster.md#验证集群) 逐个对照 READY、公告时间、版本、Control 地址和资格。检查 FE 和对应 BE 的日志 | 修正发现地址和[节点信任](../security/internal-communication.md)，核对预期节点，再读目标表 |
| SQL 已接收但在排队，或长时间不结束 | 查 [cluster 和队列](resources.md#默认资源组与语句排队)、[查询详情](queries.md#查询详情与历史)及各进程资源 | 区分排队和运行，调整并发或定位阻塞点，在相同负载下重测 |
| 常量查询成功，读表失败 | 分开检查 FE 的 Catalog、BE 的定义与凭据，以及 REST 和对象存储的错误 | [定位并恢复出错的 BE](replace-worker.md#已合格却不能读表)，用同一快照核对结果与实际参与节点 |
| 提交写入后断连 | 暂停重提和清理，保存请求、表 UUID 与目标引用，按[不确定提交](../connectors/iceberg/lake-publication.md#不确定提交)查看证据 | 要把原请求与目标引用的发布记录对应起来。只有行数或时间接近时仍保留 Unknown |
| 语句已终止，进程仍有工作 | 追踪[分离工作日志](metrics-migration.md#按查询定位)和各角色的指标 | 确认工作实际退出。写入结果未知时先核查外部效果，再决定是否[重新提交](queries.md#单次执行与重提) |

## 演练一个计算节点缺席

仅在自己搭建的空闲测试集群操作。沿用[独立进程部署](../deployment/README.md)的三个 BE，保留原终端的 `L`、`RUN` 和共享密钥。下面的 HTTP 自报用户仅用于回环测试。先记录三个 BE 的安装名和进程 ID。

```bash
FE=http://127.0.0.1:18040
show_demo_workers() {
  curl -fsS -H 'X-Trino-User: root' "$FE/novarocks/v1/workers" |
    jq '.workers[] | {node_id, process_id, identity_verified, eligible, control_endpoint}'
}
show_demo_workers
"$L" stop --etc-dir "$RUN/be3"
show_demo_workers
curl -sS -o /dev/null -w '%{http_code}\n' "$FE/cluster-readyz"
```

等 FE 观察到变化后再调用 `show_demo_workers`。旧进程可能仍有一行。检查 `identity_verified`、`eligible` 和进程 ID，此时符合条件的只有 `demo-be1` 和 `demo-be2`。基础就绪后，至少一个同版 BE 合格时 `/cluster-readyz` 仍返回 200。`/readyz` 本身只检查 FE 基础就绪。用 CLI 执行 `SELECT count(*) FROM (VALUES (1), (2)) AS t(x)`，应得到 2。

```bash
"$L" start --etc-dir "$RUN/be3"
show_demo_workers
curl -fsS -H 'X-Trino-User: root' "$FE/novarocks/v1/cluster" |
  jq '{eligible: .cluster.eligible_worker_count, queued: .workload.governance.queued_queries}'
```

等待三行都符合条件。`demo-be3` 的安装名不变，进程 ID 应与停机前不同。执行 `SELECT 1` 验证新请求。有 Catalog 时还要[读表核对访问权限](../getting-started/first-iceberg-table.md)。演练结束按[正常停机](../deployment/README.md#正常停机)停止 FE 和三个 BE，用每个目录的 `status` 确认实际退出。

故障发生时从[探针、可调度节点和查询 ID](troubleshooting.md)开始排查。

## 采集与日常维护

在各进程的主监听分别采集指标，以下只列出 FE 和第一台 BE。用 `novarocks_node_info` 区分角色。

```bash
for port in 18040 18041; do
  curl -fsS -H 'X-Trino-User: root' "http://127.0.0.1:$port/metrics" |
    grep '^novarocks_node_info'
done
```

- [日志、进程和管理接口](launcher.md) · [集群发现与检查](cluster.md) · [指标名称与迁移](metrics-migration.md)
- [队列、内存和通信资源](resources.md) · [查询详情、断流和终止](queries.md)
- [启停、排空和升级](lifecycle.md) · [FE 状态恢复](disposable-frontend.md) · [物化视图刷新与升级](mv-management-continuation.md)
