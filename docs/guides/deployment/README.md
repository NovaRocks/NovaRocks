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

# 部署 NovaRocks

生产部署由一个 coordinator 和一个或多个 worker 组成。coordinator 接收 Trino HTTP 请求并协调查询，worker 执行 fragment。每个实例使用同一发布版本的二进制和独立配置目录。

- [分布式部署及节点诊断](distributed.md)
- [all-in-one 本地部署](standalone.md)
- [内部通信、JWT 与 TLS](internal-communication.md)
- [角色本地 Catalog 部署](catalogs.md)
- [可重建 coordinator 状态](disposable-frontend.md)
- [物化视图刷新、启动与升级](mv-management-continuation.md)
- [部署配置支持矩阵](config-support.md)
- [本地终止期限](distributed.md#本地终止期限)与[分离工作排查](metrics-migration.md#查询停止后仍在运行的工作)

## 安装和启动

从仓库构建并生成可移位的归档。解包后 `bin/launcher` 指向同目录的 `novarocks`，两者接受相同命令。

```bash
cargo build --release -p novarocks-server
tools/package-server.sh --binary target/release/novarocks --output novarocks-server.tar.gz
```

指定 `--etc-dir` 选择配置目录，缺省使用安装根下的 `etc`。目录中的 `coordinator=true` 选择 coordinator，省略时也取 true。worker 必须写 `coordinator=false` 并用 `discovery.uri` 指定一个或多个 coordinator 的主 HTTP(S) 公告入口。worker 使用缺省 Data 和 Control 端口 9080、9081 时，若无需专有配置，可以省去 `novarocks.properties`。

从 [coordinator 示例](../../../novarocks-coordinator.example) 和 [worker 示例](../../../novarocks-worker.example) 复制目录。先注入目录引用的环境值，再预览，确认 `schema_version: 2`、`outcome: prepared` 和 `roles[].role`。

```bash
bin/launcher run --etc-dir /etc/trino --print-config --format json
bin/launcher run --etc-dir /etc/trino
```

预览会报告生效路径、配置来源、缺失的保护及修复指引。拒绝发生在选角前时，JSON 的 `roles[].role` 为 null。缺省选出 coordinator 且目录设置了有效 `discovery.uri` 时，预览和启动会说明该 URI 对 coordinator 无运行效果，并提示 worker 应显式禁用 coordinator。其他受支持的覆盖见 `bin/launcher --help`，包括用于安装身份的 `-Dnode.id=ID`。

## 管理进程

`run` 在前台运行并登记当前进程。使用相同的配置目录、数据根或显式 PID 文件即可跨终端执行 `status`、`stop` 和 `kill`。`start`、`restart` 启动后台进程，输出 PID 后返回。应用就绪由本次启动的 `NOVAROCKS_READY` 和角色探针确认。

| 命令 | 行为与退出码 |
|---|---|
| `run` | 接收应用进程退出码。已有活动实例时退出 1。 |
| `start` | 登记后台 PID 后退出 0。已有活动实例时退出 1。 |
| `status` | 活动时输出 `Running as <pid>` 并退出 0。已停时输出 `Not running` 并退出 3。 |
| `stop` | 发送 SIGTERM，等待实际退出。已停或停机成功时退出 0。 |
| `kill` | 发送 SIGKILL，等待实际退出。已停时退出 1。 |
| `restart` | 停止原实例，再后台启动。已停时直接启动。 |

PID 文件缺省在 `<数据根>/var/run/launcher.pid`。显式 `--pid-file` 可直接定位实例，即使配置目录已无法准备。多实例应分别配置监听、数据根和 PID 文件。同一实例前后台共用启动排他和 PID 记录。

## 数据目录与日志

数据根依次使用 `--data-dir`、`node.properties` 中非空的原始 `node.data-dir`、安装根。相对 CLI 路径和相对 `node.data-dir` 以调用时工作目录为基准。普通应用相对路径始于同一数据根。支持 `etc/…` 的配置加载器保留相对选定配置目录的解析规则。

升级前从每份角色配置移除 `novarocks.state-store.*` 和 `novarocks.application.state-store-policy.*`。
预览与启动均按 `UnknownKey` 拒绝这些键。FE 不打开或修改原 SQLite 文件。
重启后可直接按名读取和刷新湖上的 MV。透明改写使用本进程 DDL 产生的内存索引，重启后从空开始。

`run` 按配置目录中的 `log.path` 与 `log.enable-console` 写应用日志。后台实例将子进程的 stdout/stderr 写到 `--launcher-log-file`，缺省为 `<数据根>/var/log/launcher.log`。后台应用日志关闭 console，写到 `--server-log-file`，缺省为 `<数据根>/var/log/server.log`，沿用原有滚动大小、级别和脱敏设置。后台优先使用这一目标，文件中的日志设置仍会先按原规则校验。配置报告区分文件、命令行和后台日志缺省的来源。

例如，在 `/srv/ops` 执行以下命令时，标准流在 `/var/lib/nova/var/log/launcher.log`，应用日志在 `/srv/ops/logs/app.log`。

```bash
/opt/novarocks/bin/launcher start --etc-dir /etc/trino \
  --data-dir /var/lib/nova --server-log-file logs/app.log
```

## 节点和 Catalog 配置

每个节点设置独立的 `node.id` 和可达的 `node.internal-address`。同一部署共享 `node.environment` 和内部通信共享秘密。通过目录中的 `secrets.toml` 声明使用环境 provider 的命名空间，再以 `${ENV:变量名}` 引用当前角色的值。每个角色只注入其实际用途需要的凭据。

各角色安装自己的 `catalog/*.properties` 和适用的 `novarocks/catalog-extensions/`。启用 Iceberg vended 凭据时，实际执行的 worker 使用其本地 catalog 身份取得所需凭据。通过 `novarocks.catalog.skip-catalogs` 保留原目录中跳过的 catalog。动态内存 catalog 适用于开发构建。

主 HTTP 端口由 `http-server.http.port` 配置，可读 `/v1/info` 和健康探针。coordinator 同一主入口提供 SQL。详见[客户端身份与主监听](distributed.md#客户端身份与主监听)。放置就绪使用 `/cluster-readyz`。指标和产品专有管理读取按各自策略携带 `X-Trino-User`。

## 从 Trino 484 迁移

将手写目录或 Helm chart 1.45.0 渲染的 coordinator 和 worker ConfigMap 按角色保存，把需要保留的公共 catalog 文件复制到各自的 `catalog/`。保留原目录或渲染件，以便核对改动。运行 `bin/launcher run --etc-dir DIR --print-config --format json`，依照 `required_changes` 的路径和键调整文件。

对缺省 chart，两种角色都移除 `node.properties` 中的 `plugin.dir`。coordinator 保留 `config.properties` 中的 `query.max-memory`，移除显式的 `query.max-memory-per-node`。worker 移除 `query.max-memory`。集群上限、压力策略和采样缺口见[分布式部署](distributed.md#集群查询内存)。补充共享秘密和实际 catalog 凭据。将保留的 TPC-H、TPC-DS 示例 catalog 加到 `novarocks.catalog.skip-catalogs`。NovaRocks 会校验目录中的有效属性，`jvm.config` 留给原版 Trino 使用。

将环境覆盖与必改键分开记录。环境覆盖包括安装标识、数据目录、角色监听和发现入口。在同机运行多个 worker 时，按实际地址冲突给各实例配置不同的 Data、Control 和 HTTP 监听。预检再次通过后观察各角色的 READY、`/v1/info` 和 `system.runtime.nodes`，并执行一次实际数据读取。

官方 chart 的探针命令、镜像路径和 worker 下线策略随上游部署而定。迁移 ConfigMap 后，应分别核对镜像入口、健康探针、SIGTERM 排空期限及配置与数据卷挂载。Trino 484 健康脚本依赖容器内命令和固定非零的本机主 HTTP 端口。使用 NovaRocks 进程的容器可按实际主监听配置 HTTP 探针。

## 从旧版 NovaRocks 迁移

| 原入口或属性 | 当前入口或属性 |
|---|---|
| `standalone --role fe\|be --etc-dir DIR` | `bin/launcher run --etc-dir DIR` |
| `standalone --role all-in-one --fe-etc-dir C --be-etc-dir W` | `novarocks all-in-one --coordinator-etc-dir C --worker-etc-dir W` |
| `bin/novarocksctl` | 发行包的 `bin/launcher` 六命令，实例由同一数据根或显式 PID 路径定位 |
| `novarocks.runtime.frontend-workload.*` | 仍支持的键迁到 `novarocks.runtime.coordinator-workload.*`。两套前缀下的 `restarts-per-work`、`old-attempts-per-work`、`old-attempts-limit`、`logical-replacement-reservation-ms` 都须删除。 |
| `novarocks.server.frontend-{drain,cleanup}-timeout-ms` | `novarocks.server.coordinator-{drain,cleanup}-timeout-ms` |
| `novarocks.runtime.task-backend-max-queued-{bytes,operations}` | `novarocks.runtime.task-worker-max-queued-{bytes,operations}` |
| `novarocks.runtime.task-max-active-tasks-per-backend`、`novarocks.runtime.task-max-active-tasks-per-worker` | 删除。配置这些退役键会导致启动失败。 |
| `novarocks.runtime.task-max-tasks-per-participation` | 删除。配置该退役键会导致启动失败。 |
| `novarocks.runtime.task-query-backend-max-queued-{bytes,operations}` | `novarocks.runtime.task-query-worker-max-queued-{bytes,operations}` |
| `novarocks.internal-communication.frontend-endpoint` | worker 的 `discovery.uri`，指向 coordinator 的主 HTTP(S) 公告入口 |
| `novarocks.cluster.backend-announce-{initial-backoff-ms,interval-ms,lease-ttl-ms,max-backoff-ms}` | 移除。公告间隔与软状态期限由部署协议给出。 |
| `/v1/frontend/state` | `/novarocks/v1/cluster`，schema 7，使用 `coordinator` 身份和 `cluster.eligible_worker_count` |
| `/v1/frontend/backends` | `/novarocks/v1/workers`，schema 4，使用 `workers[]` 和 `conflicts[]` |
| `/v1/memory/authority` | `/novarocks/v1/memory/authority`，schema 2 |
| `/v1/catalogs/activity` | `/novarocks/v1/catalogs/activity`，schema 1 |

coordinator 默认允许 `global` 组同时运行 1000 条语句，另有 5000 条可排队。两项只在
`config.properties` 设置。升级时先按[旧配置迁移表](distributed.md#从旧配置升级)删除失效的
结果、准备、控制和账本设置。集群管理 schema 7 使用 `workload.governance.queued_queries`
观察实际排队。仓外监控和探针也要同步更新。分布式计算失败后不会自动换轮，详见[单次执行与重提](distributed.md#单次执行与重提)。

catalog 活动响应使用 schema 2。Exchange 发送指标和 DML 发布阶段同步改名，四个 Task 许可配置键保持不变。未结的 Iceberg 数据变更留在原进程核验，V4 证据不跨版本移交。详见[发送与发布观测](metrics-migration.md#发送与发布观测)。

按同一版本整组重启，或采用隔离的蓝绿部署。同步切换可执行文件、配置、管理读取器、监控及配置报告使用方。按资源路径核对 schema，再解析管理数据。配置预览读取器应使用 schema 2。指标按迁移后的家族和标签更新查询，详见 [指标迁移表](metrics-migration.md)。
