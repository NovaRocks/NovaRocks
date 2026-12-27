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

# 用 launcher 管理独立进程

[集群运维](README.md) · [角色配置](../configuration/roles.md)

## 安装和启动

按[部署教程](../deployment/README.md)构建和解包。以下命令在安装根执行，`bin/launcher` 和同目录的 `novarocks` 接受相同命令。

指定 `--etc-dir` 选择配置目录，缺省使用安装根下的 `etc`。目录中的 `coordinator=true` 选择 coordinator，省略时也取 true。worker 必须写 `coordinator=false` 并用 `discovery.uri` 指定一个或多个 coordinator 的主 HTTP(S) 公告入口。worker 使用缺省 Data 和 Control 端口 9080、9081 时，若无需专有配置，可以省去 `novarocks.properties`。

从 [coordinator 示例](../../../../../novarocks-coordinator.example) 和 [worker 示例](../../../../../novarocks-worker.example) 复制目录。先注入目录引用的环境值，再预览，确认 `schema_version: 2`、`outcome: prepared` 和 `roles[].role`。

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

每个节点设置独立的 `node.id` 和可达的 `node.internal-address`。同一部署共享 `node.environment` 和内部通信共享秘密。通过目录中的 `secrets.toml` 声明使用环境 connector 的命名空间，再以 `${ENV:变量名}` 引用当前角色的值。每个角色只注入其实际用途需要的凭据。

各角色安装自己的 `catalog/*.properties` 和适用的 `novarocks/catalog-extensions/`。启用 Iceberg vended 凭据时，实际执行的 worker 使用其本地 catalog 身份取得所需凭据。通过 `novarocks.catalog.skip-catalogs` 保留原目录中跳过的 catalog。动态内存 catalog 适用于开发构建。

主 HTTP 端口由 `http-server.http.port` 配置，可读 `/v1/info` 和健康探针。coordinator 同一主入口提供 SQL。详见[客户端身份与主监听](../security/README.md#客户端身份与主监听)。放置就绪使用 `/cluster-readyz`。指标和产品专有管理读取按各自策略携带 `X-Trino-User`。

## 从 Trino 484 迁移

将手写目录或 Helm chart 1.45.0 渲染的 coordinator 和 worker ConfigMap 按角色保存，把需要保留的公共 catalog 文件复制到各自的 `catalog/`。保留原目录或渲染件，以便核对改动。运行 `bin/launcher run --etc-dir DIR --print-config --format json`，依照 `required_changes` 的路径和键调整文件。

对缺省 chart，两种角色都移除 `node.properties` 中的 `plugin.dir`。coordinator 保留 `config.properties` 中的 `query.max-memory`，移除显式的 `query.max-memory-per-node`。worker 移除 `query.max-memory`。集群上限、压力策略和采样缺口见[分布式部署](resources.md#集群查询内存)。补充共享秘密和实际 catalog 凭据。将保留的 TPC-H、TPC-DS 示例 catalog 加到 `novarocks.catalog.skip-catalogs`。NovaRocks 会校验目录中的有效属性，`jvm.config` 留给原版 Trino 使用。

将环境覆盖与必改键分开记录。环境覆盖包括安装标识、数据目录、角色监听和发现入口。在同机运行多个 worker 时，按实际地址冲突给各实例配置不同的 Data、Control 和 HTTP 监听。预检再次通过后观察各角色的 READY、`/v1/info` 和 `system.runtime.nodes`，并执行一次实际数据读取。

官方 chart 的探针命令和镜像路径随上游部署而定。迁移 ConfigMap 后，应分别核对镜像入口、健康探针、SIGTERM 排空期限及配置与数据卷挂载。Trino 484 健康脚本依赖容器内命令和固定非零的本机主 HTTP 端口。使用 NovaRocks 进程的容器可按实际主监听配置 HTTP 探针。

### 官方 chart 的平滑下线

chart 的 `worker.gracefulShutdown` 在 `preStop` 中向本机发送 `PUT /v1/info/state`，再等待 1 号进程退出。NovaRocks 接受相同的请求和 `shutdown.grace-period`，行为见[平滑下线](lifecycle.md#平滑下线一台-worker)。chart 会把这个键写进两种角色的配置，在 coordinator 上不起作用。以下条件根据 chart 1.45.0 的模板整理，尚未在真实 Kubernetes 和镜像上验证。

- **终止期限。** chart 的 `terminationGracePeriodSeconds` 默认为 30 秒，启用时必须调大。chart 要求至少为宽限期的两倍，这只是下限，没有包含在途工作和清理的时间。按[估算公式](lifecycle.md#平滑下线一台-worker)，默认宽限期加 10 分钟等待时间约为 930 秒，再加余量。
- **`preStop` 要等进程退出才能返回。** 自写脚本如果发完请求就返回，编排器会接着发送 SIGTERM，在途查询失败。
- **先确认权限。** 官方脚本不检查响应。得到 403 时 worker 没有开始下线，脚本会一直等到期限用完，进程随后被强行终止。启用前用脚本中的用户手工发送一次请求，在可以停止的节点上确认返回 200。自写脚本应检查 200 和 `/v1/info/state`，失败时报错退出。
- **镜像。** chart 用 `tail --pid=1` 等待，因此 NovaRocks 必须是容器的 1 号进程，镜像中要有 `curl` 和 `tail`。

脚本使用 HTTP，带用户名而不带密码。各部署方式需要的身份条件如下。

| worker 的认证方式 | 使用官方脚本的条件 |
|---|---|
| 允许 HTTP 自报用户名 | 脚本中的用户有写权限 |
| 设置了 `management.user` | 脚本中的用户就是固定用户，或固定用户获准冒充它，并且脚本中的用户有写权限。两者不同又没有冒充规则时返回 403 |
| 关闭 HTTP，或关闭自报且没有 `management.user` | 官方脚本不可用，改用带凭据的 HTTPS 请求 |

下线只需要写权限。同一个用户还要读取管理信息时，在同一条规则中写上 `"allow":["read","write"]`。规则按首条匹配生效，分成两条时第二条不起作用。

## 检查部署与管理接口

用 `bin/launcher run --etc-dir DIR --print-config` 核对当前目录。Worker 使用 `discovery.uri`
指定 coordinator 的 HTTP(S) 公告入口。对 NovaRocks 未声明的角色键，按诊断中的文件和行号
核对[角色配置](../configuration/roles.md#验证角色配置)和[配置支持矩阵](../configuration/config-support.md)。

| 管理入口 | 读取内容 |
|---|---|
| `/novarocks/v1/cluster` | schema 8 的 `coordinator` 身份和 `cluster.eligible_worker_count` |
| `/novarocks/v1/workers` | schema 5 的 `workers[]` 和 `conflicts[]` |
| `/novarocks/v1/memory/authority` | 内存仲裁，按响应中的 schema 读取 |
| `/novarocks/v1/catalogs/activity` | 目录活动，按响应中的 schema 读取 |

coordinator 默认允许 `global` 组同时运行 1000 条语句，另有 5000 条可排队。启用
[文件资源组](resources.md#启用文件资源组)后，各组按文件限额运行。集群管理 schema 8 使用 `workload.governance.queued_queries`
观察实际排队。仓外监控和探针也要同步更新。分布式计算失败后不会自动换轮，详见[单次执行与重提](queries.md#单次执行与重提)。

catalog 活动响应使用 schema 2。Exchange 发送指标和 DML 发布阶段同步改名，四个 Task 许可配置键保持不变。未结的 Iceberg 数据变更留在原进程核验，V4 证据不跨版本移交。详见[发送与发布观测](metrics-migration.md#发送与发布观测)。

按同一版本整组重启，或采用隔离的蓝绿部署。同步切换可执行文件、配置、管理读取器、监控及配置报告使用方。按资源路径核对 schema，再解析管理数据。配置预览读取器应使用 schema 2。指标按迁移后的家族和标签更新查询，详见 [指标迁移表](metrics-migration.md)。
