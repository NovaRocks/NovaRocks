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

生产部署由一个 FE 和一个或多个 BE 进程组成。FE 负责 Trino HTTP 客户端和分布式协调，BE 负责执行。准备同一发布版本的二进制和每个实例的角色目录。单机试用可以将一份 FE 目录和一份 BE 目录交给 all-in-one supervisor。

- [分布式部署](distributed.md)
- [all-in-one 本地部署](standalone.md)
- [内部通信、JWT 与 TLS](internal-communication.md)
- [角色本地 Catalog 部署](catalogs.md)
- [可重建 FE 状态](disposable-frontend.md)
- [物化视图刷新、启动与升级](mv-management-continuation.md)
- [部署配置支持矩阵](config-support.md)

## 节点属性

在每份 `node.properties` 中设置独立的 `node.id`、数据目录 `node.data-dir` 和通告地址 `node.internal-address`。同一部署的所有角色共享 `node.environment`。`node.id` 标识安装实例，进程启动时另有独立身份。滚动修改 catalog 或进程配置时保持安装标识，并通过 FE 的放置就绪确认新进程交接。节点通告地址应能从使用该地址的角色访问。

## JVM 配置

可以保留从 Trino 带来的 `jvm.config`。NovaRocks 使用 Rust runtime。通过 `novarocks.properties` 管理进程资源，并在有效配置中查看内存保护的请求、实际保护及缺失项。百分比的基准随对应保护在配置报告中给出。

## 配置属性

在 `config.properties` 使用 Trino 的 `coordinator`、主 HTTP 端口和 catalog 设置，在 `novarocks.properties` 设置内部 RPC、FE 本机 SQL 及 FE StateStore。主 HTTP 提供 `/v1/info`、`/readyz` 等健康和管理能力。FE 的 `/cluster-readyz` 检查放置就绪。本机 SQL 使用 `novarocks.local-client.port`，要求本机 Host 和已配置的用户。在当前认证范围内，远端客户端无法提交 SQL。

节点外的存活探针可访问主监听的 `/v1/info`。固定非零端口的就绪检查可使用 Trino 484 的健康检查脚本。排空时 `/readyz` 返回未就绪，`/v1/info` 仍可用于观察 `SHUTTING_DOWN`。指标抓取携带 `X-Trino-User`。

一个部署内分发相同的内部通信共享秘密，在各角色目录中用 `${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}` 引用。按内部网络规划认证 h2c 或 TLS 1.3。BE 分别公布 Data 和 Control，FE 有一个接收 announce 和 report 的 RPC 入口。Trino 目录中的 `discovery.uri` 可以保留给 Trino。NovaRocks 的成员发现使用 BE 主动通告和 FE 的精确 heartbeat。

`secrets.toml` 可声明使用 `env` provider 的命名空间。示例以 `${ENV:变量名}` 引用当前角色的环境值，凭据只注入实际使用它的进程。

## 日志

`log.properties` 设置日志级别，`config.properties` 中的 `log.path` 设置文件目的地。启动时以 INFO 记录角色有效配置，缺失的缺省内存保护以 WARN 记录负责组件和恢复条件。使用 `--print-config` 可在启动前读取同一角色配置和诊断，敏感值在输出前脱敏。

## Catalog 属性

每个 FE 和 BE 准备自己的 `catalog/*.properties`、适用的 `novarocks/catalog-extensions/` 及角色凭据。用 `novarocks.catalog.skip-catalogs` 指定 JSON 字符串数组，保留原目录中由 NovaRocks 跳过的公开 catalog 文件。每个角色为每个 catalog 配置自己的访问身份。启用 vended 凭据时，实际执行的 BE 使用本地 catalog 身份从 REST 获取所需凭据。滚动部署时，为原版本和新版本分别保留符合放置条件的 BE。动态内存 catalog 适用于开发构建。

## 运行

以一次性角色目录为例，先给 `novarocks-fe.example/` 和 `novarocks-be.example/` 准备各自引用的环境值，再运行预检。使用一份 FE 和三份 BE 时，为每份 BE 分配自己的安装标识、数据根和端口。

```bash
cargo build --release -p novarocks-server
target/release/novarocks standalone --role fe --etc-dir ./novarocks-fe.example --print-config --format json
target/release/novarocks standalone --role be --etc-dir ./novarocks-be.example --print-config
target/release/novarocks --config-support
```

按分布式部署指南启动角色，观察每个角色的 `NOVAROCKS_READY`、FE 的放置就绪及实际 BE 数量，再经本机 SQL 入口执行 `SELECT 1`。all-in-one 启动命令见本地部署指南。

## 从 Trino 484 迁移

将手写目录或 Helm 渲染的 coordinator 和 worker ConfigMap 文件按角色保存。Helm chart 1.45.0 的目录包括公共 catalog ConfigMap，分别复制其中需要保留的文件到两类角色的 `catalog/`。对每份目录运行对应的 `standalone --role ... --etc-dir ... --print-config --format json`。

依照 `required_changes` 的操作、路径和键修改文件。默认 Helm 值会报告 `plugin.dir` 和显式 `query.max-memory`，FE 还会报告 `query.max-memory-per-node`。缺少共享秘密时补上 `internal-communication.shared-secret`，并把使用未注册 provider 的 `tpch` 与 `tpcds` 加到 `novarocks.catalog.skip-catalogs`。其他目录以实际输出为准。支持矩阵列出显式键的拒绝条件和可用角色。

另行准备本次部署的节点地址、标识、端口、数据根、FE StateStore 和 Provider 凭据。再次预检，逐项确认 `outcome=prepared`、被接受的无效果设置和缺失保护。每次只将已确认的角色目录配对部署。
