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

# NovaRocks

NovaRocks is a Rust analytical query engine. Its production runtime is
the FE/BE role model. The `standalone` command starts a `fe` or `be` role,
or supervises both through `all-in-one` for local development.

- `fe` owns the Trino HTTP SQL entrypoint, planning, and distributed coordination.
- `be` owns local fragment execution and the gRPC boundary.
- `all-in-one` is a test and local-development convenience. It keeps the FE/BE
  application boundary rather than adding a direct-call shortcut.

The binary's sealed Connector manifest retains Iceberg and Paimon. Iceberg
supports the existing read/write surface. Paimon catalog configuration and
projection remain available, while catalog browsing and reads return
`Unsupported`; Paimon is excluded from the pure program catalogue. Restoring
reads requires paimon-rust and its dependencies to support Arrow 60 and zstd
0.14, and the authorized-read boundary in
[ADR-0138](docs/adr/ADR-0138-vendored-paimon-read-host-patch.md) to be satisfied
again; see [ADR-0204](docs/adr/ADR-0204-upstream-iceberg-backports-and-provider-suspension.md). The
StarRocks connector source is retained only as retired reference code: it has no
active read capability, and Server rejects legacy `[connector.starrocks]`
configuration.

NovaRocks is still experimental and is not production-ready. It is useful for
iterating on distributed execution, connector, and Iceberg semantics and for
running local SQL experiments on macOS/Linux.

## Current Scope

Implemented or actively exercised areas include:

- Distributed runtime entrypoints:
  - FE SQL and coordinator services
  - BE gRPC fragment and exchange services
- Rust execution stack:
  - thrift-plan lowering
  - Arrow `RecordBatch` / `Chunk` processing
  - pipeline drivers, dependencies, and scheduling
  - exchange, result buffering, runtime filters, and cache plumbing
- Standalone SQL stack:
  - StarRocks-oriented SQL parsing and analysis
  - SQL planner/codegen into NovaRocks execution plans
  - Trino HTTP statement entrypoint
  - SQL test runner integration
- Catalog and connector work:
  - Iceberg catalogs: REST for reads and writes, Hive Metastore for reads
  - Iceberg SELECT, INSERT, DELETE, UPDATE/MERGE-related mutation flows, schema
    changes, refs, and compaction experiments
  - Iceberg-backed materialized-view lifecycle work
  - Paimon registration, catalog configuration, and projection retained with
    catalog browsing and reads suspended

Known limits:

- This repository is still research/experimental code.
- Most code has been AI-assisted and has not gone through production-grade
  validation.
- Share-nothing mode is not supported; share-data style storage is the main
  target.
- Some Iceberg features are phase-based and may have narrow contract support
  rather than full upstream feature parity.

## Architecture

Application ownership, dependency direction, logical-execution lifecycle and
the separation between responsibility, output, and resource release are
described in the [application domains guide](docs/guides/architecture/application-domains.md).

### Coordinator and Worker Roles

```text
SQL client / Trino CLI
  `- Trino HTTP protocol
       v
  NovaRocks coordinator
       v
  frontend coordinator + SQL compiler
       v
  gRPC fragment submission
       v
  NovaRocks worker
       v
  Arrow execution pipeline + external connectors
```

## Design Principles

- **Role boundaries are explicit.** FE owns SQL admission and global
  coordination; BE owns local execution. `all-in-one` preserves those owners.
- **Arrow-first execution.** NovaRocks uses Arrow `RecordBatch` wrapped as
  `Chunk` as the in-memory batch format.
- **Protocol and execution stay separated.** gRPC is the FE/BE process
  boundary; execution semantics remain in Rust application owners.
- **Fail fast on unsupported semantics.** Ambiguous or unsupported plan/SQL
  behavior should return explicit errors instead of silently falling back.
- **Connector-backed storage semantics.** DDL/DML routes through
  external catalog/provider and Iceberg write contracts instead of hard-coding storage
  behavior into the SQL server.
- **Match the industry balance.** Prefer proven solutions from mature engines
  such as Trino, Databend and RisingWave. Do not build guarantees, accounting
  precision, tracking or limits stricter than theirs unless a concrete benefit
  is argued and accepted, and give every hard limit a stated basis. Query
  results, type metadata and failure semantics stay exact.

## Prerequisites

- Rust toolchain from `rust-toolchain.toml`
- A platform C toolchain required by Rust dependencies
- `rustc` / `cargo` 1.92.0 or newer

## Build

```bash
# debug mode (default)
cargo build -p novarocks-server

# release mode
cargo build --release -p novarocks-server
```

Build artifacts:

- debug: `./target/debug/novarocks`
- release: `./target/release/novarocks`


## Configuration

Use the [coordinator example](novarocks-coordinator.example) and [worker example](novarocks-worker.example)
as starting points. Each role reads `config.properties`, `node.properties`,
and the optional NovaRocks settings in `novarocks.properties` from its own
directory. Install static Iceberg catalogs under each role's `catalog/` and
supply each process with its own credentials. Catalog versions and verified
worker membership determine where the coordinator can place fragments.

The coordinator uses SQLite for local application state. Its default path is
`novarocks/coordinator-state.sqlite` under the launcher's selected data directory. The
application policy and physical SQLite transaction limits have separate keys
under `novarocks.application.state-store-policy.*` and
`novarocks.state-store.limits.*`. Configure RPC trust with the same
`node.environment` and a securely provisioned
`internal-communication.shared-secret` for all roles in a deployment.
[Catalog deployment](docs/guides/deployment/catalogs.md) · [RPC trust](docs/guides/deployment/internal-communication.md)

## Run

### Coordinator and workers

A role directory's `coordinator` property selects the role. Installations
provide `bin/launcher` and `bin/novarocks` as entry points to the same program.

```bash
bin/launcher run --etc-dir /etc/trino
bin/launcher status --etc-dir /etc/trino
```

Use `--print-config --format json` with `run` to inspect a directory before launch.
The [deployment guide](docs/guides/deployment/README.md) covers packaging,
background management and both log destinations.

For the local examples, provide one random shared secret to both roles.

```bash
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET="$(openssl rand -hex 32)"

# One process that supervises the normal FE and BE role runners.
cargo run -p novarocks-server -- all-in-one \
  --coordinator-etc-dir ./novarocks-coordinator.example --worker-etc-dir ./novarocks-worker.example

# In separate terminals, run the coordinator and worker.
cargo run -p novarocks-server -- run --etc-dir ./novarocks-coordinator.example
cargo run -p novarocks-server -- run --etc-dir ./novarocks-worker.example
```

Connect with the Trino CLI:

```bash
trino --server http://127.0.0.1:8080 --user root
```

The FE local SQL listener binds to `127.0.0.1`. The FE READY line reports its
actual `trino_port`, the process ID, and the distinct main `http_port`. Send
client SQL to the local listener. Use the main listener for health probes and
management reads with an `X-Trino-User` header.
`query.max-length` counts UTF-16 code units and defaults to 1,000,000.
会话上下文使用 `USE <catalog>.<schema>`，已有 catalog 时也可使用 `USE <schema>`。
已登记属性使用 `SET SESSION query_timeout = N`、`SET SESSION group_concat_max_len = N`
等写法；值按属性声明接受类型正确的常量表达式，未知属性明确拒绝。会话属性的声明、求值与
所有权见 [ADR-0222](docs/adr/ADR-0222-session-property-declarations-and-required-constant-evaluation.md)。

## Local Iceberg REST + MinIO + Spark Environment

`docker/iceberg-rest/` 为开发与 CI 提供版本化 fixture。相同输入复用一个对象存储/catalog 实例，输入变化允许新旧版本并存；对象存储可供多个 catalog 使用。owner 预留实际服务端口，不使用固定 host 端口或固定共享 Compose 项目。

先启动/附着，再一次性解析 publication 并读取生成配置：

```bash
docker/iceberg-rest/up.sh
fixture_publication="$(python3 -c 'from pathlib import Path; print(Path("docker/iceberg-rest/runtime/current/published").resolve(strict=True))')"
source "$fixture_publication/env.sh"
```

`runtime/current` 只是定位器，入口中的 `published` 是绑定与全部配置的唯一原子提交点。`NOVA_ENV_REST_ENV_FILE`、FE/BE 配置、runner 配置及 Spark defaults 都指向这次 publication；`NOVA_ENV_RUNTIME_DIR` 是 SQLite 等稳定运行数据目录。消费者不能据此拼接 `env.sh`，也不能混用两次 publication 的变量。

Codex setup 的 `up.sh --prepare-only` 不调用 Docker；有保存的 ready 记录时恢复该入口，否则发布没有端点/镜像的 unbound。该 ready 状态不是健康证明，运行前仍需正常 up。输入须由 `docker/fixture-inputs/provision.sh` 显式供给；verify/测试不下载、pull 或构建。BOM 缺失/无效返回 75，CI 报 BLOCKED；owner 端口与身份失败报 VERIFY FAILED。

启动前可用 `--print-config --format json` 检查角色目录和必改项。完整流程见[部署指南](docs/guides/deployment/README.md)及[配置支持矩阵](docs/guides/deployment/config-support.md)。

常用输出是 `NOVA_ENV_OBJECT_STORE_RUNTIME`、`NOVA_ENV_CATALOG_RUNTIME`、`NOVA_ENV_COMPOSE_PROJECT`、`AWS_S3_ENDPOINT`、`NOVAROCKS_ICEBERG_REST_URI`、`NOVAROCKS_COORDINATOR_ETC_DIR`、`NOVAROCKS_WORKER_ETC_DIR`、`NOVAROCKS_SQL_TEST_CONFIG` 和 `NOVAROCKS_SPARK_DEFAULTS`。Spark 容器使用生成的网络端点，NovaRocks 使用生成的 host 端点。

```bash
NO_PROXY=127.0.0.1,localhost \
cargo run -p novarocks-server -- all-in-one \
  --coordinator-etc-dir "$NOVAROCKS_COORDINATOR_ETC_DIR" --worker-etc-dir "$NOVAROCKS_WORKER_ETC_DIR"

NOVA_ENV_REST_ENV_FILE="$NOVA_ENV_REST_ENV_FILE" \
  docker/iceberg-rest/spark-sql.sh "$NOVAROCKS_SPARK_V3_SMOKE_SQL"

cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg-compatibility --mode verify --cluster-mode cross-process --cluster-size 3
```

显式 worktree 解绑用 `down.sh --runtime-only`；加 `--purge` 才清理全部历史数据位置，全部成功后才释放引用。共享服务 stop/delete 按精确 runtime ID 管理；force catalog 删除仅条件解绑目标，保留数据引用。对象存储任何删除都受引用保护，HMS 等外部连接须先退出。首次新对象存储会重建 benchmark READY 数据。

旧 `nr-iceberg-rest` / `nr-iceberg-hive` 及其卷保留，不自动迁移或删除；用户确认旧消费者退出和数据保存后另行安排退役。详见 [fixture 操作说明](docker/iceberg-rest/README.md) 与 [ADR-0165](docs/adr/ADR-0165-versioned-fixture-runtime-ownership.md)。

## SQL Regression Tests

SQL runner 的全部会话经 Trino HTTP 协议连接 NovaRocks FE，结果保存完整类型与规范文本。配置使用 [cluster] 的 host、trino_port、user；生成环境导出 NOVA_ENV_TRINO_PORT，命令行覆盖为 --trino-port。格式与迁移规则见 [SQL README](tests/sql/README.md#golden-格式)。

```bash
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --suite <suite> \
  --mode <verify|record> \
  --query-timeout 60 \
  -j 4
```

When using the generated local environment:

```bash
source docker/iceberg-rest/runtime/current/env.sh
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --suite iceberg \
  --mode verify
```

Common suites include `ssb`, `tpc-h`, `tpc-ds`, `cte`, `join`, `filter`,
`sort`, `iceberg`, and `iceberg-rest`.

## Development Workflow

### Development

The root workspace builds the FE/BE runtime, the Iceberg Connector, and
the suspended Paimon Connector contract and binding crate without a StarRocks
server toolchain. The retired
StarRocks connector crate is not part of the Server provider manifest.

```bash
cargo fmt --all
cargo clippy --workspace --all-targets
cargo build --workspace
cargo test --workspace
```

`--workspace` matters: the root manifest sets `default-members =
["novarocks-server"]`, so without it these commands cover only the server
package and every other member's tests are skipped.

Use targeted package tests while iterating on a workspace crate:

```bash
cargo test -p novarocks
cargo test -p novarocks-native-adapter
cargo test -p novarocks-server
```

Tests are layered by owner. Pick the layer that owns what you changed:

| Layer | Entry point |
| --- | --- |
| Owner-local component tests | `cargo test -p <crate>` |
| SQL / result / plan-shape contracts | `novarocks-sql-test` runner, see `tests/sql/README.md` |
| Real 1FE+3BE lifecycle, faults, recovery | `cargo run -p novarocks-system-test-cli -- --list` |
| Server binary composition, readiness, signal | `cargo test -p novarocks-server --test server_binary_smoke` |
| Process, log and TCP-port mechanics | `cargo test -p novarocks-test-support` |

## License

Apache License 2.0. See `LICENSE.txt`.
