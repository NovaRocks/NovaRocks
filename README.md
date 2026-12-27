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

NovaRocks is an experimental analytical SQL engine written in Rust. A coordinator
plans queries from Trino clients and workers execute them against shared storage.

**[Documentation · 中文手册](docs/guides/README.md)** · [用户手册](docs/guides/zh/user-guide/README.md) · [开发者手册](docs/guides/zh/developer-guide/README.md) · [全部文档](docs/README.md)

## Runtime

- `coordinator` (FE) owns the Trino HTTP SQL entrypoint, planning, and distributed coordination.
- `worker` (BE) owns local fragment execution and the gRPC boundary.
- `all-in-one` supervises both normal roles for local testing with a pair of role directories.

The binary's sealed Connector manifest retains Iceberg and Paimon. Iceberg
supports the existing read/write surface. Paimon catalog configuration and
projection remain available, while catalog browsing and reads return
`Unsupported`; Paimon is excluded from the pure program catalogue. Restoring
reads requires paimon-rust and its dependencies to support Arrow 60 and zstd
0.14, and the authorized-read boundary in
[ADR-0138](docs/adr/ADR-0138-vendored-paimon-read-host-patch.md) to be satisfied
again; see [ADR-0204](docs/adr/ADR-0204-upstream-iceberg-backports-and-provider-suspension.md). The
StarRocks connector source remains available for reference. The Server
connector manifest exposes no StarRocks reads.

NovaRocks is still experimental and is not production-ready. It is useful for
iterating on distributed execution, connector, and Iceberg semantics and for
running local SQL experiments on macOS/Linux.

## Current Scope

Implemented or actively exercised areas include:

- Distributed runtime entrypoints:
  - FE SQL and coordinator services
  - BE gRPC fragment and exchange services
- Rust execution stack:
  - compiled physical plans and worker-local pipelines
  - Arrow `RecordBatch` / `Chunk` processing
  - pipeline drivers, dependencies, and scheduling
  - exchange, result buffering, runtime filters, and cache plumbing
- SQL frontend:
  - Trino SQL parsing and semantic analysis
  - logical optimization and distributed physical planning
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
described in the [application domains guide](docs/guides/zh/developer-guide/architecture/application-domains.md).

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
  external catalog/connector and Iceberg write contracts instead of hard-coding storage
  behavior into the SQL server.
- **Match the industry balance.** Prefer proven solutions from mature engines
  such as Trino, Databend and RisingWave. Do not build guarantees, accounting
  precision, tracking or limits stricter than theirs unless a concrete benefit
  is argued and accepted, and give every hard limit a stated basis. Query
  results, type metadata and failure semantics stay exact.

## Prerequisites

- Rust toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml)
- A platform C toolchain required by Rust dependencies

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

The coordinator reads materialized views from the lake. The in-memory rewrite
index starts empty after each restart. Remove `novarocks.state-store.*` and
`novarocks.application.state-store-policy.*` from role configurations before
upgrading. Both roles reject these keys. Existing SQLite files remain untouched.

Configure RPC trust with the same
`node.environment` and a securely provisioned
`internal-communication.shared-secret` for all roles in a deployment.
[Catalog deployment](docs/guides/zh/user-guide/configuration/catalogs.md) · [RPC trust](docs/guides/zh/user-guide/security/internal-communication.md)

## Run

[Run your first query without a data lake](docs/guides/zh/user-guide/getting-started/README.md) using two local role directories and the Trino CLI. The examples below include a lake catalog.

### Coordinator and workers

A role directory's `coordinator` property selects the role. Installations
provide `bin/launcher` and `bin/novarocks` as entry points to the same program.

```bash
bin/launcher run --etc-dir /etc/trino
bin/launcher status --etc-dir /etc/trino
```

Use `--print-config --format json` with `run` to inspect a directory before launch.
The [deployment guide](docs/guides/zh/user-guide/deployment/README.md) covers packaging and scaling. See [process management](docs/guides/zh/user-guide/administration/launcher.md) for background operation and both log destinations.

Both example directories include a `lake` catalog. First
[prepare the local Iceberg services](docker/iceberg-rest/README.md#从新工作树准备共享环境).
Run the following commands from the repository root. Choose one launch mode.
The generated environment file provides the endpoint, credentials and shared
secret for this worktree.

For local testing, run both roles under one supervisor.

```bash
source docker/iceberg-rest/runtime/local/env.sh
cargo run -p novarocks-server -- all-in-one \
  --coordinator-etc-dir ./novarocks-coordinator.example --worker-etc-dir ./novarocks-worker.example
```

For independent processes, start the coordinator in the first terminal.

```bash
source docker/iceberg-rest/runtime/local/env.sh
cargo run -p novarocks-server -- run --etc-dir ./novarocks-coordinator.example
```

Once the coordinator is ready, start the worker in a second terminal using
the same environment file.

```bash
source docker/iceberg-rest/runtime/local/env.sh
cargo run -p novarocks-server -- run --etc-dir ./novarocks-worker.example
```

Connect with the Trino CLI:

```bash
trino --server http://127.0.0.1:8081 --user root
```

Use the FE primary listener for SQL, health probes and management reads. READY reports the bound `http_port` and/or `https_port`. The example trusts self-reported users. See [HTTPS and authentication](docs/guides/zh/user-guide/security/README.md#客户端身份与主监听) before allowing remote access.
`query.max-length` counts UTF-16 code units and defaults to 1,000,000.
会话上下文使用 `USE <catalog>.<schema>`，已有 catalog 时也可使用 `USE <schema>`。
可以用 `SET SESSION query_max_run_time = '60s'` 设置查询的最长运行时间。
属性值须为符合声明类型的常量表达式，未知属性会被拒绝。会话属性的声明、求值与
所有权见 [ADR-0222](docs/adr/ADR-0222-session-property-declarations-and-required-constant-evaluation.md)。

## Local Iceberg REST + MinIO + Spark Environment

The [local fixture guide](docker/iceberg-rest/README.md#从新工作树准备共享环境)
covers image preparation, shared services and worktree configuration.
The generated role directories use the `ice_rest` catalog and worktree-specific
ports. The checked-in examples above use `lake` and port 8081.

To use the generated directories, start the server from the repository root.

```bash
source docker/iceberg-rest/runtime/local/env.sh
NO_PROXY=127.0.0.1,localhost \
cargo run -p novarocks-server -- all-in-one \
  --coordinator-etc-dir "$NOVAROCKS_COORDINATOR_ETC_DIR" --worker-etc-dir "$NOVAROCKS_WORKER_ETC_DIR"
```

Use the coordinator port reported at startup. To run the Iceberg v3 Spark
example, run `docker/iceberg-rest/spark-sql.sh` in another terminal with the
same environment loaded. Follow the [cleanup instructions](docker/iceberg-rest/README.md#已准备的输入与实际清理)
to preserve shared services and data.

## SQL Regression Tests

The [SQL runner guide](tests/sql/README.md#原生运行与输入) shows how to prepare
the server and runner together, set `NOVAROCKS_BIN` and run a suite against a
fresh coordinator and three workers. The runner starts its own cluster.
See the [suite index](tests/sql/correctness/README.md) for coverage and the
[golden format](tests/sql/README.md#golden-格式) for expected results.

## Development Workflow

### Development

The root workspace builds the FE/BE runtime, the Iceberg Connector, and
the suspended Paimon Connector contract and binding crate without a StarRocks
server toolchain. Use the [test workflow](docs/guides/zh/developer-guide/testing/test-governance.md)
to prepare the workspace and run owner-specific tests.

```bash
python3 tools/ci/fmt-workspace.py --check
cargo clippy --workspace --all-targets --profile dev --locked --target-dir target -- -D warnings
tools/ci/dev-test.sh prepare "logs/dev-$(date -u +%Y%m%dT%H%M%SZ)/artifacts.json"
tools/ci/dev-test.sh test
tools/ci/dev-test.sh doc
```

For development, PR checks and manual regression, see the [verification workflow](docs/guides/zh/developer-guide/testing/workflow.md).

Tests are layered by owner. Pick the layer that owns what you changed:

| Layer | Entry point |
| --- | --- |
| Owner-local component tests | `tools/ci/dev-test.sh test -E 'package(=novarocks-worker-server)'` |
| SQL / result / plan-shape contracts | `novarocks-sql-test` runner, see `tests/sql/README.md` |
| Real 1FE+3BE lifecycle, faults, recovery | `cargo run -p novarocks-system-test-cli -- --list` |
| Server binary composition, readiness, signal | `tools/ci/dev-test.sh test -E 'package(=novarocks-server) & binary(=it) & test(/^server_binary_smoke::/)'` |
| Process, log and TCP-port mechanics | `tools/ci/dev-test.sh test -E 'package(=novarocks-test-support)'` |

## License

Apache License 2.0. See `LICENSE.txt`.
