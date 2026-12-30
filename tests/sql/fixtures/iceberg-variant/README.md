# Iceberg Variant interoperability fixture

此正确性 fixture 的配方推荐 Iceberg Java 1.11.0 与 Spark 3.5，版本集中在 `docker/fixture-inputs/versions.json`。已有 Spark fixture 直接使用，不进行自动环境版本或 BOM 准入；实际 Java 写入与内容 oracle 仍须验证。Java API 创建 Variant/UUID 表；可选通用 reader 探针的既有观测限制见下文。
Spark SQL does not need to represent Variant values.

The protected product properties are reading externally authored unshredded and
shredded Variant, preserving ordinary struct identity, reading typed UUID and nested Variant values
after data writes, rejecting unsupported equality keys, and retaining supported DV/equality-delete behavior.
The existing NovaRocks-only tests cannot supply independent Variant files or an
independent reader, so a Java-backed SQL correctness fixture is the minimum
sufficient level. Expected values come from fixed Java construction inputs and
the Variant physical-type specification, not from NovaRocks output.

The Iceberg connector owns this fixture and its maintenance. Consumers are the
`java_variant_*`, `java_uuid_write`, and
`java_timestamptz_write_adaptation` cases in `iceberg-compatibility`, the three
`iceberg-dml/variant_*` cases, and `trino-interop/encoding-conformance`. Run the
affected SQL cases and System scenarios when changing the corresponding fixture mode; the full
independent type matrix is a separate validation boundary described below.

```bash
# Resolve the generated immutable fixture publication once before invoking consumers.
source docker/iceberg-rest/runtime/local/env.sh
receipt_parent="${XDG_STATE_HOME:-$HOME/.local/state}/novarocks/experiments/iceberg-variant"
mkdir -p "$receipt_parent"
out="$(mktemp -d "$receipt_parent/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")"
tests/sql/fixtures/iceberg-variant/run.sh \
  --mode unshredded --namespace iru9_example --table variants --output "$out"
```

Modes `unshredded`, `shredded`, `bounds`, `nested`, and `uuid`
create one new table. A creating mode accepts `--location` when its caller owns
an explicit S3 table location. `observe` prints sorted IDs through `IcebergGenerics`. For UUID and nested Variant tables it also verifies the typed row set after NovaRocks writes and checks the nested INT32 tag.
`unchanged` compares both the current snapshot and the physical object-store
`data/` listing with facts saved before the rejected operations. The shredded
mode supplies an explicit `VariantShreddingFunction`; its manifest omits Variant
bounds. The bounds mode retains and asserts real Java writer Variant bounds,
so the NovaRocks hint test cannot pass accidentally on a bounds-free file.

Cases that only need an empty Variant table create it through the REST catalog
with [`iceberg_table.py`](../iceberg_table.py) and do not use this fixture.

The encoding-conformance scenario creates both Java layouts inside its owned
REST scope. It captures the file and snapshot identity, consumes the complete
Trino result, checks the negotiated Variant binary against the declared Java
inputs, and cleans up through the scope owner.

Each run requires a fresh output directory. SQL consumers allocate it under the
existing XDG state experiment root; `IRU9_ARTIFACT_DIR` in the fixture script output
links retained Scala and Spark output to that case. The connector owner retains
failed and formally referenced inputs until their investigation and handoff are
complete; successful probes are not automatically deleted. It retains the exact generated Scala
script and complete Spark log, and succeeds only with `IRU9_FIXTURE_COMPLETE`.
Scala exceptions exit nonzero; Scala compilation errors are also caught by the
missing completion marker. Runtime versions are checked explicitly. SQL cases
use unique table names and drop their tables on success. Failed run artifacts
and tables remain for investigation under the runner's normal evidence policy;
the fixture does not purge shared storage or rewrite expected results.

The full independent footer/type matrix and Spark row/vectorized interoperability
matrix were explicitly waived for IRU-9 on 2026-10-15. They are not implemented or
claimed by this fixture. Focused data/equality writer tests independently inspect
Parquet footer annotations with parquet-rs; this fixture retains the independent
Java Variant read/write and no-side-effect checks.

此前 fixture 镜像的通用 Java Variant reader 已观测到以下失败；该历史观测不证明任意现有机器的当前状态：
`NoSuchMethodError: commons.lang3.stream.Streams.of(Iterable)`. `observe` remains
an explicit independent probe and is not called by the default SQL cases while
the approved independent-read exception applies. No implicit host Maven jar or
classpath override is used. Generation receipts depend on successful Java writes,
actual writer metrics/bounds, and catalog publication; NovaRocks reads the fixed
fixture values in the SQL cases.

### Spark 端点与收尾

先按 [Iceberg fixture 文档](../../../../docker/iceberg-rest/README.md) 准备服务。
Spark 读取所选项目的配置，在调用者传入的 namespace 处理具名表。容器内 owner
负责 Spark 进程组的终止与实际 wait。调用者负责自己创建的表与 namespace。
