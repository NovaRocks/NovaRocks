# Paimon 外部只读 fixture

默认 CI 只运行离线合同测试。SQL 和 System 的产品场景需显式选择。真实发布由独立控制器显式调用，需要专用 Spark 镜像和私有 MinIO 前缀。

这个目录用 Apache Spark 3.5.3 与 Apache Paimon 1.3.1 写出 PAI2 的只读验收数据。Spark 负责写入和直接读取 oracle；NovaRocks 后续只消费已发布的 Paimon warehouse，因此不会用待测 Rust reader 自写自验。

## 推荐输入与保留的配方

软件版本、平台和构建配方统一读取 [versions.json](../fixture-inputs/versions.json)。当前推荐 Spark 3.5.3、Paimon 1.3.1，writer 配方只声明 Linux/amd64。其他平台不自动仿真。

已有 writer 镜像直接使用，不做 digest、BOM、软件版本或整机健康检查。确实缺失时使用统一 builder 按推荐创建；Maven JAR 的长度和 checksum 仍用于实际构建输入完整性。已有损坏、状态未知或获取失败时保留错误，交人工维护，不自动覆盖、换版本或回退来源。

```bash
# Explicit preparation of retained inputs; this does not enable Paimon tests.
docker/fixture-inputs/provision.sh --consumer derived:paimon-writer --platform linux/amd64
# Optional explicit transport selection; recommended versions remain unchanged.
docker/fixture-inputs/provision.sh --consumer derived:paimon-writer --platform linux/amd64 \
  --image-source paimon-spark-base=dockerproxy.net/apache/spark
```

writer 使用独立镜像与一次性容器，不向共享 Iceberg Spark 安装 JAR。数据 SQL、oracle、原 producer 事实、warehouse 与 READY 内容校验继续由本 fixture 维护，不能用推荐环境值替代。warehouse 仅限原 run 的准确对象前缀，不能扩大到共享 benchmark 或任意清理目标。

## 准备数据

按 [共享 fixture 的准备文档](../iceberg-rest/README.md) 启动 MinIO 和容器网络，再使用以下显式数据生成流程。已有服务可复用。

生成器会直接检查 Parquet 和 ORC footer 与 Avro OCF header；运行它的 Python 环境必须安装 [requirements.txt](requirements.txt) 中固定版本的 `pyarrow` 和 `fastavro`。

```bash
source docker/iceberg-rest/runtime/local/env.sh
docker/paimon-read/prepare.sh \
  --run-id "$PAI_RUN_ID" \
  --output-dir "$PAI_REPORT_ROOT/fixture"
```

默认推进到 `schema`。快照隔离场景可以建立明确的外部 barrier：

```bash
docker/paimon-read/prepare.sh \
  --run-id "$PAI_RUN_ID" \
  --output-dir "$PAI_REPORT_ROOT/fixture" \
  --stop-after s1

# NovaRocks 开始读取 S1 后，再由外部控制推进：
docker/paimon-read/prepare.sh \
  --run-id "$PAI_RUN_ID" \
  --output-dir "$PAI_REPORT_ROOT/fixture" \
  --stop-after s2
```

阶段顺序固定为 `s1 → s2 → compacted → schema`。每个阶段必须为全部表发布 snapshot、schema、file 与 manifest 汇总 marker，并证明规定的 snapshot/schema/compaction 转换。对已经发布的同一 run 重复调用是幂等的；复用或继续推进前，生成器会重新读取 MinIO，并逐项比较 `objects.json` 中的 key、size 和 ETag。向后请求会复用较新的 READY，向前推进只执行尚未完成的阶段。阶段失败不会发布 READY。所有在途读者和写者退出后，使用原目录显式清理，再用新目录从 S1 重建。缺少失败库存或发现漂移时停止，由样本维护者核对。

只检查版本、路径和 SQL 渲染时可使用 `--dry-run`。它不调用 Docker，也不会发布 READY：

```bash
docker/paimon-read/prepare.sh \
  --run-id dry-run \
  --output-dir "$PWD/logs/experiments/paimon-dry-run" \
  --stop-after schema \
  --dry-run
```

## 交接约定

环境 ID、run ID 和配方 SHA-256 绑定唯一前缀与目录。每个调度者共享同一主机和 XDG_STATE_HOME。跨主机需要调度层互斥。运行中和历史屏障的文件保留至所有读者确认结束。读者记录 READY 摘要和已固定的逐表快照后才放行写者。仅渲染使用空目录。交付格式 2 支持推进，旧格式只允许原清单核验和回收。

| 阶段 | 可观察的变化 |
| --- | --- |
| s1 | 初始数据，empty_append 无快照。orders 同日两个文件各含一份订单 1，另有 NULL、未命中值和异日行。split_scale 取 0 到 4095，按余数分 32 区。 |
| s2 | append_none 和 append_partitioned 追加，七张主键表增写或删除。pk_all_deleted 有快照且零行。pk_sequence 的键 5 先写序列 10，再在新文件写 9，完整行只见 10。 |
| compacted | pk_default、pk_sequence、pk_composite、pk_date_decimal、pk_no_stats 必须出现新压实提交、层级变化和文件替换，行集保持。 |
| schema | schema_evolution 更改字段并增写。append_rename 只将 old_name 改为 name，列 ID、顺序、类型、数据快照和文件保持。 |

其余表的数据快照不变。每阶段以 UTC 执行，按规范 JSON 字节排序比较含类型、NULL 和重复次数的完整行。规模表单独核对总行数、分区、边界与求和。镜像 ID 和实际运行输入随证据保存，不能从镜像别名推断软件版本。

## 数据与 oracle

fixture 覆盖以下外部写入事实：

- 无 bucket 与固定 bucket 的 append 表、分区表、空表和多次 commit；
- Parquet 的 uncompressed、Snappy、Zstd、LZ4 写入，以及 Avro manifest 的 null、Snappy、Zstandard codec；
- 固定 bucket 和动态 bucket 的 `deduplicate` 主键表；
- 跨文件 upsert、Spark `UPDATE`、row-kind delete、单一整数 `sequence.field`、复合键和分区键；
- 未 compact 的多层输入与外部 full compaction 后的等价关系；
- field ID 保持不变的 rename/reorder、nullable 增列、非键列删除，以及同一读取视图中的历史 schema 文件；
- 首期支持的标量类型、边界值与 null 语义；
- `orders_change` 的 S2 更新和删除应来自独立文件。压实前后只剩 (1,50)、(3,10)。`orders` 是保留重复行的独立追加表。
- `mixed_append` 先写 Parquet，再写 ORC。检查当前文件集和实际条带数。只出现一个条带时，跨条带验证仍为 NOT_RUN。
- `pk_first`、`pk_partial`、`pk_history` 和 `negative_time` 分别覆盖首行、部分更新、长序列与纪元前时间。开启删除向量的表还需核对 SDK Split 的实际删除关联。
- ORC/Avro 数据文件、deletion vectors、aggregation merge、嵌套类型、TIMESTAMP_LTZ 等格式探测表，名称沿用历史配方，支持程度由读者独立验证。

每个阶段都运行排序后的完整 relation SELECT，并把带 `NR_ORACLE` 前缀的 JSON 行与 `expected/*.json` 精确比较。COUNT 只用于空表和旧值零命中补充断言。Spark 同时输出 `NR_SNAPSHOT`、`NR_SCHEMA`、`NR_FILE` 和 `NR_MANIFEST` 记录；它们连同 MinIO 对象清单写入阶段产物。

成功目录包含：

- `manifest.json`：版本、SHA、warehouse、最后阶段、对象规模和所有本地产物摘要；不含访问密钥；
- `READY`：`manifest.json` 的精确 SHA-256；仅在 writer、oracle、自检和对象清单全部完成后原子发布；
- `stages/*.json`、`logs/*.log`、`rendered/*.sql`、`objects.json`：原始阶段证据；日志和命令失败在输出到终端或写盘前按当前凭据值脱敏；
- `formats.json`：直接从远端对象读取的 Parquet footer codec、混合表的 ORC 条带数与行数、Avro OCF header codec 证据；
- manifest 内的 catalog 字段保存静态仓库和角色绑定引用，不提供动态注册 SQL。
- `base-server/` 和 `sql-runner.toml` 保存本次发布的 FE 角色输入和 SQL runner 配置。凭据值替换为 `${ENV:...}` 引用，发布 READY 前扫描产物并拒绝可见的凭据值。各角色分别绑定存储凭据。

验证本地产物摘要：

```bash
python3 docker/paimon-read/fixture.py verify \
  --output-dir "$PAI_REPORT_ROOT/fixture"
```

## 精确清理

清理命令只接受已发布或已记录失败库存的 warehouse，不接受任意 S3 URI：

```bash
docker/paimon-read/cleanup.sh \
  --run-id "$PAI_RUN_ID" \
  --output-dir "$PAI_REPORT_ROOT/fixture"
```

脚本会再次校验 READY、全部本地产物摘要、run ID 和允许的 prefix 形状，再把远端 key、size、ETag 与发布清单或失败时固化的库存精确比较。只有完全一致才删除该 prefix。删除开始前撤下 READY，确认 prefix 已空后写入 `CLEANED`。重复、串错 run 或被外部修改的 prefix 都会失败，不会扩大删除范围。

## 轻量检查

不启动 Docker 或 Cargo 的合同测试为：

```bash
docker/paimon-read/tests/run.sh
```

### 端点与对象范围

准备和清理读取所选的普通 env 文件。用 `--env-file` 指定已有环境时，该文件提供
MinIO 端点和凭证、Compose 项目及网络。writer 容器只使用已供给的镜像。每个 run
使用自己的 warehouse 前缀，清理前按该次 manifest 核对实际对象。

`tests/test_runtime_binding.py` 验证端点校验、独立的前缀和按实际清单回收。
Paimon SQL 和 System 用例由原生声明列出。执行前按 [SQL 套件](../../tests/sql/correctness/paimon/README.md) 和 [System 指南](../../tests/system-test-runner/README.md) 核对所需发布阶段。

The S1 writer retains the snapshot of `append_rename` under the main-branch
tag `before_rename`. Every publication checks the tag against its snapshot and
records the numeric ID, schema ID and UTC millisecond instant in
`formats.json` under `history`. Use the schema-stage publication for
historical queries. Rebuild older publications that lack this receipt.

## Explicit Hive Metastore comparison

Use the generated Hive and MinIO environment described in
[the HMS protocol instructions](../iceberg-hive/README.md), including the
4.0.1 service and offline build image. The helper starts an isolated service.
Spark writes four disjoint tables. A fixture-only Hive administrator registers
the locations using the standard Paimon class names and reads the descriptors
back. This tests independent registration. Automatic registration by a
production HMS writer needs separate coverage.

```bash
base=$(mktemp -d)
args=(--env-file "$NOVA_ENV_REST_ENV_FILE" --run-dir "$base/service")
python3 docker/paimon-read/hms_fixture.py prepare "${args[@]}"
export NOVAROCKS_PAIMON_HMS_MANIFEST="$base/service/manifest.json"
python3 docker/paimon-read/hms_fixture.py verify "${args[@]}"
# Run connector/paimon-hms with the same access and secret key inputs.
# For a separate live query, issue redirect only after capturing its input.
# python3 docker/paimon-read/hms_fixture.py redirect "${args[@]}"
python3 docker/paimon-read/hms_fixture.py cleanup "${args[@]}"
```

Retire the service even after failure. The owner is recorded before startup.
Cleanup verifies the original environment, service owner and object inventory.
The named catalog points at the Filesystem control table. Redirect installs a
different table with matching field IDs and snapshot number without moving files.
