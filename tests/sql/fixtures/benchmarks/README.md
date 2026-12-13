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

# Benchmark Data Bootstrap

This directory contains source-controlled scripts for standard benchmark data
bootstrap. Large generated data is not stored in git.

Generated local outputs are ignored under:

- `cache/`
- `generated/`
- `parquet/`

## Scope

The bootstrap path supports these standard benchmark data sets:

- SSB SF1 through `ssb-dbgen`
- TPC-H SF1 through `tpch-dbgen`
- TPC-DS 1GB through `dsdgen`

Spark producer 从配置所选的 Spark 容器读取访问材料，bootstrap 不把凭证拼入 Spark 命令行。`NOVAROCKS_BENCHMARK_SPARK_MEMORY` 可显式设置当前环境所需的 driver/executor heap；它不改变数据规模、p4布局、fixture key判据或结果oracle。

Benchmark data must come from standard generators. Spark is only used to
convert generated pipe-delimited raw files into Iceberg tables. TPC-H and
TPC-DS schemas are parsed from the generator-provided DDL files so table
definitions stay aligned with the pinned generator revision.

The Spark conversion pins Parquet row group and page sizing. This keeps the
generated benchmark files close to the physical layout expected by the current
reader and avoids pathological tiny-page scans from Spark defaults.

The standard SF1/1GB fixture also pins the tested `p4` table layout:

| Suite | Tables | Range partitions | Target file size |
|---|---|---:|---:|
| SSB | `lineorder` | 4 | 64 MiB |
| TPC-H | `lineitem` / `orders` | 4 / 1 | 256 MiB |
| TPC-DS | `store_sales`, `catalog_sales`, `web_sales` / `inventory` | 4 / 1 | 256 MiB |

These values are part of the immutable fixture contract. Changing them creates
a new fixture key; it never mutates or deletes an existing READY fixture.

## 显式准备和深检

先按 [共享 fixture 文档](../../../../docker/iceberg-rest/README.md) 启动 MinIO、REST 和 Spark。
在同一工作树生成三个标准比例的 resolver 输入。

```bash
fixture=docker/iceberg-rest
python3 "$fixture/generate-config.py" --dataset ssb=1 --dataset tpc-h=1 --dataset tpc-ds=1GB
source "$fixture/runtime/local/env.sh"
producer=tests/sql/fixtures/benchmarks/bootstrap_benchmark_data.sh
for dataset in ssb:1 tpc-h:1 tpc-ds:1GB; do
  suite="${dataset%:*}"
  scale="${dataset#*:}"
  spec="$fixture/runtime/local/datasets/$suite-$scale.json"
  "$producer" --suite "$suite" --scale "$scale" --resolved-dataset "$spec" --ensure
  "$producer" --suite "$suite" --scale "$scale" --resolved-dataset "$spec" --check
done
```

环境中的 Compose 与 Spark 配置决定实际客户端指向。供给者自行保管 staging 的数据和发布标记。
现有数据可按同一 resolver 合同显式导入。导入完整对象后运行独立 `--check`，核对完成标记、
manifest、metadata 和统计对象。producer 完成检查后以普通 PUT 发布 READY。

## 通过 SQL runner 读取 READY 数据集

生成的 `[prepared_datasets."<suite>"]` 按比例指定 resolver 文件。手写相同 TOML
时，输入路径可相对该 TOML。真实验证使用 1FE+3BE 和准备好的 runner、Server。

```bash
"$sql_runner" --config "$NOVAROCKS_SQL_TEST_CONFIG" --suite tpc-h --include-explicit \
  --cluster-mode cross-process --cluster-size 3 --cluster-launch-profile performance --mode verify
```

消费者按所选比例读一次 READY，绑定同一个响应给出的准确 warehouse 与 manifest。
通过共享 stock REST 在独立 schema 注册表，读取实际 SQL 数据并对比原 golden。
收尾以实际 REST 登记列表为准。解除登记省略 purge，之后通过 SQL RESTRICT 删除空 schema。
READY schema 独立于普通前缀 CASCADE。发布内容按独立的保留安排保护，以便已绑定的调用完成读取。

## Manual Generator Cache Recovery

Generator cache is recoverable from the pinned standard generator archives in
`benchmark_tools.toml`. For SSB:

```bash
mkdir -p tests/sql/fixtures/benchmarks/cache
curl -fsSL \
  https://github.com/greenlion/ssb-dbgen/archive/d006a6c49ff1a145a7d4ac7d837427627b213091.zip \
  -o tests/sql/fixtures/benchmarks/cache/ssb-dbgen-d006a6c49ff1a145a7d4ac7d837427627b213091.zip
```

Expected SHA-256:

```text
fe38fc04bfffec954dd9a5264be295768edc2227fbafc2cb58fa7ca3ad459f3d
```

Verify the cached archive:

```bash
shasum -a 256 tests/sql/fixtures/benchmarks/cache/ssb-dbgen-d006a6c49ff1a145a7d4ac7d837427627b213091.zip
```

TPC-H and TPC-DS archives are pinned by commit and downloaded from GitHub
`codeload` URLs; their expected hashes are recorded in
`tests/sql/fixtures/benchmarks/benchmark_tools.toml`.

## Dry Run

`--dry-run` 展示选中 resolver 的具体路径。调用方式与准备命令一致，将
`--ensure` 改为 `--dry-run`。深检、SQL 读回和清理各自需要相应的实际调用。
