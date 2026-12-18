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

# Catalog 接入

Catalog 决定 Iceberg 元数据如何发现和提交。当前 connector 的 `NovaRocksCatalogFactory::adopt` 按已经验证的配置选择 REST 或 Hive Metastore 实现，并保留当前 generation 已构造的唯一客户端。代码入口是 `novarocks/connector/iceberg/src/catalog/{factory,rest,hive}.rs` 与 `catalog_runtime.rs`；这份操作指南不再使用早期 PR 的完成度作为当前能力判断。

## REST 本地测试

`docker/iceberg-rest/` 提供 REST Catalog、MinIO、Spark fixture，供 `iceberg`、`iceberg-rest` 和 `iceberg-compatibility` 等 SQL 套件使用。共享 runtime 由单一机器 owner 管理，host 端口来自保存的机器配置；不要在 worktree 中固定写 `localhost:8181` 或 `9000`。

已有 fixture 直接使用，确实缺失时按中央推荐配方创建；不做自动 digest/BOM/版本/健康/能力预检。绑定并解析一次 publication：

```bash
# Prepare the shared project as described in docker/iceberg-rest/README.md.
source docker/iceberg-rest/runtime/local/env.sh
```

SQL runner 用本次 publication 的 REST endpoint、warehouse 和角色本地配置，在启动前为每个角色准备本轮需要的 catalog。直接启动生成的角色 TOML 时，使用同一 publication 内各自的 `catalog/` 和 `novarocks/` 目录。REST catalog 的 FE owner 保管每个 generation 的连接池与认证会话。BE 需要获取本机存储凭据时，在已安装的 catalog 下建立本角色的认证 owner。查询使用 FE 冻结的原表和准确路由。

本地角色目录、SQL 配置和 Spark 配置由同一工作树的 `runtime/local/env.sh` 绑定。宿主角色和容器客户端使用各自的端点。

`up.sh --prepare-only` 不调用 Docker，只发布 unbound 入口并清除端点；实际消费须正常 up 并固定一次 publication。测试 fixture 的凭证不能被当作生产鉴权模型。REST 存储访问支持的静态/vended 模式由 connector 配置和消费方 `StorageAuthority` 契约决定，参见 [ADR-0151](../../adr/ADR-0151-credential-renewal-is-driven-by-the-consumer.md)；本指南不据本地匿名 fixture 推断全部远程服务的鉴权能力。

```bash
cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" --suite iceberg,iceberg-rest,iceberg-compatibility \
  --skip branch_write,group_by_aggregate,temporal_predicate_pruning,two_part_name_select,update_branch_sequence,variant_get,variant_relational_keys \
  --mode verify --cluster-mode cross-process --cluster-size 3

cargo run --manifest-path tests/sql/runner/Cargo.toml -- \
  --config "$NOVAROCKS_SQL_TEST_CONFIG" \
  --member sql-case:iceberg-ddl/iceberg_rest_namespace_ddl \
  --member sql-case:iceberg-ddl/iceberg_rest_schema_evolution \
  --member sql-case:iceberg-ddl/iceberg_rest_table_ddl \
  --member sql-case:iceberg-ddl/iceberg_rest_v3_default_columns \
  --member sql-case:iceberg-dml/connector_data_mutation_add_files \
  --member sql-case:iceberg-dml/connector_data_mutation_add_files_nested \
  --member sql-case:iceberg-dml/iceberg_rest_distributed_delete \
  --member sql-case:iceberg-ivm/iceberg_rest_ivm_change_op_delta_source \
  --member sql-case:iceberg-ivm/spark_rest_minio_v3_mv_refresh \
  --member sql-case:materialized-view/iceberg_rest_mv_ddl_errors \
  --member sql-case:materialized-view/iceberg_rest_mv_storage_capability_required \
  --member sql-case:mv-storage/iceberg_rest_mv_target_catalog \
  --member sql-case:mv-storage/novarocks_mv_recursive_schema \
  --member sql-case:mv-storage/novarocks_mv_visible_content_encodings \
  --member sql-case:mv-storage/novarocks_rest_minio_mv_table_read_by_spark \
  --member sql-case:mv-storage/spark_mv_pending_external_maintenance \
  --member sql-case:mv-storage/spark_rest_minio_v3_mv_direct_read \
  --member sql-case:statistics/analyze_ndv_join \
  --member sql-case:statistics/optimize_retains_statistics \
  --mode verify --cluster-mode cross-process --cluster-size 3
```

这是验收命令入口，文档更新本身不是套件通过证据。

## 列清单缺少表时

`ice_rest.information_schema.columns` 和 `system.jdbc.columns` 只列出能加载并完整解释列定义的 Iceberg 基表。某张表加载失败，或声明、列类型、写入默认值无法解释时，两份清单都省略这张表的全部列。即使只取列名、执行 `count(*)` 或用表名等值筛选，规则也相同。其他表保留原列序号。

例如，`sales.orders` 可以读取，但某列的写入默认值无法显示。此时表名清单仍可列出 `orders`，下面第二条语句返回零行，第三条报告定义错误，最后一条仍可能成功。

```sql
SHOW TABLES FROM ice_rest.sales;
SELECT column_name, data_type
FROM ice_rest.information_schema.columns
WHERE table_schema = 'sales' AND table_name = 'orders'
ORDER BY ordinal_position;
DESCRIBE ice_rest.sales.orders;
SELECT id FROM ice_rest.sales.orders LIMIT 1;
```

需要核对完整性时，先把表名与列清单交叉检查，再对缺列的表运行 `DESCRIBE` 或 `SHOW COLUMNS`。用列清单的查询 ID 在 FE 日志中查找目录、库、表和阶段。`Load` 表示目标表加载失败，`Columns` 表示列定义无法完整解释。两次查询可能观察到不同版本，单凭清单为空无法判定表已删除。目录枚举、授权准备、凭据交付、语句取消、到期和实际资源申请失败仍会终止查询。

**写入前请核对清单。** 用这两份清单做 CTAS 或 INSERT 的源时，只会写入本次查询返回的行。所有候选表都被省略时，源可以为空，客户端没有额外的缺表警告。

## ADD FILES 准入

`iceberg.add-files-procedure.enabled` 是 Iceberg catalog 的字符串布尔属性，默认 `false`。在支持登记的 catalog 中可以显式设置为 `"true"`。登记要求 Parquet 带嵌入式 field ID。文件缺少 ID 时在准备阶段返回 `NOT_SUPPORTED`。用法与清理边界见 [ADD FILES](dml.md#登记已有-parquet-文件)。

## REST 认证

每个角色从同名 `catalog/<name>.properties` 安装 REST 定义。`iceberg.rest-catalog.security` 选择 `NONE` 或 `OAUTH2`。OAuth2 的 credential 与 token 可由各角色环境提供。使用 `iceberg.rest-catalog.oauth2.server-uri` 和 `.scope` 配置本机认证请求参数，使用 `.token-refresh-enabled` 和 `.token-exchange-enabled` 选择 token 生命周期。Vended 存储访问使用 `iceberg.rest-catalog.vended-credentials-enabled=true` 与 `fs.s3.enabled=true`。完整部署示例见 [Catalog 部署配置](../deployment/catalogs.md#iceberg-rest-和独立凭据服务)。

FE 的认证 owner 处理 `/v1/config`、目录读取与变更请求，以及本机所需的存储凭据。BE 从本机配置获得自己的认证材料，沿 FE 冻结的原表发现路由取得和续期存储凭据。BE 的初取和续期沿同一个凭据端点或原 load-table 路由。目录和凭据服务可有不同 origin，两角色各自在同名扩展中显式授权该 origin。

### 请求头与公开路由

- `iceberg.rest-catalog.http-headers` 写入本角色已部署的请求头。认证头和协议头由相应 owner 保管。要转交给 BE 的值必须符合公开路由约束。用本机引用生成的私有路径或头值仅用于本角色请求。
- `iceberg.rest.server-routing-headers` 声明可以转交的服务端路由头名称。它是同名扩展中的逗号分隔列表。例如 `iceberg.rest.server-routing-headers=x-region` 准许在实际 BE 路由中携带服务器下发的 `x-region`。认证头、协议头和空名称在预检拒绝。
- 服务端 `/v1/config` 不能注入认证材料。FE 与 BE 都用本机的 catalog URI origin 核对凭据接收端，同名扩展的 `iceberg.rest.allowed-credential-origins` 可以授权额外的准确 origin。
- REST 客户端禁用重定向。目录 URI、令牌 URI 和凭据端点应使用实际最终地址。已派发的变更沿原 publication owner 判定，即使目录鉴权变化或观察失败也保持本次操作的效果归属。

### 排查凭据路由

| 诊断 | 核对项 |
|---|---|
| `credential route origin is outside the local deployed URI` | 核对响应中的准确 origin、各角色的 `iceberg.rest-catalog.uri` 和 `iceberg.rest.allowed-credential-origins`。 |
| 路由上下文需要转交私有值 | 检查 URI、prefix 及转交头的字面或本地引用来源。只公开部署确认可转交的部分。 |
| 路由上下文超限 | 转交头最多 16 个，名称与值合计最多 4 KiB，URL 上限 2,048 字节。 |
| 路由地址无效 | 核对 HTTP(S) scheme、host 与地址，去掉 user info、query 和 fragment。 |
| `NO_NODES_AVAILABLE` 或 `CATALOG_NOT_AVAILABLE` | 核对 FE 与可用 BE 安装的同名声明、有效版本及真实可用角色。 |

认证、路由与变更的长期契约见 [ADR-0292](../../adr/ADR-0292-install-catalogs-and-credentials-per-native-role.md) 与 [ADR-0175](../../adr/ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md)。

## Hive Metastore

**Hive Metastore（HMS）是永久只读兼容入口。** NovaRocks 可以读取由 Spark 等外部引擎写入的表，查询元数据表并进行 branch 或 snapshot ID 时间旅行。HMS 上的建库、建表、ALTER、ref/view 变更、CTAS、DML、TRUNCATE、ADD FILES、维护、ANALYZE、OPTIMIZE 与 MV 管理均在第一次外部副作用之前拒绝；不会因为这些请求写出数据或规划文件，也不会建立统计或 OPTIMIZE 作业。HMS 定义由各角色的部署文件管理。

被拒绝时，错误会说明 `Hive Metastore catalog is a read-only compatibility entry`，列出操作并提示使用 Iceberg REST catalog 写入。长期边界见 [ADR-0169](../../adr/ADR-0169-read-only-hms-and-single-writer-admission.md)。

**HMS 读取的三项回退。** HMS 直接使用上游 `iceberg-catalog-hms`，不维护补丁。上游做不到的三处，读取行为与 REST 不同：

- **列表返回库中的全部名称。** `SHOW TABLES` 与 `information_schema.tables` 列出 Metastore 库中的全部条目，包括 Hive 表、Hive 视图与 Iceberg 视图。名称与 Trino 一致，类型不区分：`information_schema.tables` 把每个条目都标为 `BASE TABLE`，视图不会以 `VIEW` 出现。读取非 Iceberg 条目报 `No 'metadata_location' set on table`，并归为数据损坏；它表示该条目不是 Iceberg 表，不是 Iceberg 元数据损坏。列举不再按固定条目数或名字字节总量拒绝；完整枚举仍受原请求期限、取消与实际 I/O 资源约束。HMS 不支持视图列举，因此按 `table_type = 'VIEW'` 过滤时没有 VIEW 行，不因缺少这项能力报错。
- **缺表报为服务不可用。** 读取不存在的表时，错误不是 `unknown table`，而是 `Unavailable` 类的 connector 错误：正文为 `Operation failed for hitting thrift error`，其后的错误来源中含 `NoSuchObjectException` 与表名。看到这一组合时先核对库名与表名；它表示缺表，不是 Metastore 故障。按错误类别自动重试的调用方可能会重试它。
- **元数据读取不计入请求。** FE 读取 HMS 表的 metadata JSON、manifest list 与 manifest（包括元数据表与时间旅行规划）时，使用构造 catalog 时建立、不带请求上下文的 FileIO，不计入本次请求的存储准入、取消检查与依赖记账；取消查询要等在途读取结束。对 Metastore 的 Thrift 调用仍按请求准入，BE 读取数据文件不受影响。

以库 `sales` 为例：其中有 Iceberg 表 `orders`、Hive 表 `customers` 与 Hive 视图 `orders_v`，表 `returns` 不存在。

| 语句 | 结果 |
|---|---|
| `SHOW TABLES FROM hms.sales` | `customers`、`orders`、`orders_v`，与 Trino 列出的名称一致 |
| `SELECT table_name, table_type FROM hms.information_schema.tables WHERE table_schema = 'sales'` | 三行，均为 `BASE TABLE`；`orders_v` 的类型不准确 |
| `SELECT table_name FROM hms.information_schema.tables WHERE table_schema = 'sales' AND table_type = 'VIEW'` | 零行；HMS 没有视图列举能力，条目类型回退仍保留 |
| `SELECT * FROM hms.sales.orders` | 正常返回；FE 侧元数据读取不计入本次请求 |
| `SELECT * FROM hms.sales.customers` | `No 'metadata_location' set on table`，归为数据损坏 |
| `SELECT * FROM hms.sales.returns` | `Unavailable` 类 connector 错误，正文 `Operation failed for hitting thrift error`，来源中含 `NoSuchObjectException` |
| `INSERT INTO hms.sales.orders ...` | 拒绝：只读兼容入口 |

这三项是为不维护补丁而接受的回退，取舍与重新评估条件见 [HMS 版 ADR-0216](../../adr/ADR-0216-hms-uses-upstream-catalog-with-read-fallbacks.md)。系统关系与无视图列举能力时的语义见 [ADR-0226](../../adr/ADR-0226-engine-metadata-through-typed-system-relations.md)，固定列举额度的退役范围见 [ADR-0227](../../adr/ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md)。

Hive 的 connector 实现与 runtime 构造入口为 `catalog/hive.rs` 和 `catalog_runtime::build_hms_catalog`。本地 HMS fixture 由 `docker/iceberg-hive/` 管理，连接选定的版本化 REST fixture 网络供 Spark/对象存储访问。运行 `iceberg-hms` 前先按该目录操作说明启动 HMS。HMS 用例按显式准备结果运行，准备者负责异常收尾。

## 生命周期与边界

共享项目升级由维护者用 Compose 在维护窗口操作。开发运行按选集消费共享或独占端点。
普通用例使用唯一 schema，READY 清理解除登记并保留发布数据。各 catalog 的支持面以
当前 connector 配置与原生验证为准。参见 [fixture 文档](../../../docker/iceberg-rest/README.md)。
