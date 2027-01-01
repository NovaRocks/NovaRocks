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

# 从 Trino 484 迁移数据源与湖表维护

[按原名查差异](compatibility.md) · [建表与写入](writes.md) · [切换演练](cutover.md)

原来能从一个查询连接多个 Catalog，迁移时要逐个核实 **Connector、目录服务、文件访问、表操作**。以下源端范围对照 Trino 484 的[数据源目录](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/connector.md)、[Iceberg](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/connector/iceberg.md)和[存储说明](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/object-storage.md)。每一步都要用实际使用者和实际参与的节点复查。

## A4 分清目录请求代表谁

从现有 Iceberg REST 表开始。在每个 FE 和 BE 的 `catalog/lake.properties` 中使用相同公开设置。调整地址、区域和各角色本机的秘密。这个例子要求目录接受服务账号为原用户交换授权，支持原表委派，并能为每个角色签发文件凭据。

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://catalog.example
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.session=USER
iceberg.rest-catalog.oauth2.credential=${ENV:LAKE_REST_CREDENTIAL}
iceberg.rest-catalog.vended-credentials-enabled=true
fs.s3.enabled=true
s3.region=us-east-1
```

1. [REST 认证](../connectors/iceberg/catalog.md#rest-认证)与 SQL 登录分开。`security` 和 `session` 默认均为 `NONE`。只有 `session=USER` 不会启用 OAuth2。先保持 `security=OAUTH2`，将 `session` 改为 `NONE`。用共享账号读取 [A3](governance.md) 的订单，两次列表都应包含 `east_notes`。
2. 恢复 `USER`。令目录只允许 Alice 列出 `east_notes`，切到 reporter 后该表消失。让 SQL 允许 Bob 读已预热的订单，目录拒绝。查目录请求实际用户和拒绝记录，不能只看空列表。`iceberg.rest-catalog.session-timeout` 为非负时长，默认 `1h`，`0ms` 关闭后续复用。另验令牌到期。按 `/v1/config` 的 defaults、客户端设置、overrides 依次核对有效值。
3. 再用本地存储身份，检验[连接属性](clients.md)。`USER` 与 `OAUTH2` 同开时，客户端显式 `token` 优先于 `credential`，再按 ID token、access token 类型和生成的用户断言选择，选中后拒绝即停止。`NONE` 会话忽略这组输入。同一句中的多个目录可能消费同名键。直读与 DEFINER 视图顺序互换后仍要分别获准，即使同名，定义者也不继承读者的显式凭据。
4. 撤销旧定义的交换授权，替换视图应在发布前失败。首次创建的回包若交换失败，目录可能已有新视图。用独立获准账号查定义再决定下一步。REST 物化视图单独核对 NovaRocks，不能从 484 普通视图推断。

## A5 按实际文件和角色核对授权

[目录签发](../connectors/iceberg/catalog.md#每次表访问如何取得文件凭据)默认关闭。开启后确认目录客户端发送 `X-Iceberg-Access-Delegation: vended-credentials`，包括令牌请求。仅 FE 读取 `/v1/config`。让多台 BE 实际读同前缀的两张表，在目录和存储端核对角色、表、读者、路径和授权结果。改变读取顺序与到期时间，拒绝其中一项，不能借另一张表的授权。

- 已发布表无独立端点时，按原表重取并核对 UUID。独立 `client.refresh-credentials-endpoint` 使用另外的 GET。OAuth2 下目录、表和前缀属性逐键覆盖，合并后的 `token` 优先于非空 `credential`。不把客户端额外凭据当作该 GET 的属性。关闭 `client.refresh-credentials-enabled`（默认 `true`）仍需首次取权。
- 区分三种失败。BE 必须拿到客户端私密材料或其私密派生物才可取权时，该组合不支持。仅 FE 持有必需的表令牌时，先调整角色部署。实际 GET 被拒时查端点权限。未选中的合法键不影响其他路径。长作业须能续得原范围授权，禁止改用更宽的服务账号。
- `s3://` 与 `s3a://` 按原文分别匹配。去掉末尾斜杠比较，按原前缀 UTF-16 长度取最长，等长取先出现者。无匹配才用表根。484 可用的 `s3n://` 文件访问在 NovaRocks 被拒，单有未命中的该前缀不妨碍其他文件。启用委派后，普通空表 CREATE 要求 SIGV4，暂存 CTAS 需要 BE 可用的独立端点。

迁移到 [Glue REST](../connectors/iceberg/catalog.md#使用-sigv4-访问-glue-rest) 时，分别以账号 ID 和已集成的表桶目录标识测试。检查 FE、BE 的目录签名和每张表的文件访问身份。撤销一个角色的文件授权后，该角色应停止相应读写。表桶还要核对[统计和维护限制](../connectors/iceberg/procedures.md#s3-tables-的限制)。

### 单独复核写入

给 `etl` 读取全部原值和插入权限，在各端独立的两行副本上执行一次。预期仅增加一行，最终三行，103 的金额为 40。

```sql
SELECT order_id, region, amount FROM lake.sales.orders ORDER BY order_id;
INSERT INTO lake.sales.orders VALUES (103, 'east', 40);
SELECT order_id, region, amount FROM lake.sales.orders ORDER BY order_id;
```

用干净副本分别演练认证拒绝、目录拒绝提交和提交应答丢失。先查登记，再查实际提交请求、目标表 UUID、引用与独立读回。区分当时未知和事后确认。结果未知时暂停重试和清理，保留两端对象及原授权配置，按[原提交证据](../connectors/iceberg/lake-publication.md#不确定提交)对账。

## 第一关，能否读到原数据

| 现有工作负载 | NovaRocks 的可用范围 | 迁移前要做的事 |
|---|---|---|
| Hive、MySQL、PostgreSQL、Delta Lake、Hudi、Kafka | 没有这些同名直连 Connector | 依赖源端事务、实时流或跨源实时 JOIN 时，保留原路径。允许离线复制才考虑导出到 Iceberg，另核对增量、时区和新鲜度 |
| Paimon | 可保留配置，[目录操作与读取暂停](../connectors/paimon.md) | 不把配置预检成功当成可查 |
| Iceberg 的 Hive Metastore（HMS） | [可读已有 Iceberg 表](../connectors/iceberg/catalog.md#hive-metastore)，不提供 Hive 表读取，也不接受 DDL、写入与维护 | 列举名称后再点名读表和业务列。依赖 HMS 提交时停止写入迁移 |
| Iceberg REST、AWS Glue | [REST](../connectors/iceberg/catalog.md) 可读写，普通新建未确定位置时由服务先建表再装载。缺表替换需要暂存创建。[原生 Glue](../connectors/iceberg/catalog.md#aws-glue) 支持 Iceberg 基表读写、维护和非原子改名 | 由目录方确认服务兼容性、表 UUID 和存储位置。更换 URI 不会迁移已有表和历史 |
| 跨源查询 | 每份输入都要有受支持的 Catalog、列和权限 | 先分别按键计数、核对 NULL 和重复行，再连接。只导出一侧时先确定两侧业务截止点 |
| Parquet、ORC、Avro | Iceberg 支持 Parquet 和[已有 ORC 数据文件的查询](../connectors/iceberg/README.md#查询已有-orc-文件)。不写出 ORC，也不读写 Avro 数据文件 | 查历史分区的实际文件格式和删除文件。新写入改格式不改变旧文件。不能转换并对账时暂缓切换 |
| S3、MinIO、OSS | [S3 和原生 OSS](../storage/README.md) 要核对协议、端点、寻址方式和凭据，OSS 另设扩展 | 分别在 FE 和各 BE 核对读、写和清理权限，勿输出签名 URL |
| HDFS、GCS、Azure Blob / ADLS Gen2 | [文件系统开关](../storage/properties.md#fshadoopenabled)不能开启这些原生路径 | 列出元数据、数据、删除和统计文件的全部位置，不得只换前缀。HMS 可见不能证明 HDFS 可读 |

先按[文件访问验证](../storage/verify.md)查目录、文件和业务值，再对照 [UUID、VARIANT 的读写限制](../connectors/iceberg/data-types.md#外部列和建表限制)。Trino 的 UUID 映射、V3 VARIANT 建列不能直接照搬。目标能读外部 UUID 和符合条件的顶层 VARIANT，但不能创建对应列。即使只更新别的列，目标 Schema 任意层级含这些类型时，写数据文件的 INSERT、UPDATE、MERGE 和重写数据的 OPTIMIZE 仍受阻。既有文件登记、元数据删除、删除向量另查各自前提。

## 第二关，原有保护和运维范围还在吗

| Trino 名称或动作 | 目标行为 | 何时不能替换 |
|---|---|---|
| `sorted_by` | 普通表支持[文件内排序](../connectors/iceberg/table-properties.md#sorted_by)，optimize 可临时换序 | 检查文件的排序 ID 和实际物理行序。临时排序不会修改表定义 |
| `iceberg.query-partition-filter-required`、`iceberg.query-partition-filter-required-schemas` | 支持部署键和[会话项](../configuration/session-usage.md#query_partition_filter_required) | 默认关闭。开启后用[双表连接](../connectors/iceberg/partitioning.md#要求分区过滤)分别核对两侧扫描 |
| `system.register_table`、`system.unregister_table`、`system.migrate` | REST 和原生 Glue 支持[注册和注销](../connectors/iceberg/procedures.md#登记与注销-iceberg-基表)，不支持 `migrate` | 暂停所有写入和清理，核对最后提交的文件名。不要用 DROP TABLE 替代注销 |
| `add_files`、`add_files_from_table` | 只有[按位置登记](../connectors/iceberg/dml.md#登记已有-parquet-文件)。须显式启用，限 main、非分区 V1/V2、单文件字段 ID 全有或全无的 Parquet。首装映射前核对旧文件和 TAG。没有按来源表登记入口 | 若原表仍会清理这些文件，先解决所有权，不能让两表分别清理同一批文件 |
| `ALTER TABLE … EXECUTE optimize … WHERE` | 支持[整文件选择](../sql-statements/alter-table.md#execute-表过程) | 仍需逐行判断时拒绝执行，不能直接删掉 WHERE |
| `drop_extended_stats` | REST 表支持[解除扩展统计](../connectors/iceberg/procedures.md#drop_extended_stats) | 按成功轮列出的表统计计数。物理清理和重新 ANALYZE 分别安排 |
| `rollback_to_snapshot` | REST 表支持表过程和目录 CALL，均可[切回保留中的根](../connectors/iceberg/recovery.md#在原表切换快照) | 核对两种入口的授权。表定义和格式版本保持当前值 |

需要小文件、快照过期或孤儿文件处理时先走[维护前核对](../connectors/iceberg/lifecycle.md)。把表格式升级到 V3 和把旧删除文件重写成删除向量分开评估。

## 第三关，能否复现历史查询和审计

- **FOR TIMESTAMP AS OF**。保留 Trino 的带类型表达式。维也纳当地 2022-03-23 零点可写为 `TIMESTAMP '2022-03-23 00:00:00 Europe/Vienna'`。用 DATE 或无时区时间时请核对会话时区。按[快照和引用](../connectors/iceberg/time-travel.md)检查实际选中的 ID。
- **历史元数据**。从[元数据表](../connectors/iceberg/metadata-tables.md)读取 `$metadata_log_entries`、`$all_manifests` 和 `$all_entries`。前者受元数据日志保留范围限制，后两者只覆盖保留的快照。同一清单可被多个快照引用。
- **Catalog 清单**。从 `lake.system.iceberg_tables` 获取当前用户可见的表名。逐表核验类型、UUID 和位置。[列清单缺行](../connectors/iceberg/catalog.md#列清单缺少表时)可能来自定义加载失败，不能直接判定表不存在。

## 写入后还能续读吗

[Trino 484 的 table_changes](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/connector/iceberg.md#limitations)也有删除文件限制。目标按[窗口内每个非 replace 快照](../connectors/iceberg/table-changes.md)检查删除清单。即使清单从更早的提交继承，已没有存活删除文件，也可能被拒绝。只看最后一次 append 或 `$files` 当前计数会漏判。

原作业可以直接从 `table_changes` 建表、追加或合并。先核对[批次的事件和重复次数](../connectors/iceberg/order-updates.md#冻结来源批次并更新)，再比较目标快照、行数及事件时间。

例如[继承删除清单的用例](../../../../../novarocks/connector/iceberg/src/typed_read/table_changes_split_source/tests.rs)中，快照 12 带有快照 5 的删除清单，新增和存活文件数均为 0，窗口仍被拒绝。排查时请目录管理员按快照逐份核对清单类型与来源。

在[订单更新演练](../connectors/iceberg/order-updates.md)中，用报表用户先读一次纯追加窗口，再读一次局部 MERGE 产生删除向量的窗口。两次写入都能提交，但第二次后基表可见新值并不保证下游可续读。拒绝时保留下游原位点和文件，暂停依赖此链路的作业切换。若改为全量重建，先明确一致截止点、重复事件的处理和旧批对账。不能直接把下游位点跳到新快照。

`CREATE OR REPLACE TABLE` 也会中断原来的快照祖先链。即使 UUID 和位置没变，替换后的根也没有父快照。记录新根，在同一截止点完成全量对账，再从新基线恢复增量读取。
