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

# 表属性已经回显，写入为什么没有变化

[开发示例](README.md) · [Iceberg 控制与执行](iceberg.md) · [普通表属性](../../user-guide/connectors/iceberg/table-properties.md)

为了观察一个值怎样走到写入器，先在[隔离副本](README.md#在独立副本重放改动)故意断开表级覆盖。两次用同一份构建参数、同一组角色配置和不同的空 Schema。不要让练习进程接到其他流量。保持 FE 的 `iceberg.target-max-file-size` 未设置，默认目标为 1 GiB。按[第一次写入](../../user-guide/getting-started/first-iceberg-table.md)准备可读写的 lake 和 REST 元数据读取权限。

## 只改一个取值点

在 [control.rs](../../../../../novarocks/connector/iceberg/src/commit/write_stack/control.rs) 的 `freeze_writer_output` 中，把下面的原实现暂时替换为只读 Catalog 的一行。函数内的 `use crate::commit::data_writer` 也暂时只留 `DEFAULT_PARQUET_ROW_GROUP_SIZE_BYTES`。本练习不修改属性声明、展示或存储格式。

```rust
let target_file_size = positive_table_bytes(properties, TARGET_FILE_SIZE_BYTES_PROPERTY)
    .map_err(corrupt)?
    .unwrap_or(config.target_file_size_bytes);
```

临时版本如下。

```rust
let target_file_size = config.target_file_size_bytes;
```

```bash
cargo --config 'profile.dev.package.novarocks-iceberg.opt-level=0' build --locked -p novarocks-server --bin novarocks
cargo --config 'profile.dev.package.novarocks-iceberg.opt-level=0' test --locked -p novarocks-iceberg --lib file_size_follows_table_override_then_catalog_and_validates_metadata
```

只降低 Iceberg 包的编译优化级别以缩短练习构建时间。运行[原生用例](../../../../../novarocks/connector/iceberg/src/catalog_config/tests.rs)时，要看到表级覆盖的断言失败。该用例专门把 Catalog 设为 8192 字节，表设为 1024 字节。不要把测试中的 8192 当成服务器默认值。使用这次生成的程序启动四个角色，完成下一节并保存结果。

## 验证接收、持久化和实际写入

每轮都用自己的空 Schema。在一个连接中执行。两个表仅有目标文件大小设置不同，行组配置相同。

```sql
CREATE TABLE sales (id BIGINT) WITH (parquet_writer_row_group_size='512B');
CREATE TABLE sales_copy (id BIGINT) WITH (parquet_writer_row_group_size='512B');
ALTER TABLE sales_copy SET PROPERTIES target_max_file_size='1024B';
SHOW CREATE TABLE sales;
SHOW CREATE TABLE sales_copy;
INSERT INTO sales SELECT x FROM TABLE(sequence(1,20000)) t(x);
INSERT INTO sales_copy SELECT x FROM TABLE(sequence(1,20000)) t(x);
SELECT count(*),sum(record_count) FROM "sales$files" WHERE content=0;
SELECT count(*),sum(record_count) FROM "sales_copy$files" WHERE content=0;
SELECT count(*),count(DISTINCT id),sum(id),min(id),max(id) FROM sales;
SELECT count(*),count(DISTINCT id),sum(id),min(id),max(id) FROM sales_copy;
```

核对 `SHOW CREATE TABLE`，再用有权限的 REST LoadTable 读取当前表的 `metadata.properties`。只比较相关字段，不要分享完整响应。控制表 sales 没有 `write.target-file-size-bytes`，sales_copy 中它是字符串 `"1024"`，两表的 `write.parquet.row-group-size-bytes` 都是 `"512"`。要验证后续行为，再对比 `$files` 和实际读表。两者都应包含 20,000 个不同整数，范围 1 到 20,000，和为 200,010,000。

如果测试 REST 服务允许本机无认证访问，`REST_V1` 指向它的 v1 根路径（例如 `http://127.0.0.1:8181/v1`），`NS` 是只含字母、数字和下划线的单层练习 Schema，可直接筛选这两个字段。自定义前缀或认证部署使用已有管理员客户端的 LoadTable，保持原认证策略。

```bash
set -o pipefail
for name in sales sales_copy; do
  curl -fsS "$REST_V1/namespaces/$NS/tables/$name" |
    jq -e --arg table "$name" '.metadata.properties |
      {table:$table, target:."write.target-file-size-bytes",
       group:."write.parquet.row-group-size-bytes"}'
done
```

下面两条故意失败的语句分别提交，遇到预期错误后继续做只读复核。

```sql
SELECT snapshot_id FROM "sales_copy$refs" WHERE name='main';
ALTER TABLE sales_copy SET PROPERTIES target_max_file_size='oops';
SHOW CREATE TABLE sales_copy;
SELECT snapshot_id FROM "sales_copy$refs" WHERE name='main';
SELECT count(*),sum(record_count) FROM "sales_copy$files" WHERE content=0;
CREATE TABLE t (id BIGINT) WITH (sorted_by=ARRAY['id']);
SHOW TABLES LIKE 't';
```

无单位的无效文本 `'oops'` 触发 `INVALID_TABLE_PROPERTY`。复核定义、main 快照号和有效文件数，旧设置没有被替换，没有新的数据快照。普通表的 `sorted_by` 返回 `NOT_SUPPORTED`，`SHOW TABLES` 查不到 t。其余错误先[核对写入结果](../../user-guide/connectors/iceberg/lake-publication.md)，不要自动重试。

```sql
DROP TABLE sales_copy;
DROP TABLE sales;
```

## 补回原实现

停齐角色，检查差异仅来自前面的替换，恢复原来的三行及导入。这里用路径恢复，遇到其他改动应逐块处理。

```bash
git diff -- novarocks/connector/iceberg/src/commit/write_stack/control.rs
git restore -- novarocks/connector/iceberg/src/commit/write_stack/control.rs
cargo --config 'profile.dev.package.novarocks-iceberg.opt-level=0' test --locked -p novarocks-iceberg --lib file_size_follows_table_override_then_catalog_and_validates_metadata
cargo --config 'profile.dev.package.novarocks-iceberg.opt-level=0' build --locked -p novarocks-server --bin novarocks
```

本次同一 Rust 用例从实际 8192、预期 1024 的断言失败恢复到通过。用恢复后的程序重做上一节。使用新表才能验证后续写入，不能靠查看已经写完的文件判断修复效果。

| 构件 | sales 文件数 | sales_copy 文件数 | sales_copy 原始目标 | 每表行数 |
| --- | ---: | ---: | ---: | ---: |
| 只取 Catalog | 1 | 1 | 1024 | 20,000 |
| 恢复表级优先 | 1 | 179 | 1024 | 20,000 |

本次两轮控制表都是一份文件。只读 Catalog 时覆盖表也只有一份，正确读取覆盖后才分成多份。文件大小受压缩率、写入批次、并发和分区影响，目标值不能当作文件的严格上限。不要把本次文件总数用作回归断言。读数没变时先核配置、输入量和写入器收到的字节数。

## 每一层要看什么

| 位置 | 需要亲自核对的内容 |
| --- | --- |
| [静态组合](../../../../../novarocks-server/library/src/connector_manifest.rs)与[表声明](../../../../../novarocks/connector/iceberg/src/table_properties.rs) | 现有服务器组合 Iceberg 读写能力。`table_property_declarations` 给普通表声明 VARCHAR、默认 NULL、非隐藏，受限名字另取 `UNSUPPORTED_TABLE_PROPERTY_NAMES`。无需新插件接口 |
| [FE 绑定](../../../../../novarocks/query/statements/src/sql/property_evaluation/table.rs) | `prepare_trino_create_table` 与 `prepare_trino_set_table_properties` 使用当前 Catalog 取得的声明。`evaluate_table_properties` 检查名字和值的类型，不能将任意字符串直接交给写入器 |
| [属性投影](../../../../../novarocks/connector/iceberg/src/table_properties/projection.rs)与[大小解析](../../../../../novarocks/connector/iceberg/src/table_properties/data_size.rs) | `raw_key` 和 `raw_value` 将 SQL 名与带单位的值变为原始键和字节数字符串。[展示](../../../../../novarocks/connector/iceberg/src/table_properties/display.rs)反向形成可读的表定义。回显在这里就能正确 |
| [写入准备](../../../../../novarocks/connector/iceberg/src/commit/write_stack/control.rs) | `freeze_writer_output` 通过 `positive_table_bytes` 读取本次表元数据，缺项才取 Catalog 值。非法值走错误分支，不能伪装成缺项 |
| [传递](../../../../../novarocks/connector/iceberg/src/commit/write_stack/program_recipe.rs)、[绑定](../../../../../novarocks/connector/iceberg/src/commit/frozen_write.rs)和[实际写入](../../../../../novarocks/connector/iceberg/src/commit/data_writer.rs) | 读取 `handle.output().target_file_size_bytes()`，通过 `with_frozen_file_shaping` 交给本次写入器。`RollingFileWriterBuilder::new` 消费目标大小。BE 使用本角色安装的 Catalog 和存储凭据，不能用本地默认值覆盖本次写入参数 |

## 同名输入别归错对象

在独立连接里尝试以下语句。

```sql
SET SESSION lake.target_max_file_size='1024B';
SHOW SESSION LIKE 'lake.target_max_file_size';
```

`INVALID_SESSION_PROPERTY` 和空结果说明这个 Catalog 没有该会话项。`target_max_file_size` 属于普通表。[部署键](../../user-guide/configuration/connector-keys.md#icebergtarget-max-file-size)写作 `iceberg.target-max-file-size`。前者有数据表对应的持久值，后者决定缺项时的默认选择。

改行为时同步[表属性说明](../../user-guide/connectors/iceberg/table-properties.md)里相应的效果和失败例子。普通表的 `sorted_by` 应保留受限说明。即便 `mv_storage_property_declarations` 中另有同名声明，也不能据此把普通表项标成公开。若实际声明变化，按[维护参考](../contributing/references.md)更新正文和索引。本次只是复原既有读取路径，声明索引本身没有变化。
