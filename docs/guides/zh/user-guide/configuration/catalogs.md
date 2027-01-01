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

# Catalog 部署配置

[配置文件和 Session 属性](README.md) · [部署集群](../deployment/README.md) · [数据源](../connectors/README.md)

## 部署只读 Hive 目录

在协调器和各 Worker 的 `etc/catalog/shop.properties` 放置相同的公开定义。下面的目录使用 HMS 的默认命名空间。

```properties
connector.name=hive
hive.metastore.uri=thrift://metastore.example:9083
hive.parquet.time-zone=UTC
```

如需选择另一套同名库表，在所有角色加上 `hive.metastore.thrift.catalog-name=sales_east`。如需固定 HMS 身份，可在协调器设置 `hive.metastore.username=${ENV:HMS_USER}`。它只影响协调器发送的 `set_ugi`。SQL 用户仍分别受系统访问规则约束。每个目录可以独立设置 [HMS 连接和目录权限](connector-keys.md#hive-目录)。

```sql
SHOW SCHEMAS FROM shop;
SHOW TABLES FROM shop.sales;
SHOW COLUMNS FROM shop.sales.orders;
SHOW SESSION LIKE 'shop.timestamp_precision';
```

只配置 HMS 可以查询名称和列定义。读取普通 Parquet 表还要在各角色的同一份目录定义中启用存储。例如在使用路径式访问的 S3 兼容服务上追加以下配置。

```properties
fs.s3.enabled=true
s3.endpoint=https://objects.example
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${ENV:SHOP_ACCESS_KEY}
s3.aws-secret-key=${ENV:SHOP_SECRET_KEY}
```

协调器需要列举表目录的权限，各 Worker 需要读取对象的权限。分别在本机提供环境变量，密钥可以不同。公开的端点、区域和目录定义需要一致。其他认证方式和扩展文件见[对象存储属性](../storage/properties.md)。

以包含 `amount BIGINT`、`note STRING` 的外表为例，下面的查询读取两个列，返回备注为空的所有金额，保留重复值。

```sql
SELECT amount FROM shop.sales.flat_orders WHERE note IS NULL ORDER BY amount;
```

当前可读取普通、非分桶的 Parquet 数据。支持布尔、整数、浮点、定点数、字符、二进制、日期、时间戳及其组成的 ROW、ARRAY、MAP 列。目录顶层的可见非空文件都会参与读取，不要求扩展名。跳过以点或下划线开头的文件、零字节对象和下层目录。可见文件损坏会使查询失败。没有可读文件时 `count(*)` 返回零，列举失败则报错。

### 为 Hive 的 Join 等待动态过滤

如果一个大表按日期分区，Join 另一侧只选出少数几天，协调器可以在首次分派前等候这些日期，减少分区详情请求和文件列举。Hive 默认不等候。要修改整个目录的默认值，可在各角色的目录文件中设置 `hive.dynamic-filtering.wait-timeout=250ms`。要只修改当前会话中的 `shop` 目录，可执行以下语句。

```sql
SET SESSION shop.dynamic_filtering_wait_timeout = '250ms';
SHOW SESSION LIKE 'shop.dynamic_filtering_wait_timeout';
RESET SESSION shop.dynamic_filtering_wait_timeout;
```

时间用尽后扫描继续，后续批次仍可使用新到的条件。Worker 不再等待。若匹配日期在分片已分派、文件尚未读取时到达，Worker 仍能跳过无关分区的文件。已取回的分区照常计入扫描上限，动态过滤也不能替代目录要求的静态分区条件。关闭 `enable_dynamic_filtering` 后，这项等待不生效。

### 查看文件、分区和表参数

使用双引号显式引用隐藏列。`SELECT *` 和 `SHOW COLUMNS` 只显示普通列与分区键。下面的查询按文件核对一个分区内的行数。

```sql
SELECT "$partition", "$path", "$file_size", "$file_modified_time", count(*) AS rows_seen
FROM shop.sales.orders
WHERE ds = DATE '2026-01-01'
GROUP BY 1, 2, 3, 4;
```

`$partition` 仅在分区表中可用，返回 HMS 或分区投影使用的原始分区名。`$path` 是数据文件位置，清单表使用实际目标。`$file_size` 是整个文件的字节数。`$file_modified_time` 为带时区的毫秒时间戳，使用对象修改时间和 UTC。按路径筛选可以跳过不匹配文件的数据读取，协调器仍需列举目录。

```sql
SELECT ds FROM shop.sales."orders$partitions" ORDER BY ds;
SELECT * FROM shop.sales."orders$properties";
```

`$partitions` 只适用于分区表，每个分区名返回一行，列类型与分区键一致。空分区也会出现。例如 `p=007` 和 `p=7` 的整数值都为 7，查询保留两行。`$properties` 返回一行，列名来自 HMS 表参数，值为原始字符串。两种表都无需打开 Hive 数据文件。若目录把查询转给 Iceberg，`$partitions` 则按 Iceberg 快照返回文件聚合。

### 检查 Hive 的 Parquet 读取

在能按原值比较的普通列上，Worker 先用行组统计排除不匹配的行组。离散值还可使用 Bloom 过滤器，全部数据页都用字典编码的列可检查字典。允许 NULL 且行组可能含 NULL 时，仅凭字典或 Bloom 中没有某个值无法排除这个行组。

列索引给出各页的取值范围，偏移索引给出页所在的文件位置和起始行。不同列的页边界可以不同，读者只保留所有条件都可能命中的行区间。例如一列的候选行为 0 到 39，另一列为 25 到 69，交集为 25 到 39。这 15 行还要经过原 SQL 过滤。缺少一列的索引时，其他列仍可缩小范围。

排查时可在同一目录和同一组文件上依次执行下面的语句。对比查询结果、读取字节和请求数。小文件通常一次读完，少解码几页不一定减少请求。

```sql
SET SESSION shop.parquet_small_file_threshold = '0B';
SELECT amount FROM shop.sales.items WHERE amount = 32;
SET SESSION shop.parquet_use_column_index = false;
SELECT amount FROM shop.sales.items WHERE amount = 32;
RESET SESSION shop.parquet_use_column_index;
RESET SESSION shop.parquet_small_file_threshold;
```

要停用包括行组统计在内的文件列裁剪，可以设置 `shop.parquet_ignore_statistics = true`。这不会跳过文件格式检查。Hive 当前按候选行区间一起解码请求的列。过滤后只剩一行时，宽列也可能已经解码了整个区间。暂不支持 `parquet.selected-positions-pushdown-enabled`、`parquet.experimental.vectorized-decoding.enabled` 和会话属性 `parquet_vectorized_decoding_enabled`，请省略这些设置。

### 读取嵌套字段

假设表声明 `customer ROW(id BIGINT, city VARCHAR)`，旧分区只有 `id INT`。文件的三行分别是 NULL、编号为 7 的客户、编号为 NULL 的客户。

```sql
SELECT count(customer), count(customer.id), count(customer.city)
FROM shop.sales.orders;
```

结果依次是 2、1、0。第三行的客户仍然存在。单查 `customer.city` 会得到三行 NULL。如果表和分区都只声明 `city`，而文件只保存了 `id`，整个 `customer` 都读作 NULL。

分区与表的 STRUCT 允许在末尾增删字段，已有位置的字段须忽略大小写同名且类型可转换。改名或交换不同名字段会导致 `HIVE_PARTITION_SCHEMA_MISMATCH`。文件中的 ROW 子字段按名称匹配，精确名称优先，允许物理顺序改变。顶层按位置读取时也遵守这条规则。

默认情况下，只查询 `customer.id` 时可以跳过 `city`。若访问策略按 `city` 过滤，两个字段都会读取。用 `WITH SESSION shop.projection_pushdown_enabled=false` 可以对单条查询关闭该优化。ARRAY 和 MAP 保留空集合、NULL 以及每个元素或键值对的位置。

### 读取演进前的 Parquet 文件

默认按名称匹配，先查同名列，再忽略大小写查找。假设表依次声明 `amount BIGINT` 和 `units BIGINT`，旧文件先写 `units=2`，再写 `amount=25`。读取金额会得到 25。对旧文件使用 `WITH SESSION shop.parquet_use_column_names=false` 会按位置取第一列，结果变成 2。只有文件顺序确实与表定义对应时才适合关闭按名读取。文件中缺失的列按表类型补 NULL。

建议所有节点显式设置相同的 `hive.parquet.time-zone`。它用于 INT96 以及标记为已按 UTC 调整的 INT64 时间戳。未调整的 INT64 保留文件中的本地时间。`hive.timestamp-precision` 控制结果精度。例如使用 UTC 时，`2500-01-01 00:00:00.123456789` 按微秒读取为 `2500-01-01 00:00:00.123457`。

### 读取普通 HMS 分区

普通内表和外表支持标量分区键。时间戳键按毫秒解析，不跟随数据列精度。查询可以用分区键等值条件减少需要读取的分区。例如，`orders` 的新分区为 Parquet，旧分区为 ORC，可以只读新分区。

```sql
SELECT ds, sum(amount)
FROM shop.sales.orders
WHERE ds = DATE '2026-01-01'
GROUP BY ds;
```

协调器从 HMS 获取原始分区名并按等值条件筛选，再取入选分区的详情。文件可以在其他桶中。请为相应位置分别授予列举和读取权限。不要把表根目录和分区名拼接成路径，也不要合并路径中的连续斜杠。

入选分区必须使用受支持的 Parquet 格式。查询实际需要的列先按分区定义读文件，再转为当前表类型。例如旧分区的 INT 可以提升到 BIGINT。无法转换的必要列报 HIVE_PARTITION_SCHEMA_MISMATCH。上例去掉条件会选中旧 ORC 分区，查询将失败。分区键按详情的值补入每个实际行，默认分区标记作为 NULL。两份原始分区名 `p=007`、`p=7` 在整数键上都可以命中 `p=7`，两份数据都参与计算。列举后分区消失、已派发的文件缺失或权限被拒绝都可能导致查询失败。

列出表名不代表可以扫描事务表、视图或其他格式的表。Hive 目录不开放写入。读取 Iceberg 表请按下节配置 Iceberg Connector。

### 控制 HMS 元数据的可见时间

默认情况下，新语句重新取得 HMS 的表和分区信息。同一语句的请求可复用已经读取的结果。若要减少频繁访问同一张表的开销，可以在该 Hive 目录的角色配置中加入以下设置。

```properties
hive.metastore-cache-ttl=1m
hive.metastore-cache.cache-missing=false
hive.metastore-refresh-interval=20s
```

假设协调器在 10:00:00 读取了表定义，外部程序在 10:00:05 添加了一列。10:00:25 的首次回访仍可读到旧定义，同时触发刷新。刷新成功后，新语句可以看到新列。如果刷新失败，原条目在 10:01:00 到期，下次访问重新读取。上例不在语句之间保留明确的表不存在结果。已经缓存的表名清单仍按自己的有效期更新。

缓存只在当前协调器的这一份目录实例内生效。访问相同 HMS 的另一个目录单独缓存，每次访问仍要授权。表、分区、列统计和名称清单分别更新，不能依靠它们获得同一时刻的快照。统计有效期独立配置。详见[缓存设置](connector-keys.md#hivemetastore-cache-ttl)。

### 刷新 Hive 目录的缓存

默认情况下，文件清单只在同一语句内复用。若外部数据更新不频繁，可以在目录配置中指定跨语句复用清单的表。

```properties
hive.file-status-cache-tables=sales.*
hive.file-status-cache.excluded-tables=sales.live_orders
hive.file-status-cache-expire-time=1m
```

在这一分钟内，`sales.orders` 的查询可能看不到新文件。`sales.live_orders` 每条语句都重新列举。缓存只保留列举得到的文件状态。删除或覆盖已有文件仍可能使读取失败。HMS 元数据和文件清单各自有有效期。

外部写入完成后，可以用 `CALL` 让后续语句重新读取。调用者需要当前目录中 `system.flush_metadata_cache` 的过程执行权限。`hive.security=read-only` 禁止调用。参数须按名称传入。

```sql
CALL shop.system.flush_metadata_cache(
    schema_name => 'sales', table_name => 'orders',
    partition_columns => ARRAY['ds'], partition_values => ARRAY['2026-01-01']);

CALL shop.system.flush_metadata_cache(schema_name => 'sales', table_name => 'orders');

CALL shop.system.flush_metadata_cache();
```

第一条按 HMS 中的分区键顺序和原始字符串值指定分区。例如，整数分区 `p=007` 需要传入 `'007'`。过程移除该分区的元数据和统计以及同表的分区名查询结果，再按值取得分区的实际位置，清除该处的文件清单。找不到分区时跳过文件清单。定位请求失败时，过程返回错误，已经移除的元数据保持失效。

第二条清除表及其分区、统计和所属库的表名清单。分区表会清除这张表在各个桶中的清单，非分区表只清除表位置。使用 Symlink 时，若要清除所有目标目录的清单，可以执行第三条，它会清除当前协调器上这一份 Hive 目录的所有共享缓存。刷新不修改文件或 HMS，也不会改变其他目录或强制已经开始的读取重新取数。

## 选择 Iceberg Catalog 类型

遇到 `iceberg.catalog.type` 报错时，先核对定义的位置和类型。静态角色文件与开发用 SQL 对 Hive Metastore 使用不同的拼写。

| 定义位置 | Iceberg REST | Hive Metastore | AWS Glue |
|---|---|---|---|
| 角色目录的 `catalog/<名称>.properties` | [`rest`](../connectors/iceberg/catalog.md#iceberg-rest-和独立凭据服务) | [`hive_metastore`](../connectors/iceberg/catalog.md#hive-metastore)，只读 | [`glue`](../connectors/iceberg/catalog.md#aws-glue) |
| [开发构建的 `CREATE CATALOG`](#开发动态目录) | `rest` | `hive`，只读 | 不支持 |

两种方式都必须显式指定类型。使用静态文件时，把 `connector.name=iceberg` 和 `iceberg.catalog.type` 写在同一份公共定义中。`novarocks/catalog/` 仅用于 [Paimon](../connectors/paimon.md) 定义，不能放置 Iceberg 文件。

### `iceberg.register-table-procedure.enabled`

<!-- doc:config catalog/*.properties -->

[REST](../connectors/iceberg/catalog.md#rest-名称和建表位置) 和原生 Glue 通过 `iceberg.register-table-procedure.enabled=true` 允许[登记已有 Iceberg 表](../connectors/iceberg/procedures.md#登记与注销-iceberg-基表)。此布尔项由 FE 使用，默认 `false`。请只对获准接管现有文件的 Catalog 开启。注销由 DROP 权限控制。

## Iceberg 表统计

在协调节点的目录定义中，`iceberg.table-statistics-enabled` 决定是否向查询提供统计，`iceberg.extended-statistics.collect-on-write` 决定写入时是否收集扩展统计。两者均为布尔值，默认 `true`。会话覆盖只对指定目录生效，RESET 恢复该目录的设置。下面的操作会暂停随写收集，显式测量后再读回。

```sql
SET SESSION lake.collect_extended_statistics_on_write = false;
INSERT INTO lake.demo_shop.sales (id) VALUES BIGINT '42';
ANALYZE lake.demo_shop.sales;
SET SESSION lake.statistics_enabled = true;
SHOW STATS FOR lake.demo_shop.sales;
RESET SESSION lake.statistics_enabled;
RESET SESSION lake.collect_extended_statistics_on_write;
```

## 在各角色安装定义

生产部署的 FE 与各 BE 从各自的角色配置目录安装 catalog。默认目录是角色配置目录下的 `catalog/`。同一角色目录中的 `novarocks/catalog-extensions/` 为同名 Trino 文件补充 NovaRocks 属性。`config.properties` 中的 `catalog.config-dir` 可覆盖公共目录。相对路径以 `node.data-dir` 为基准，其中 `etc/…` 指向本角色的配置目录。显式指定的目录必须存在。

```text
/etc/novarocks/fe/
  config.properties
  node.properties
  novarocks.properties
  catalog/lake.properties
  novarocks/catalog-extensions/lake.properties
/etc/novarocks/be/
  config.properties
  node.properties
  novarocks.properties
  catalog/lake.properties
  novarocks/catalog-extensions/lake.properties
```

文件名去掉 `.properties` 即准确的 catalog 名。使用小写名称，`system` 和 `default_catalog` 由 NovaRocks 保留。文件中的属性使用 Java Properties 语法。显式设置的 `catalog.disabled-catalogs` 和 `novarocks.catalog.skip-catalogs` 都使用准确的 catalog 名。缺省目录不存在时，角色仍可启动内置目录。

[对象存储](../storage/README.md)的端点、地域和访问权限需要按角色配置。找不到 Catalog 时，先检查文件名、启用状态和预检输出。找不到匹配的计算节点时，再对照各角色的文件及重启记录。能列库但读文件失败时，检查 BE 到存储的路径和权限。见[完整接入与错误对照](../getting-started/first-iceberg-table.md)。

使用 [S3 身份配置](../storage/properties.md#s3auth-type) 时，FE 和 BE 均从本机解析文件凭据。REST 目录的 OAuth2 令牌仅用于目录访问。选择 [SigV4](../connectors/iceberg/catalog.md#使用-sigv4-访问-glue-rest) 时各角色独立解析 AWS 身份。签名服务和区域由本机目录配置决定。`SIGV4` 可与 `iceberg.rest-catalog.vended-credentials-enabled=true` 同用。此时即使本机 AWS 身份具有对象权限，也不能代替原表的文件凭据。启用目录下发的文件凭据后，各角色仍在本机确定 S3 端点、区域和寻址方式。HMS 保留只读限制。

## 开发动态目录

开发构建的 FE 可在 `config.properties` 选择 `catalog.management=dynamic` 与 `catalog.store=memory`。BE 选择 `catalog.management=dynamic` 并省略 `catalog.store`。此模式用 `CREATE CATALOG` 和 `DROP CATALOG` 管理该 FE 进程中的开发目录。FE 重启后重新执行创建。发布构建在启动预检拒绝动态模式。

## 迁移与滚动部署

1. 将需要保留的 catalog 定义导出到各角色的静态属性文件。为实际需要访问 Connector 的角色配置本地身份，保留湖上数据。
2. 通过同名文件将一致的公共定义、扩展和 scope 内容下发到 FE 与足够的 BE。准确的声明内容决定版本。各角色的访问凭据仍独立发放。
3. 分批更新时，为仍使用旧版本与开始使用新版本的 fragment 分别预留 BE 容量。某个版本的 catalog 只在声明了该版本并已通过准入的 BE 上放置。
4. 回退时成套恢复原二进制、角色配置、本地身份及授权范围。提前保留旧配置及重建旧目录所需的输入。
