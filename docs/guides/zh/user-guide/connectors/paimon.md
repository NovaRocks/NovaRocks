# Paimon Connector

静态 S3 Filesystem 和 Hive Metastore 目录支持列库、列表、查看字段和查询普通追加表和主键表的当前快照。可按快照号、时间或主分支标签查询历史。系统表和写操作尚未开放。NovaRocks 使用 paimon-rust 0.6.0 候选源码。临时依赖见 ADR-0483，存储授权见 ADR-0484。

## 静态配置

在各角色的 `novarocks/catalog/paimon_prod.properties` 中声明同一仓库，各进程独立读取自己的环境变量。请替换示例地址、区域和存储桶，并为账户提供仓库前缀内的列表与对象读取权限。

```properties
connector.name=paimon
paimon.catalog.type=filesystem
warehouse=s3://company-lake/paimon
fs.s3.enabled=true
s3.endpoint=https://s3.us-east-1.amazonaws.com
s3.region=us-east-1
s3.path-style-access=false
s3.aws-access-key=${ENV:PAIMON_ACCESS_KEY}
s3.aws-secret-key=${ENV:PAIMON_SECRET_KEY}
fs.cache.enabled=false
```

只有部署了 Alluxio 缓存管理器时才能启用 `fs.cache.enabled`。仅保留仓库地址的旧配置可用于展示目录，不具备存储访问能力。禁止用本地文件地址访问表。

## 查看表

```sql
SHOW SCHEMAS FROM paimon_prod;
SHOW TABLES FROM paimon_prod.fixture;
DESCRIBE paimon_prod.fixture.append_rename;
```

Filesystem 目录按 `<database>.db/<table>` 定位，表定义与数据快照由 SDK 解释。列表中的表可能具有尚不支持的种类、选项或字段。遇到这些情况，查询会明确报错。暂不解析包含路径分隔符、分支或系统表语法的名称。

同一语句保留首次选择的字段、表位置和快照。无数据的表保留为空。只改列名时，新语句可以看到新定义，快照号仍可能与旧语句相同。每个主体分别取得读取授权。

外部写者须在查询与任务重试结束前保留 Schema、快照、清单和文件。NovaRocks 不写入租约或标签。Filesystem 通过受权位置与最早可读 Schema 的指纹识别对象，无法保证辨认同位置、同定义的重建。请避免在途复用路径。

## 通过 Hive Metastore 查表

保留静态 S3 配置和 `warehouse`，将目录类型改为 `hive`。以下配置使用一个 Thrift 服务和服务内的 `eu` 目录。

```properties
paimon.catalog.type=hive
hive.metastore.uri=thrift://hms.internal:9083
hive.metastore.thrift.catalog-name=eu
hive.metastore.username=${ENV:PAIMON_HMS_USER}
```

省略 `hive.metastore.thrift.catalog-name` 时使用服务默认目录。固定服务用户为可选项。暂不支持 TLS、多地址和身份代理。Filesystem 配置不能带有 HMS 属性。

FE 只接受已识别的 Paimon 输入与输出格式组合，从登记的存储描述中读取表位置。位置必须在已授权的仓库前缀内。视图、路径覆盖、额外访问限制、旧类名和不完整的存储描述均不支持。指定目录不可用时查询失败。Worker 只读取已经选定的位置。字段、分区与快照以该位置的 Paimon 元数据为准。真实 HMS 服务及自动登记的兼容性验证为 NOT_RUN。

## 查询历史

在表名后使用以下选择器。示例中的快照号和标签需要由外部写入端保留。

```sql
SELECT * FROM paimon_prod.fixture.orders FOR VERSION AS OF 17;
SELECT * FROM paimon_prod.fixture.orders FOR VERSION AS OF 'release_1';
SELECT * FROM paimon_prod.fixture.orders FOR TIMESTAMP AS OF TIMESTAMP '2026-12-31 12:00:00.123 UTC';
```

整数表示正快照号，带引号的数字仍表示标签。时间向下取整到毫秒。只接受主分支上与分支名无冲突的普通标签。历史查询使用对应快照的字段名。改名后即使快照号未变，历史字段也可能与当前定义不同。找不到历史版本会报错。暂不支持切换分支、物化视图专用准备路径中的历史查询或 `$schemas`、`$snapshots`、`$partitions`、`$files` 系统表。实际外部数据的历史查询验证为 NOT_RUN。

## 查询当前快照

SDK 按表定义、快照和文件信息选择解码与归并方式。NovaRocks 保留完整 Split 中的文件次序、删除向量空位和行范围。旧文件的字段按 ID 对应到当前定义。外部路径和未获准传输的选项会使查询失败。查询按需读取可安全裁剪的列。追加表的整数和日期条件可用于筛选文件。只有 SDK 确认可精确执行的完整分区条件才移除 SQL 复算。动态分区过滤只在规划开始前采用。无过滤的追加表可以提前结束 Split 规划，执行引擎仍负责全局 LIMIT。主键表的过滤保留在 SQL 层。

| 范围 | 查询入口与限制 | 外部数据验收 |
| --- | --- | --- |
| 格式 | 按文件交给 SDK 处理 Parquet、ORC、Avro，允许混合格式 | 多条带和混合格式 NOT_RUN |
| 主键 | 由 SDK 解析固定桶、动态桶、业务序列、删除向量及合并引擎 | 压实前后、跨文件更新及删除、first-row、partial-update、aggregation 均为 NOT_RUN |
| 标量 | 布尔、有符号整数、浮点、精度至 38 的 Decimal、字符串、二进制、日期、无时区 TIMESTAMP(3/6) | 宿主检查类型、精度与可空性，历史文件端到端 NOT_RUN |
| 暂不支持 | 嵌套列、带本地时区的时间戳、无法无损映射的类型 | 在建立列定义时拒绝 |

表中的 NOT_RUN 表示尚未在外部数据上验证这些组合。SDK 接受相应选项时，仍须满足本表的类型和访问限制。

```sql
SELECT id, amount
FROM paimon_prod.fixture.orders
WHERE dt = DATE '2026-12-30' AND amount = 10
ORDER BY id LIMIT 2;
```

同一语句的每个 BE 使用本地授权，按 FE 指定的快照和完整 Split 解码。单个读者顺序处理行组，多个 Split 可以独立读取。开启缓存后，只有可确定对象代际的读取才可共享命中。在默认不重试模式下，仍有必需输入的 BE 失联或文件读取失败会使查询失败。恢复节点后请重新提交查询，新语句可能选中更新的快照。

## 验证范围

`paimon` SQL 套件和 Paimon System 场景需要显式选择及独立发布的参考数据。默认 CI 不准备 Spark 样本。真实集群上的缓存命中、跨快照读取和故障恢复需另行验收。

### 首次查询与排查

以下示例假定已将目录指向独立发布的参考仓库。预期只有一行 `(10, 'snappy')`。该结果来自夹具定义，实际外部查询为 NOT_RUN。

```sql
SELECT id, value FROM paimon_prod.fixture.append_snappy ORDER BY id;
```

找不到表时，先核对目录类型、库名和仓库前缀。访问失败时分别检查 FE 和每个 BE 的端点、区域及读取授权。历史版本缺失时检查写入端的保留策略。遇到不支持的类型或表选项，需按当前 SDK 的读取能力选择数据，服务不会自动切换到 Java 读者。

FE 先由 SDK 生成完整分片计划，再分批交付。RPC 批次大小不能限定完整计划的峰值。大清单、宽列及长主键合并流的容量上限尚未实测。生产部署前请独立验证并发负载、缓存冷读与重读、取消后内存回落和故障恢复。

临时源码的差异与退出条件见仓库中的 `vendor/paimon-0.6.0/PATCH.md` 和 `vendor/paimon-mosaic-core-0.3.0/PATCH.md`。升级时按 `tests/system-test-runner/README.md` 的读取专项复验，并对照 `tests/sql/correctness/paimon` 中的八项参考答案。
