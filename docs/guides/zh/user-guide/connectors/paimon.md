# Paimon Connector

静态 S3 Filesystem Catalog 支持列库、列表、查看字段和查询普通 Parquet 追加表。历史选择、系统表、主键表和写操作尚未开放。NovaRocks 使用 paimon-rust 0.6.0 候选源码。临时依赖见 ADR-0483，存储授权见 ADR-0484。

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

目录按 `<database>.db/<table>` 定位，表定义与数据快照由 SDK 解释。列表中的表可能具有尚不支持的种类、选项或字段。遇到这些情况，查询会明确报错。暂不解析包含路径分隔符、分支或系统表语法的名称。

同一语句保留首次选择的字段、表位置和快照。无数据的表保留为空。只改列名时，新语句可以看到新定义，快照号仍可能与旧语句相同。每个主体分别取得读取授权。

外部写者须在查询与任务重试结束前保留 Schema、快照、清单和文件。NovaRocks 不写入租约或标签。Filesystem 通过受权位置与最早可读 Schema 的指纹识别对象，无法保证辨认同位置、同定义的重建。请避免在途复用路径。

## 查询追加表

表的全部字段须为 INT、BIGINT、DATE 或 STRING/VARCHAR。主键、删除向量、字段聚合、外部数据文件和非 Parquet 文件会触发拒绝。查询按字段 ID 绑定改名列。过滤、聚合、连接和全局 LIMIT 由执行引擎处理，当前版本仍读取完整逻辑行。

```sql
SELECT id, amount
FROM paimon_prod.fixture.orders
WHERE dt = DATE '2026-12-30' AND amount = 10
ORDER BY id LIMIT 2;
```

同一语句的每个 BE 使用本地授权，按 FE 指定的快照和完整 Split 解码。单个读者顺序处理行组，多个 Split 可以独立读取。开启缓存后，只有可确定对象代际的读取才可共享命中。在默认不重试模式下，仍有必需输入的 BE 失联或文件读取失败会使查询失败。恢复节点后请重新提交查询，新语句可能选中更新的快照。

## 验证范围

`paimon` SQL 套件和 Paimon System 场景需要显式选择及独立发布的参考数据。默认 CI 不准备 Spark 样本。真实集群上的缓存命中、跨快照读取和故障恢复需另行验收。
