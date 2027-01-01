# Paimon Connector

当前可以在静态 S3 Filesystem Catalog 中列库、列表和查看普通表的字段。数据扫描、历史选择、系统表和写操作尚未开放。NovaRocks 使用 paimon-rust 0.6.0 候选源码。临时依赖见 ADR-0483，存储授权见 ADR-0484。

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

## 验证范围

`connector/paimon-catalog-discovery` 为显式 System 场景。它消费已发布的 v2 样本，核对目录和 `compacted` 或 `schema` 阶段的字段。该场景不属于默认 CI。原有数据查询场景与 Paimon SQL 套件仍暂停。
