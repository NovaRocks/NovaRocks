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

生产部署的 FE 与各 BE 从各自的角色配置目录安装 catalog。默认目录是角色配置目录下的 `catalog/`。同一角色目录中的 `novarocks/catalog-extensions/` 为同名 Trino 文件补充 NovaRocks 属性，`novarocks/catalog/` 用于暂停读取的 Paimon 定义。`config.properties` 中的 `catalog.config-dir` 可覆盖公共目录。相对路径以 `node.data-dir` 为基准，其中 `etc/…` 指向本角色的配置目录。显式指定的目录必须存在。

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

找不到 Catalog 时，先检查文件名、启用状态和预检输出。找不到匹配的计算节点时，再对照各角色的文件及重启记录。能列库但读文件失败时，检查 BE 到存储的路径和权限。见[完整接入与错误对照](../../zh/user-guide/getting-started/first-iceberg-table.md)。

## Iceberg REST 和独立凭据服务

在 FE 和需要运行 `lake` fragment 的 BE 放置同名 `catalog/lake.properties`。以下示例使用每个进程分别注入的 bearer 和 REST vended S3 credentials。长期运行时按部署的 token 生命周期选择并配置 OAuth2 刷新所需材料。

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://catalog.example
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.token=${ENV:LAKE_REST_TOKEN}
iceberg.rest-catalog.oauth2.token-refresh-enabled=false
iceberg.rest-catalog.oauth2.token-exchange-enabled=false
iceberg.rest-catalog.vended-credentials-enabled=true
fs.s3.enabled=true
s3.region=us-east-1
```

`LAKE_REST_TOKEN` 在每个角色的进程环境中设置。FE 使用本角色身份访问 REST 元数据。需要对象存储授权的 BE 使用本角色身份获取和续期自己的 S3 credentials。如果 REST 声明的凭据请求指向 `https://credentials.example`，在两种角色同名的 `novarocks/catalog-extensions/lake.properties` 写入：

```properties
iceberg.rest.allowed-credential-origins=https://credentials.example
```

多个允许项以逗号分隔。origin 使用准确的 scheme、host 和有效端口。FE 在派发前核对凭据路由，BE 在发送认证前用本机权限再次核对。未配置额外 origin 时，仅接受 `iceberg.rest-catalog.uri` 的 origin。

如果 REST 部署原来设置了 `novarocks.publication.evidence-timeout-ms`，把原值放进同名扩展。参数范围为 1 至 2,147,483,647 毫秒，缺省 300 秒。两个角色声明相同的值，FE 用它授予已派发变更的证据观察阶段。

## Iceberg HMS

Iceberg HMS 在公共目录声明 `connector.name=iceberg`、`iceberg.catalog.type=hive_metastore` 和单个 `hive.metastore.uri=thrift://host:port`，同名扩展声明 `hms.warehouse`。Iceberg 角色目录要求显式选择 `rest` 或 `hive_metastore`。

## 原生阿里云 OSS

在每个角色的 catalog 属性中声明 `fs.s3.enabled=true`、`s3.endpoint=https://oss-cn-beijing-internal.aliyuncs.com`、`s3.region=cn-beijing` 和 `s3.path-style-access=false`。在 REST 或 HMS 的同名 NovaRocks 扩展中显式声明 `s3.storage-protocol=oss`。AWS S3 与 MinIO 继续使用缺省协议 `s3`。`s3://` 与 `oss://` 路径均使用 catalog 声明的协议。

原生 OSS 的能力表将条件创建与预签名（presign）标为不支持。直接调用 OSS 预签名接口会返回 `Unsupported`。REST catalog 由服务端提交表元数据，受管数据文件通过普通对象写入。

FE 和 BE 的产品身份按各自获准的前缀配置对象读、写、删、中止分段上传及按前缀限制的列举权限。使用以下 RAM policy 示例时，以实际桶名和角色前缀替换样例值。

```json
{
  "Version": "1",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["oss:GetObject", "oss:PutObject", "oss:DeleteObject", "oss:AbortMultipartUpload"],
      "Resource": ["acs:oss:*:*:example-bucket/lake/role-prefix/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["oss:ListObjects"],
      "Resource": ["acs:oss:*:*:example-bucket"],
      "Condition": {"StringLike": {"oss:Prefix": ["lake/role-prefix/*"]}}
    }
  ]
}
```

开发机上的 REST 服务、Spark 和兼容客户端使用同地域的 S3 兼容端点 `https://s3.oss-cn-beijing-internal.aliyuncs.com` 及各自的凭据配置。[OSS RAM Policy](https://www.alibabacloud.com/help/en/oss/user-guide/access-control-base-on-ram-policy)

## 开发动态目录

开发构建的 FE 可在 `config.properties` 选择 `catalog.management=dynamic` 与 `catalog.store=memory`。BE 选择 `catalog.management=dynamic` 并省略 `catalog.store`。此模式用 `CREATE CATALOG` 和 `DROP CATALOG` 管理该 FE 进程中的开发目录。FE 重启后重新执行创建。SQL 定义必须指定 `iceberg.catalog.type` 为 `rest` 或 `hive`。发布构建在启动预检拒绝动态模式。

## 迁移与滚动部署

1. 将需要保留的 catalog 定义导出到各角色的静态属性文件。为实际需要访问 Connector 的角色配置本地身份，保留湖上数据和 FE 的其余状态。
2. 通过同名文件将一致的公共定义、扩展和 scope 内容下发到 FE 与足够的 BE。准确的声明内容决定版本。各角色的访问凭据仍独立发放。
3. 分批更新时，为仍使用旧版本与开始使用新版本的 fragment 分别预留 BE 容量。某个版本的 catalog 只在声明了该版本并已通过准入的 BE 上放置。
4. 回退时成套恢复原二进制、角色配置、本地身份及授权范围。提前保留旧配置及重建旧目录所需的输入。

`oss_parquet_probe` 使用 `--etc-dir /path/to/be --catalog analytics` 选择已部署的静态 Iceberg catalog。BE 的 catalog 必须声明静态 S3 凭据与 `s3.endpoint`。传入本轮需要检查的 `--prefix` 和 `--access-domain`。
