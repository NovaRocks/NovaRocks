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

生产部署的 FE 与各 BE 从各自的角色配置目录安装 catalog。默认目录是角色配置目录下的 `catalog/`。同一角色目录中的 `novarocks/catalog-extensions/` 为同名 Trino 文件补充 NovaRocks 属性，`novarocks/catalog/` 用于 Hadoop 等 NovaRocks 专有定义。`config.properties` 中的 `catalog.config-dir` 可覆盖公共目录。相对路径以 `node.data-dir` 为基准，其中 `etc/…` 指向本角色的配置目录。显式指定的目录必须存在。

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

文件名去掉 `.properties` 即准确的 catalog 名。使用小写名称，`system` 和 `default_catalog` 由 NovaRocks 保留。文件中的属性使用 Java Properties 语法。显式设置的 `disabled_catalogs` 和 `skip_catalogs` 都使用准确的 catalog 名。缺省目录不存在时，角色仍可启动内置目录。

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

## HMS 与 Hadoop

Iceberg HMS 在公共目录声明 `connector.name=iceberg`、`iceberg.catalog.type=hive_metastore` 和单个 `hive.metastore.uri=thrift://host:port`，同名扩展声明 `hms.warehouse`。Hadoop 在 NovaRocks 专有目录声明 `connector.name=iceberg`、`iceberg.catalog.type=hadoop` 和 `iceberg.catalog.warehouse`。

### 原生阿里云 OSS

在每个角色的 catalog 属性中声明 `fs.s3.enabled=true`、`s3.endpoint=https://oss-cn-beijing-internal.aliyuncs.com`、`s3.region=cn-beijing` 和 `s3.path-style-access=false`。在 REST 或 HMS 的同名 NovaRocks 扩展中声明 `s3.storage-protocol=oss`。Hadoop 在 `novarocks/catalog/` 的专有文件中声明同一属性。未声明协议时使用 `s3`。`s3://` 与 `oss://` 路径均使用 catalog 里声明的协议。

在 Hadoop 测试 catalog 的 OSS 目标上，只有普通命名空间且从未启用版本控制的桶才可声明 `s3.oss.conditional-create.enabled=true`。部署方须在使用期间维持这两项条件。声明缺省或为 `false` 时，要求原子安装的 Hadoop 操作在准备阶段报告 `FeatureUnsupported`。REST catalog 按原提交协议写入，受管数据文件使用普通对象写入。[OSS PutObject](https://www.alibabacloud.com/help/en/oss/developer-reference/putobject)

部署身份对目标桶单独授予 `oss:GetBucketInfo`，例如 `{"Effect":"Allow","Action":["oss:GetBucketInfo"],"Resource":["acs:oss:*:*:example-bucket"]}`。部署预检读取命名空间与版本控制状态后决定是否声明条件创建。FE 和 BE 的产品身份按各自被授权的前缀配置读、写、删和中止分段上传权限。例如角色可使用以下 RAM policy，以实际桶名和角色前缀替换样例值。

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

FE/BE 的产品身份仅需对象操作权限和按前缀限制的列举权限。桶配置读取归部署身份，历史版本读取权限 `oss:GetObjectVersion` 不用于受管文件读回。开发机上 REST 服务和 Spark 作为独立 S3 客户端使用对应的兼容端点和各自的凭据配置。[OSS GetBucketInfo](https://help.aliyun.com/zh/oss/developer-reference/getbucketinfo) · [OSS RAM Policy](https://www.alibabacloud.com/help/en/oss/user-guide/access-control-base-on-ram-policy)

## 开发动态目录

开发构建的 FE 可在 `config.properties` 选择 `catalog.management=dynamic` 与 `catalog.store=memory`。BE 选择 `catalog.management=dynamic` 并省略 `catalog.store`。此模式用 `CREATE CATALOG` 和 `DROP CATALOG` 管理该 FE 进程中的开发目录。FE 重启后重新执行创建。发布构建在启动预检拒绝动态模式。

## 迁移与滚动部署

1. 将旧 `[catalog_source]`、v3 catalog 快照与 `[[connector.credentials]]` 转换为各角色的属性文件和实际使用的本地身份。将旧动态目录中需要长期保留的定义导出并安装为静态文件。保留原湖中数据和 StateStore 中的其他状态。
2. 通过同名文件将一致的公共定义、扩展和 scope 内容下发到 FE 与足够的 BE。准确的声明内容决定版本。各角色的访问凭据仍独立发放。
3. 分批更新时，为仍使用旧版本与开始使用新版本的 fragment 分别预留 BE 容量。某个版本的 catalog 只在声明了该版本并已通过准入的 BE 上放置。
4. 回退时成套恢复原二进制、角色配置、本地身份及授权范围。提前保留旧配置及重建旧目录所需的输入。

`oss_parquet_probe` 使用 `--etc-dir /path/to/be --catalog analytics` 选择已部署的静态 Iceberg catalog。BE 的 catalog 必须声明静态 S3 凭据与 `s3.endpoint`。传入本轮需要检查的 `--prefix` 和 `--access-domain`。
