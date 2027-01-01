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

# 协议、身份与存储配置项

[文件系统](README.md) · [验证每一步](verify.md) · [按文件查配置](../configuration/keys.md)

本页适用于 Iceberg，目录名例为 lake。每项均在 FE 与每台 BE 各自的角色目录配置。更改后先用该角色的环境[预检](../configuration/roles.md)，确认目录定义可用，再重启相关进程并验证成员和实际查询。字段未设置时不要自行把主机名、区域或凭据填成同一个值。

## 选择请求协议

| 路径 | 公共属性 | 同名扩展 | 实际检查 |
|---|---|---|---|
| S3 | `fs.s3.enabled=true`，按目标服务配置区域与端点 | 省略协议或显式 s3 | 区分虚拟主机式和路径式请求，前者要求桶名对应的域名可解析 |
| MinIO | [本地片段](README.md#s3-和-s3-兼容存储)以路径式访问 | 默认 s3 | 各个容器都能到达端点，校验签名时使用服务接受的区域 |
| 原生 OSS | 开启 S3 文件系统，显式指定端点和地域，例子使用虚拟主机式 | 字面值 oss | 存储实现不提供条件创建和预签名。按普通对象读写与 REST 提交边界评估操作 |

路径 `s3://bucket/key` 和 `oss://bucket/key` 都要结合 Catalog 的协议配置解释。只改 URI 前缀无法移植请求签名、权限或数据。原生 OSS 的公共配置片段如下，追加到已声明 Iceberg 的 `catalog/lake.properties`。这里选用本地静态凭据作为示例。

```properties
fs.s3.enabled=true
s3.endpoint=${ENV:OSS_ENDPOINT}
s3.region=${ENV:OSS_REGION}
s3.path-style-access=false
s3.aws-access-key=${ENV:OSS_ACCESS_KEY_ID}
s3.aws-secret-key=${ENV:OSS_ACCESS_KEY_SECRET}
```

在 `novarocks/catalog-extensions/lake.properties` 选择原生协议。

```properties
s3.storage-protocol=oss
```

## 公共文件 catalog/lake.properties

以下 S3 选项依赖 `fs.s3.enabled=true`。关闭文件系统时同时移除相关端点、身份和扩展。使用外部变量时由本地进程解析。

### `fs.s3.enabled`

<!-- doc:config catalog/*.properties -->

`fs.s3.enabled=true`。布尔，默认 false。S3、MinIO 和原生 OSS 都需要显式启用。关闭时保留从属配置可能收到 requires fs.s3.enabled=true。检查后用实际列查询验证。

### `fs.native-s3.enabled`

<!-- doc:config catalog/*.properties -->

Hive 目录也接受这个 `fs.s3.enabled` 的别名。两者只写一个。

### `s3.cross-region-access`

<!-- doc:config catalog/*.properties -->

Hive 目录的布尔配置，默认关闭。使用 S3 协议访问其他区域的桶时可以启用，协调器与 Worker 需要设置相同的值。原生 OSS 不支持开启此项。

### `s3.endpoint`

<!-- doc:config catalog/*.properties -->

`s3.endpoint=${ENV:AWS_S3_ENDPOINT}`。HTTP 或 HTTPS 地址，不含凭据。没有统一的部署地址。OSS 必填，MinIO 显式给出目标服务。地址能解析仍须从各进程验证连接。

### `s3.region`

<!-- doc:config catalog/*.properties -->

`s3.region=${ENV:AWS_REGION}`。非空地域文本。S3 缺省时按顺序查询本进程的 `AWS_REGION`、当前 AWS Profile 和 EC2 实例元数据。Profile 由 `AWS_PROFILE` 选择，默认 `default`。两份共享文件都设置区域时，凭据文件优先。自定义端点、匿名访问和 REST 下发凭据也需要区域。启动时无法解析区域会报错。OSS 要求显式声明。签名或地域错误时核对桶、端点和区域三者。

### `s3.path-style-access`

<!-- doc:config catalog/*.properties -->

`s3.path-style-access=true`。布尔，默认 false。true 将桶放入 URL 路径，false 使用虚拟主机式寻址。桶名解析失败、证书主机名不符时查这一项与 DNS。

### `s3.auth-type`

<!-- doc:config catalog/*.properties -->

枚举，默认 `DEFAULT`。仅配置在 Catalog 文件中。选择 `DEFAULT` 时先用显式静态密钥对，缺少其中一项会报错。两项都未配置时，各角色依次查找环境变量、Web Identity、共享 Profile、容器凭据、EC2 实例角色。首次成功后复用该来源。续期失败或服务拒绝时不会换用其他账号。

`IAM_ROLE` 通过 STS 取得目标角色。`WEB_IDENTITY` 只使用本机 `AWS_WEB_IDENTITY_TOKEN_FILE` 和 `AWS_ROLE_ARN`，可选 `AWS_ROLE_SESSION_NAME`。`ANONYMOUS` 发送无签名请求，适用于公开对象。后两种模式都不能同时配置静态凭据、外部 ID 或 STS 端点和区域。

以下示例让各进程通过本机基础身份取得同一跨账号角色。将账号和角色名替换为信任策略允许的值。

```properties
fs.s3.enabled=true
s3.region=eu-west-1
s3.auth-type=IAM_ROLE
s3.iam-role=arn:aws:iam::123456789012:role/orders-reader
```

### `s3.iam-role`

<!-- doc:config catalog/*.properties -->

目标 IAM 角色 ARN，无默认值。仅 `s3.auth-type=IAM_ROLE` 时必须设置。显式静态密钥对可用于签署 AssumeRole 请求，否则使用默认凭据链。

### `s3.role-session-name`

<!-- doc:config catalog/*.properties -->

AssumeRole 会话名，默认 `trino-filesystem`。例如 `s3.role-session-name=orders-reader`。Web Identity 使用自身的环境配置。

### `s3.external-id`

<!-- doc:config catalog/*.properties -->

可选的外部 ID，无默认值。按目标角色信任策略提供。DEFAULT 模式单独配置该值不会触发 AssumeRole。

### `s3.sts.endpoint`

<!-- doc:config catalog/*.properties -->

可选的 STS 服务地址。未设置时由 AWS SDK 选择。只影响 AssumeRole，文件请求仍发往 S3 端点。

### `s3.sts.region`

<!-- doc:config catalog/*.properties -->

可选的 STS 签名区域，优先于 `s3.region`。两者都未配置时使用本机解析到的区域。

### `s3.aws-access-key`

<!-- doc:config catalog/*.properties -->

`s3.aws-access-key=${ENV:AWS_S3_ACCESS_KEY_ID}`。无默认值，静态方式使用非空访问标识。须同时提供密钥，不能与 REST 下发或 ECS 角色来源混用。只核对变量是否能解析。

### `s3.aws-secret-key`

<!-- doc:config catalog/*.properties -->

`s3.aws-secret-key=${ENV:AWS_S3_SECRET_ACCESS_KEY}`。无默认值，静态方式的非空密钥。与标识成对轮换。不要把原值放入诊断、截图或版本库。变量缺失先查角色的启动环境。

## 同名扩展 novarocks/catalog-extensions/lake.properties

身份来源只选一种。静态方式提供访问标识和密钥，临时凭据还要提供令牌。REST 下发时按 [Catalog 认证配置](../connectors/iceberg/catalog.md) 启用 `iceberg.rest-catalog.vended-credentials-enabled`，去掉显式的本地 S3 凭据和 ECS 设置。ECS 模式读取角色提供的凭据，需要下列角色名和两份授权范围文件。不声明任何来源时不能仅凭预检成功判定有对象访问权。

以下是 ECS 模式片段。与前面的静态例子互斥。保留 fs.s3.enabled、端点、区域和所选协议，移除静态凭据。

```properties
s3.credential-source=aliyun-ecs-ram-role
s3.role-name=lake-role
s3.metadata.scope-prefixes-file=metadata.json
s3.data.scope-prefixes-file=data.json
```

两个 JSON 文件各存一个 URI 前缀数组，例如 `["s3://example-bucket/lake/metadata/"]` 和 `["s3://example-bucket/lake/data/"]`。请按实际对象布局划分范围。相对路径由扩展文件所在目录解析。

### `s3.storage-protocol`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

`s3.storage-protocol=oss`。字面枚举 s3 或 oss，缺省 s3。FE 与 BE 要一致。原生 OSS 缺少 endpoint 或 region 会被拒绝。用同一测试表确认读写请求走预期服务。

### `s3.session-token`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

`s3.session-token=${ENV:AWS_SESSION_TOKEN}`。可选非空文本，无默认值。静态临时凭据的第三项，随配套标识和密钥一起更新。令牌过期时核对实际访问失败的角色。

### `s3.credential-source`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

`s3.credential-source=aliyun-ecs-ram-role`。缺省不选择 ECS。当前仅接受该枚举，不能同时声明静态材料或 REST 下发。预检后还要核实当前实例绑定的角色。

### `s3.role-name`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

`s3.role-name=lake-role`。ECS 模式必填的合法角色名，无默认值。缺失或与来源不匹配会报错，分别检查 FE 和 BE 的角色授权。

### `s3.metadata.scope-prefixes-file`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

`s3.metadata.scope-prefixes-file=metadata.json`。ECS 模式必填的非空文件名，无默认值。FE 使用元数据范围。检查文件可读、JSON 内容及真实清单和元数据路径。

### `s3.data.scope-prefixes-file`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

`s3.data.scope-prefixes-file=data.json`。ECS 模式必填的非空文件名，无默认值。BE 使用数据范围，核对数据及相关删除文件。两份范围在启动时读取，缺一不可。

## 只允许关闭的公共开关

这些布尔键写在 `catalog/lake.properties`，默认 false。省略或写 false 可通过这一项的校验，true 会在启动预检阶段被拒绝，诊断包含 `enables an unsupported capability`。若在可用后端上迁移，先核对实际位置与服务能力。

### `fs.hadoop.enabled`

<!-- doc:config catalog/*.properties -->

`fs.hadoop.enabled=false`。不能据此启用 Hadoop 或 HDFS。HMS 只提供目录信息。

### `fs.local.enabled`

<!-- doc:config catalog/*.properties -->

`fs.local.enabled=false`。不能借此共享 FE 的本地路径，同一绝对路径也需在访问它的进程环境中解释。

### `fs.azure.enabled`

<!-- doc:config catalog/*.properties -->

`fs.azure.enabled=false`。不能据此开启 Azure Blob 或 ADLS Gen2 访问。

### `fs.gcs.enabled`

<!-- doc:config catalog/*.properties -->

`fs.gcs.enabled=false`。不能据此开启 GCS 原生访问。

### `fs.cache.enabled`

<!-- doc:config catalog/*.properties -->

Iceberg 目录的磁盘缓存开关，布尔值，默认 `false`。开启后 FE 和 BE 按目录使用各自的 `alluxio` 管理器。两端都要[部署磁盘缓存](../administration/resources.md#文件系统缓存)。开发构建可在 CREATE CATALOG 的 WITH 中写 `"fs.cache.enabled" = 'true'`。

### `iceberg.metadata-cache.enabled`

<!-- doc:config catalog/*.properties -->

布尔值，默认 `true`。FE 选择快照后按当前访问绑定复用不可变的元数据文件。仅在 `fs.cache.enabled=false` 时生效，此时关闭本项会直读。启用磁盘后，两种取值都走磁盘管理器。该属性不改变 BE 数据读取和会话属性。各角色使用一致的目录属性。容量和保留时间见[缓存管理器](../configuration/http-keys.md#cache-managerconfig-files)。

开发构建在创建 Iceberg 目录时可写 `"iceberg.metadata-cache.enabled" = 'false'`。键名使用双引号，值为字符串常量表达式。

### `s3.security-mapping.enabled`

<!-- doc:config catalog/*.properties -->

`s3.security-mapping.enabled=false`。不能按此启用 Trino S3 安全映射。核对角色本身的身份和前缀授权。
