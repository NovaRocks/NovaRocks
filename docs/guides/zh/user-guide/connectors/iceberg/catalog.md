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

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

[数据源](../README.md) · [存储](../../storage/README.md)

Catalog 负责按名称查找表定义和提交快照。按[角色配置与类型选择](../../configuration/catalogs.md)安装同名文件。公开定义应匹配，访问凭据由各角色从本地取得。

## 查找 Iceberg 表

在 REST 或 Glue 目录中，用当前用户的权限列出可见的 Iceberg 表。按库名筛选能减少请求。Glue 的普通外部表、视图及物化视图不会列入结果。Hive Metastore 的名称清单无法区分表类型，查询这个系统表会报不支持。

```sql
SELECT table_schema, table_name
FROM ice_rest.system.iceberg_tables
WHERE table_schema = 'sales'
ORDER BY table_name;
```

## AWS Glue

在每个角色的 `catalog/orders_native.properties` 安装相同的公开定义。FE 使用 AWS SDK 访问 Glue Data Catalog。FE 与每台 BE 分别按[本机 S3 配置](../../storage/properties.md#s3auth-type)读取文件。示例假设各角色已有可用的 AWS 默认凭据，仓库路径归这个测试目录独占。请替换账号和桶。

```properties
connector.name=iceberg
iceberg.catalog.type=glue
hive.metastore.glue.region=eu-west-1
hive.metastore.glue.catalogid=123456789012
hive.metastore.glue.default-warehouse-dir=s3://example-bucket/iceberg
fs.s3.enabled=true
s3.region=eu-west-1
```

`hive.metastore.glue.catalogid` 选择目标账号，省略时使用调用身份的目录。跨账号需要授权源身份访问目标目录，并单独授予文件权限。指定 `hive.metastore.glue.endpoint-url` 时一并设置 Glue 区域。`hive.metastore.glue.pin-client-to-current-region` 默认关闭，未指定区域时由 SDK 的区域链查找。角色切换的 `hive.metastore.glue.sts.region` 独立解析，`hive.metastore.glue.sts.endpoint` 只和 STS 区域配合使用。

Glue 身份按以下次序选择。文件访问不会继承 Glue 的角色或静态密钥。

1. `hive.metastore.glue.use-web-identity-token-credentials-provider=true` 时使用 Web Identity。
2. 否则，配置 `hive.metastore.glue.iam-role` 时，由初始身份向 STS 请求该角色。可同时指定 `hive.metastore.glue.external-id`。
3. 初始身份或直接调用身份使用成对配置的 `hive.metastore.glue.aws-access-key` 和 `hive.metastore.glue.aws-secret-key`。未配齐时使用默认凭据链。请通过环境变量引用密钥。

已有表可用 [register_table 和 unregister_table](procedures.md#登记与注销-iceberg-基表) 交接。选择接收方 Catalog 后，在它的角色目录定义中加入 `iceberg.register-table-procedure.enabled=true`。该开关默认关闭，没有会话覆盖。登记前须确认 FE 可直接读取元数据文件，未指定文件名时还须能列举目录。BE 需要自己的数据访问凭据。

`hive.metastore.glue.skip-archive` 默认 true。设为 false 时，请求 Glue 在更新表时归档旧版本。它独立于 [Iceberg 元数据历史](table-properties.md#max_previous_versions)。

`hive.metastore.glue.max-connections` 默认 30，至少为 1。`hive.metastore.glue.max-error-retries` 默认 10，包含首次请求。配置检查接受 0，安装客户端时要求正数。按名删除失答后不自动重删。`iceberg.metadata.parallelism` 默认 8，设为 1 时串行列举各库。`iceberg.glue.cache-table-metadata` 默认开启。列清单可以复用与当前元数据指针对应的列投影。读取数据仍使用 Iceberg 元数据文件。

```sql
CREATE SCHEMA orders_native.scratch;
CREATE TABLE orders_native.scratch.receipts (id bigint, amount decimal(12, 2));
SELECT count(*) FROM orders_native.scratch.receipts;
SELECT snapshot_id FROM orders_native.scratch."receipts$snapshots";
```

新空表带有初始快照。表 `location` 优先，其次是库的 `location`，再其次是仓库下的 `<库名>.db`。`iceberg.unique-table-location` 默认 true，自动生成的位置带随机后缀，显式指定的位置保持原样。删除前先读[文件责任](lifecycle.md#删除-glue-基表)。

混合目录可列出其他表和视图。直接读取要求 Iceberg 基表，不会跳转到其他 Connector。展示时被拒绝或已消失的库可能没有表名，不能据此认定库为空。基表还支持 [INSERT 与 CTAS](dml.md#native-glue-写入)、修改列和表属性。暂不支持 Native 视图管理或 Lake Formation 授权。真实 AWS 上的跨账号授权和清理效果需要另行验收。

## REST 名称和建表位置

以下设置放在相应的 Catalog properties 文件中，按[配置矩阵](../../configuration/config-support.md)所列角色部署。仅在需要交接的接收目录启用注册。

```properties
iceberg.rest-catalog.nested-namespace-enabled=true
iceberg.rest-catalog.case-insensitive-name-matching=true
iceberg.register-table-procedure.enabled=true
```

- 嵌套命名空间默认关闭。开启后 `lake."org.sales".events` 对应 `org` 下的 `sales`，过程参数写作 `'org.sales'`。
- 忽略大小写默认关闭。开启时按当前身份可见的分页列表找唯一拼写，同名歧义报错。外部改名可能要等缓存过期。属性前缀为 `iceberg.rest-catalog.case-insensitive-name-matching.`。映射的 `cache-ttl` 默认 1 分钟，设为 0ms 可停用缓存，`cache-max-size` 默认 10000。列表的 `namespace-cache.enabled` 默认 true，`namespace-cache.max-size` 默认 10000。每份列表按条目数加一计权，超限只影响缓存。
- `iceberg.register-table-procedure.enabled` 默认 false。注册需要 FE 直接访问已有文件，不能与 REST 下发存储凭据同时启用。接管前先读[交接步骤](lifecycle.md#交接-rest-基表)。
- `iceberg.rest-catalog.server-assigned-table-location-enabled` 默认 false。显式位置优先。未指定位置时，默认从 Schema 位置派生，开启后交给服务。普通建表已知位置时走暂存，位置需由服务决定时先创建可见表再加载。缺表替换始终需要暂存支持，已有表替换保留原位置。
- `iceberg.rest-catalog.connection-timeout` 控制建连，`iceberg.rest-catalog.socket-timeout` 控制相邻读取的等待时间。可用 `5s`、`30s` 等时长，显式 0ms 关闭对应计时器，语句期限仍然生效。`iceberg.rest-catalog.max-retries` 默认 5，最小为 1，计首次请求之后允许的重试。服务协商结果也会影响重试次数。写操作结果未知且服务没有有效的请求重放保障时，客户端停止重发。

## REST 本地测试

[第一张 Iceberg 表](../../getting-started/first-iceberg-table.md)列出 REST、MinIO、两份角色目录和一次完整读写。已有服务时核实 REST URI、仓库、文件系统、地域以及是否需要额外认证。不要把宿主机端口带进同一 Compose 网络的容器。使用仓库生成的目录时，测试名称通常为 `ice_rest`，本教程创建的是 `lake`。

需要配置独立凭据服务时，看[静态部署示例](#iceberg-rest-和独立凭据服务)和[凭据续期边界](../../../../../adr/ADR-0151-credential-renewal-is-driven-by-the-consumer.md)。

如果计划创建受管物化视图，请先核对[REST 端点与存储表开关](materialized-views.md#先启用存储表能力)。普通视图能创建并不足以验证这项能力。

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

## 开启文件登记

将外部文件追加到已有表时，须在协调节点的 `catalog/<名称>.properties` 中设置 `iceberg.add-files-procedure.enabled=true`，默认关闭。该开关只允许调用 [`add_files`](dml.md#登记已有-parquet-文件)。目标必须可写。完整 ID 和整份无 ID 的 Parquet 可以同批登记，单份文件只有部分字段带 ID 时整批失败。接管已有 Iceberg 表则使用 [`register_table`](procedures.md#登记与注销-iceberg-基表)，两项开关独立。

## REST 认证

在各角色的 `catalog/<名称>.properties` 中选择目录认证方式和会话范围。两项都默认 `NONE`。它们是部署属性，不能用 SQL 的 `SET SESSION` 覆盖。[English](../../../../en/user-guide/connectors/iceberg/catalog.md)

| 属性 | 选择与效果 |
|---|---|
| `iceberg.rest-catalog.security` | `NONE` 关闭目录认证。`OAUTH2` 至少需要 `oauth2.credential` 或 `oauth2.token` 之一。`SIGV4` 使用本角色的 AWS 身份签署请求。 |
| `iceberg.rest-catalog.session` | `NONE` 使用角色部署身份。`USER` 按每次引用的用户建立目录上下文。`OAUTH2` 和 `SIGV4` 可向目录授权服务申请用户令牌。 |
| `iceberg.rest-catalog.session-timeout` | 非负 Duration，默认 `1h`。按空闲时间淘汰认证会话。`0ms` 关闭后续复用。令牌到期仍按授权服务的时间处理。 |

### 使用 SigV4 访问 Glue REST

在 FE 和参与查询的每台 BE 上安装同名目录。下面以 `catalog/orders_rest.properties` 为例。将示例账号和区域换成实际值，在各角色上提供 AWS 身份与相应文件权限。

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://glue.us-east-1.amazonaws.com/iceberg
iceberg.rest-catalog.warehouse=123456789012
iceberg.rest-catalog.security=SIGV4
iceberg.rest-catalog.signing-name=glue
iceberg.rest-catalog.server-assigned-table-location-enabled=true
fs.s3.enabled=true
s3.region=us-east-1
```

```sql
SHOW SCHEMAS FROM orders_rest;
SHOW TABLES FROM orders_rest.sales;
```

`warehouse` 选择服务端目录。普通 Glue 使用账号 ID。通过 Glue 访问已集成的 S3 Tables 时，例如将这一行改为 `iceberg.rest-catalog.warehouse=123456789012:s3tablescatalog/orders-bucket`。沿用 Glue 的 URI 和签名服务名，确认各角色获准访问目标表桶。这里不支持直连 S3 Tables 目录。上述路径由受控服务验证。真实 AWS 上的权限、端点和表桶行为仍需验收。

- `iceberg.rest-catalog.signing-name` 只在 `SIGV4` 下使用，默认 `execute-api`。访问 Glue 时显式填 `glue`。签名区域取必填的 `s3.region`。
- `s3.iam-role` 指定角色时先经 STS 换取身份。可配置 `s3.external-id`、`s3.sts.region`、`s3.sts.endpoint`。未指定角色时优先使用完整静态密钥对，否则使用默认身份链。文件系统允许匿名访问也必须提供目录签名身份。
- 默认 `session=NONE`。只有授权服务支持用户令牌交换时才设置 `iceberg.rest-catalog.session=USER`。目录请求会同时携带 AWS 签名和受签的原始授权。用户令牌不会改变 IAM 角色。
- `iceberg.rest-catalog.max-retries` 为正整数，默认 5，另计首次发送。服务可以在发现响应中覆盖。遇限流时按有效等待时间或指数退避重试，每次重新签名。变更结果未知时需要服务支持在有效期内按原操作键重放。它与 Iceberg 提交冲突重试分别计数。
- `iceberg.rest-catalog.server-assigned-table-location-enabled` 默认 `false`。开启后，普通新表未指定或继承位置时由服务选址。请先阅读[建表可见性和删除](lifecycle.md#rest-建表与删除)。

要让目录签发临时文件凭据，在每个角色的上述配置中加入 `iceberg.rest-catalog.vended-credentials-enabled=true`。各角色仍要能签署目录请求，并能访问目标对象端点。此时 `s3.aws-access-key` 和 `s3.aws-secret-key` 可以提供签名身份。文件读写仅用[原表授予的凭据](#每次表访问如何取得文件凭据)。目录签名失效、用户交换被拒和文件凭据过期需要分别排查。

使用独立凭据端点时，`SIGV4` 对最终 GET 签名。`session=USER` 还需要端点自己的授权，不能借用原表的用户令牌。若只有 FE 能使用该授权，BE 无法读写相应范围。可让已发布表按原用户重取表授权。暂存表不能按名称重取。

### 按用户访问 REST 目录

在已有的 REST 目录和静态对象存储配置上添加以下属性。令牌服务需要支持以目录服务为代理方的用户令牌交换。

```properties
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.session=USER
iceberg.rest-catalog.session-timeout=1h
iceberg.rest-catalog.oauth2.credential=${ENV:LAKE_REST_CREDENTIAL}
iceberg.rest-catalog.oauth2.server-uri=auth/token
```

将 `LAKE_REST_CREDENTIAL` 设为本机客户端凭据。相对端点 `auth/token` 追加到目录 URI 的路径后，省略端点时使用 `v1/oauth/tokens`，也可指定受信的绝对 HTTP(S) URI。作用域由 `iceberg.rest-catalog.oauth2.scope` 指定，配置了 `oauth2.token` 时不能再配置 scope。设置令牌和凭据两项时，先用令牌认证凭据申请，再用返回的令牌发现配置。

FE 根据当前查询、来源和连接器用户向授权服务申请令牌。服务需验证代理方的凭据，用户声明本身没有签名。SQL 登录令牌不传给目录。`SECURITY INVOKER` 视图沿用调用者，`SECURITY DEFINER` 视图按定义者读取基表。即使在同一语句中读同一快照，也要分别取得访问权限。写操作仍由提交语句的用户负责。`USER` 和 `NONE` 均可启用文件委派。

`iceberg.rest-catalog.oauth2.token-refresh-enabled` 与 `iceberg.rest-catalog.oauth2.token-exchange-enabled` 均默认 `true`。关闭后者会禁用续期时的交换，首次用户委派仍需成功。表和视图响应可以提供仅限当前操作的授权。读取旧视图定义时取权失败会停止替换。**创建成功后也可能收到 SQL 错误。** 如果空表或视图已经创建，随后授权失败，请先检查目录中的对象，避免重复提交。

### 向 REST 目录提供额外凭据

在 HTTPS 的首次语句 POST 中设置 `X-Trino-Extra-Credential`。例如，`token=<已编码的目录令牌>` 让目录按该令牌授权。多个字段用逗号分隔，只对值作 UTF-8 表单编码，原值的加号和等号分别写成 `%2B` 和 `%3D`。键区分大小写，同名取最后一个值，`internal$` 为保留前缀。非空项通过明文 HTTP 提交会收到 400。不要记录请求头或把真实凭据写入命令历史。

CLI 的 `--extra-credential` 使用 `credential=<客户端ID>:<密钥>`，JDBC 的 `extraCredentials` 使用 `credential:<客户端ID>:<密钥>`。也可以只提供密钥。ID 与密钥按首个冒号分开，分别去除首尾空白。客户端属性用分号分组，键和值须非空且只含非空格的可打印 ASCII 字符。类型键含冒号，请用原生 HTTP 发送。

使用 `USER` 和 `OAUTH2` 时按下表选择第一项。收到拒绝或无法续期时，请更新原凭据。目录不会改用下一项。

| 键 | 接收方 |
|---|---|
| `token` | 目录直接使用 Bearer 令牌 |
| `credential` | 令牌端点使用客户端凭据。首次申请继承目录父会话的认证头、scope 和已配置的 audience、resource |
| `urn:ietf:params:oauth:token-type:id_token`、`urn:ietf:params:oauth:token-type:access_token` | 令牌端点按此顺序选一个作为交换主体 |
| 未提供上述项 | 使用目录为当前读者生成的用户声明 |

请勿传入 `urn:ietf:params:oauth:token-type:jwt`。它与 USER 自动生成的声明重名，即使另有 `token` 或使用 `security=NONE` 也会冲突。`session=NONE` 忽略上述输入。定义者视图读取基表时不继承调用者的输入，即使两人同名。

**同一句访问的多个目录可能使用同一个键。** 默认目录不限制接收方，MySQL 也可能按同名配置读取登录字段。接收范围不同的作业请拆开连接和查询。若 Worker 必须用客户端目录凭据重新加载表才能取得文件授权，该访问不受支持。请配置各角色可独立使用的存储授权。

### Iceberg REST 和独立凭据服务

在 FE 和参与查询的 BE 上分别配置 `catalog/lake.properties`。本例沿用[入门配置的 `secrets.toml`](../../getting-started/README.md#2-创建两个角色目录)，各进程从环境变量读取 bearer token，再向 REST 服务申请 S3 临时凭据。示例关闭了令牌刷新和交换，长期运行时请按服务端要求配置续期。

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

在各角色进程的环境中设置 `LAKE_REST_TOKEN`。如果 REST 返回的凭据地址位于 `https://credentials.example`，两种角色都要在 `novarocks/catalog-extensions/lake.properties` 中授权这个地址。

```properties
iceberg.rest.allowed-credential-origins=https://credentials.example
```

多个允许项以逗号分隔。origin 使用准确的 scheme、host 和有效端口。FE 在派发前核对凭据路由，BE 在发送认证前用本机权限再次核对。未配置额外 origin 时，仅接受 `iceberg.rest-catalog.uri` 的 origin。

如需调整 FE 在派发变更后等待确认的时长，在同名扩展中设置 `novarocks.publication.evidence-timeout-ms`。取值为 1 至 2,147,483,647 毫秒，默认 300 秒。

### 每次表访问如何取得文件凭据

`iceberg.rest-catalog.vended-credentials-enabled` 默认 `false`。启用后，各角色需要连通原表的 REST 服务或获准的独立凭据端点。`USER` 使用原表委派时，各角色须能以本机凭据为原用户取得授权。两张表即使使用同一个仓库前缀，也分别签发、选择和续期。同一文件经定义者视图和直读访问时也按各自的读者处理。

目录、表和前缀的文件属性逐键覆盖。文件地址匹配最长的原始前缀，等长取先出现的项。比较时去掉前缀尾斜杠，按原文的 UTF-16 长度排序。没有命中才用表根凭据。选中项失效不会改用更宽的前缀。

- `client.refresh-credentials-endpoint` 可以是受信的绝对地址或相对目录 URI 基础路径的 `v1/...`。独立 GET 在 OAuth2 下优先使用合并后的 `token`，缺少时才用非空 `credential` 申请。BE 无法使用 FE 专有的表或前缀令牌，也不能用更宽的服务权限替代用户授权。`security=NONE` 不从文件属性推断 OAuth2。
- `client.refresh-credentials-enabled` 默认 `true`。关闭后 BE 仍会首次取权，材料到期后停止使用。`s3.session-token-expires-at-ms` 是可选的有符号 Unix 毫秒值。省略时不预取。
- 已发布表没有独立端点时，按原表重新取权并核对 UUID。暂存 `CREATE TABLE AS` 需要独立端点。如果暂存后才发现缺少授权，请核对目录的暂存结果。启用委派后，普通空表 `CREATE TABLE` 要求 `SIGV4`。如果服务立即创建了表却只返回元数据，FE 按原访问重新加载，核对 UUID 和位置后取得首份授权。已返回但不完整或不匹配的授权直接报错。

### 请求头与公开路由

启用文件委派后，目录客户端在令牌请求、配置发现、列表、存在性检查、读写和独立凭据请求中发送 `X-Iceberg-Access-Delegation: vended-credentials`。存在性检查只看状态码。BE 按 FE 确定的路由和有效策略使用本机身份获取文件凭据，BE 不读取 `/v1/config`。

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

认证、路由与变更的长期契约见 [ADR-0292](../../../../../adr/ADR-0292-install-catalogs-and-credentials-per-native-role.md) 与 [ADR-0175](../../../../../adr/ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md)。

## Hive Metastore

在各角色的 `catalog/hms.properties` 中写入以下内容，并按仓库协议补充文件系统设置。

```properties
connector.name=iceberg
iceberg.catalog.type=hive_metastore
hive.metastore.uri=thrift://metastore.example:9083
```

`hive.metastore.uri` 只接受一个 Thrift 地址。另在 `novarocks/catalog-extensions/hms.properties` 中设置 `hms.warehouse` 为实际仓库位置。

**Hive Metastore（HMS）是永久只读兼容入口。** NovaRocks 可以读取由 Spark 等外部引擎写入的表，查询元数据表并进行 branch 或 snapshot ID 时间旅行。HMS 上的建库、建表、ALTER、ref/view 变更、CTAS、DML、TRUNCATE、`add_files`、维护、ANALYZE、OPTIMIZE 与 MV 管理均在第一次外部副作用之前拒绝；不会因为这些请求写出数据或规划文件，也不会建立统计或 OPTIMIZE 作业。HMS 定义由各角色的部署文件管理。

被拒绝时，错误会说明 `Hive Metastore catalog is a read-only compatibility entry`，列出操作并提示使用 Iceberg REST catalog 写入。长期边界见 [ADR-0169](../../../../../adr/ADR-0169-read-only-hms-and-single-writer-admission.md)。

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

这三项是为不维护补丁而接受的回退，取舍与重新评估条件见 [HMS 版 ADR-0216](../../../../../adr/ADR-0216-hms-uses-upstream-catalog-with-read-fallbacks.md)。系统关系与无视图列举能力时的语义见 [ADR-0226](../../../../../adr/ADR-0226-engine-metadata-through-typed-system-relations.md)，固定列举额度的退役范围见 [ADR-0227](../../../../../adr/ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md)。

Hive 的 connector 实现与 runtime 构造入口为 `catalog/hive.rs` 和 `catalog_runtime::build_hms_catalog`。本地 HMS fixture 由 `docker/iceberg-hive/` 管理，连接选定的版本化 REST fixture 网络供 Spark/对象存储访问。运行 `iceberg-hms` 前先按该目录操作说明启动 HMS。HMS 用例按显式准备结果运行，准备者负责异常收尾。

## 生命周期与边界

共享项目升级由维护者用 Compose 在维护窗口操作。开发运行按选集消费共享或独占端点。
普通用例使用唯一 schema，READY 清理解除登记并保留发布数据。各 catalog 的支持面以
当前 connector 配置与原生验证为准。参见 [fixture 文档](../../../../../../docker/iceberg-rest/README.md)。
