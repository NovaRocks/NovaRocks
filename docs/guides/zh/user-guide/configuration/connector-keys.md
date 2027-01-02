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

# Catalog、Iceberg 与扩展选项

[按完整键名查找](keys.md) · [配置预检](roles.md) · [配置总览](README.md) · [四机部署与角色凭据](../deployment/linux-cluster.md#交付凭据和角色目录)

公共文件放在 `catalog/lake.properties`，同名扩展为 `novarocks/catalog-extensions/lake.properties`，两者随角色启动读取。下列默认值来自当前目录声明，服务端还可能按协议提供目录配置。变更后在各角色预检、重启并核对成员资格。文件系统见[协议和身份](../storage/properties.md)。

## 选择目录和元数据服务

优先阅读 [Iceberg 连接示例](../connectors/iceberg/catalog.md)。不同目录模式的专用配置不能混写。表中角色表示使用设置的一方，部署时仍需按角色准备同名的完整目录定义。先在 FE 列出目录、Schema 和表，再检查 BE 清单与实际列查询。

### `connector.name`

<!-- doc:config catalog/*.properties -->

公共 Catalog 可选择 `iceberg`、`hive` 或 `mysql`。Paimon 配置使用下方专属文件，不能仅替换这一行。

`catalog/*.properties` · FE、BE · 连接器名字，字面量 · 选用此模式时必填。示例为 `connector.name=iceberg`。

### `iceberg.catalog.type`

<!-- doc:config catalog/*.properties -->

可连接 REST 目录、AWS Glue Data Catalog 或只读的 HMS。切换类型之前先核对原有元数据、文件位置和对应认证。

`catalog/*.properties` · FE、BE · REST、GLUE 或 HIVE_METASTORE · 选用此模式时必填。示例为 `iceberg.catalog.type=REST`。

### `iceberg.rest-catalog.uri`

<!-- doc:config catalog/*.properties -->

REST 服务入口。FE 用于目录请求，使用下发凭据的角色还要校验实际接收端。连接错误先核对主机、协议和网络范围。

`catalog/*.properties` · FE、BE · 非空 HTTP(S) 地址 · 选用此模式时必填。示例为 `iceberg.rest-catalog.uri=https://catalog.example`。

### `iceberg.rest-catalog.warehouse`

<!-- doc:config catalog/*.properties -->

REST 初始仓库标识，具体含义由目录服务确定。能访问服务但找不到库时核对这个选择。

`catalog/*.properties` · FE · 文本 · 没有默认值。示例为 `iceberg.rest-catalog.warehouse=warehouse_a`。

### `iceberg.rest-catalog.prefix`

<!-- doc:config catalog/*.properties -->

REST 初始路径前缀，核对服务端期望的表路由，避免将桶路径误写在此处。

`catalog/*.properties` · FE · 文本 · 没有默认值。示例为 `iceberg.rest-catalog.prefix=tenant_a`。

### `iceberg.rest-catalog.nested-namespace-enabled`

<!-- doc:config catalog/*.properties -->

FE 默认只接受单层命名空间。设置为 `true` 后，表名 `lake."org.sales".orders` 指向 `org` 下的 `sales`。传给目录过程的 Schema 名写作 `'org.sales'`。默认 `false`。

### `iceberg.rest-catalog.case-insensitive-name-matching`

<!-- doc:config catalog/*.properties -->

FE 按当前访问身份列举可见名称，忽略大小写查找唯一匹配项，再用目录中的拼写访问。若同时可见 `Orders` 和 `ORDERS`，查找会报歧义。默认 `false`。

### `iceberg.rest-catalog.case-insensitive-name-matching.cache-ttl`

<!-- doc:config catalog/*.properties -->

FE 从写入缓存时开始计算名称映射和可见列表的有效期，默认 `1m`。其他客户端改名后，旧拼写可能在这段时间内仍被使用。非负时长，设为 `0ms` 停用两种缓存。

### `iceberg.rest-catalog.case-insensitive-name-matching.cache-max-size`

<!-- doc:config catalog/*.properties -->

FE 最多缓存多少条已解析的名称映射。正整数，默认 `10000`。与可见列表的容量分开设置。

### `iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.enabled`

<!-- doc:config catalog/*.properties -->

忽略大小写查找时，FE 可复用相同身份、相同父级下的命名空间或表列表。默认 `true`。设为 `false` 后仍可缓存单个名称的映射。

### `iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.max-size`

<!-- doc:config catalog/*.properties -->

FE 缓存的可见列表总权重上限，正整数，默认 `10000`。每份列表按条目数加一计权。超过容量的列表仍可用于本次解析。

### `iceberg.rest-catalog.connection-timeout`

<!-- doc:config catalog/*.properties -->

FE 和 BE 建立 REST 连接的等待时长。非负时长，默认未设置。示例为 `5s`。设为 `0ms` 关闭此计时器，语句期限仍生效。

### `iceberg.rest-catalog.socket-timeout`

<!-- doc:config catalog/*.properties -->

FE 和 BE 等待 REST 响应相邻两次读取的最长间隔。非负时长，默认未设置。示例为 `30s`。设为 `0ms` 关闭此计时器，语句期限仍生效。

### `iceberg.rest-catalog.session`

<!-- doc:config catalog/*.properties -->

`NONE` 使用角色本地的服务身份。`USER` 配合 `OAUTH2` 按当前引用的用户取得授权。定义者视图按定义者访问基表。当前 `USER` 需要静态存储配置。参见[按用户访问 REST 目录](../connectors/iceberg/catalog.md#按用户访问-rest-目录)。

`catalog/*.properties` · FE、BE · NONE、USER · 默认值为 `NONE`。示例为 `iceberg.rest-catalog.session=USER`。

### `iceberg.rest-catalog.session-timeout`

<!-- doc:config catalog/*.properties -->

从上次访问开始计算认证会话的空闲时间。设为 `0ms` 时不复用缓存。延长空闲时间不会延长授权服务签发的令牌有效期。

`catalog/*.properties` · FE、BE · 非负时长 · 默认值为 `1h`。示例为 `iceberg.rest-catalog.session-timeout=30m`。

### `iceberg.security`

<!-- doc:config catalog/*.properties -->

Iceberg 目录安全模式。两角色保留相同声明，只有 FE 加载实例策略。系统策略和实例策略都要放行。SYSTEM 暂不支持。外部存储凭据单独配置。

`catalog/*.properties` · FE、BE · ALLOW_ALL、READ_ONLY、FILE · 默认值为 `ALLOW_ALL`。示例为 `iceberg.security=ALLOW_ALL`。

### `security.config-file`

<!-- doc:config catalog/*.properties -->

选择 FILE 的单个 Iceberg 实例规则。部署者控制该来源，使用受信目录或 HTTPS。规则与[披露示例](../security/access.md#核对列和清单)对应。

`catalog/*.properties` · FE · 本地路径或 HTTP(S) URL · FILE 必填。示例为 `security.config-file=/etc/novarocks/lake.json`。

### `security.json-pointer`

<!-- doc:config catalog/*.properties -->

从该 JSON 文档选择规则对象。指向缺失字段或非对象会导致加载失败。

`catalog/*.properties` · FE · JSON Pointer · 默认取根对象。示例为 `security.json-pointer=/lake`。

### `security.refresh-period`

<!-- doc:config catalog/*.properties -->

期限从成功加载起算。到期后首次检查等待刷新，读取失败时该检查报错，后续检查可重试。

`catalog/*.properties` · FE · 时长，至少 1ms · 默认沿用初装版本。示例为 `security.refresh-period=1m`。

### `hive.metastore.authentication.type`

<!-- doc:config catalog/*.properties -->

Iceberg 和 Hive 的 HMS 认证模式都只实现 NONE。Hive 的 BE 也校验该选择。

`catalog/*.properties` · FE · 仅 NONE · 默认值为 `NONE`。示例为 `hive.metastore.authentication.type=NONE`。

### `hive.iceberg-catalog-name`

<!-- doc:config catalog/*.properties -->

Hive 目录遇到 Iceberg 表时转交的 NovaRocks 目录名。默认不转发。各角色声明相同的值，例如 `hive.iceberg-catalog-name=hms`。会话可用 `iceberg_catalog_name` 覆盖本方向的选择。

### `iceberg.hive-catalog-name`

<!-- doc:config catalog/*.properties -->

Iceberg 的 HMS 目录遇到普通 Hive 表时转交的 NovaRocks 目录名。协调器读取，默认不转发。例如 `iceberg.hive-catalog-name=shop`。会话可用 `hive_catalog_name` 覆盖。两端如何配对见[表重定向](../connectors/iceberg/catalog.md#在两个目录之间重定向读表请求)。

### `hive.metastore.uri`

<!-- doc:config catalog/*.properties -->

Iceberg HMS 和 Hive 目录都可以配置一个或多个逗号分隔的 Thrift 地址。FE 为各目录独立选择地址和初始化身份。Hive 的 BE 也要声明相同的地址。

`catalog/*.properties` · FE 访问，Hive 的 BE 校验 · Thrift URI · 选用此模式时必填。示例为 `hive.metastore.uri=thrift://metastore.example:9083`。

### `hms.warehouse`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

HMS 同名扩展中的仓库，配合 metastore URI 使用。不要在 REST 模式设置，文件访问仍需单独验证。

`novarocks/catalog-extensions/*.properties` · FE · 仓库位置，非空 · 选用此模式时必填。示例为 `hms.warehouse=s3://example-bucket/warehouse`。

## AWS Glue 目录

在 `catalog/*.properties` 中设置 `iceberg.catalog.type=GLUE`。以下参数由 FE 使用。访问 Glue 的凭据和角色各自访问对象存储的凭据分开配置。

### `hive.metastore.glue.catalogid`

<!-- doc:config catalog/*.properties -->

指定目标 Glue Data Catalog ID。省略时使用调用方账号的目录。

### `hive.metastore.glue.region`

<!-- doc:config catalog/*.properties -->

Glue 服务所在的 AWS 区域。指定 Glue 端点时必须一并设置。

### `hive.metastore.glue.endpoint-url`

<!-- doc:config catalog/*.properties -->

可选的 Glue HTTP(S) 服务地址。地址中不能包含用户凭据、查询参数或片段。

### `hive.metastore.glue.pin-client-to-current-region`

<!-- doc:config catalog/*.properties -->

未指定区域时从当前环境解析 AWS 区域，默认 `false`。显式区域优先。

### `hive.metastore.glue.aws-access-key`

<!-- doc:config catalog/*.properties -->

FE 访问 Glue 的静态访问密钥 ID，与 `hive.metastore.glue.aws-secret-key` 配对使用。

### `hive.metastore.glue.aws-secret-key`

<!-- doc:config catalog/*.properties -->

与访问密钥 ID 配套的密钥。可用 `${ENV:GLUE_SECRET}` 引用 FE 环境变量。

### `hive.metastore.glue.use-web-identity-token-credentials-provider`

<!-- doc:config catalog/*.properties -->

使用 Web 身份令牌取得 Glue 凭据，默认 `false`。

### `hive.metastore.glue.iam-role`

<!-- doc:config catalog/*.properties -->

访问 Glue 时要扮演的 IAM 角色 ARN。

### `hive.metastore.glue.external-id`

<!-- doc:config catalog/*.properties -->

扮演 Glue 角色时传给 STS 的外部 ID。

### `hive.metastore.glue.sts.region`

<!-- doc:config catalog/*.properties -->

取得 Glue 角色凭据时访问的 STS 区域。

### `hive.metastore.glue.sts.endpoint`

<!-- doc:config catalog/*.properties -->

可选的 STS HTTP(S) 地址，配置了 STS 区域才会生效。

### `hive.metastore.glue.max-connections`

<!-- doc:config catalog/*.properties -->

并发调用 Glue 的上限，取正整数，默认 `30`。

### `hive.metastore.glue.skip-archive`

<!-- doc:config catalog/*.properties -->

FE 更新 Glue 表时是否跳过归档上一版 Glue 表定义，默认 `true`。此设置独立于 Iceberg 的历史元数据保留和文件缓存。

### `hive.metastore.glue.max-error-retries`

<!-- doc:config catalog/*.properties -->

Glue 请求的尝试次数上限，计入首次请求。默认 `10`。配置解析接受零，但创建客户端时要求正整数。

### `hive.metastore.glue.default-warehouse-dir`

<!-- doc:config catalog/*.properties -->

数据库没有指定存储位置时使用的仓库目录。

### `iceberg.glue.cache-table-metadata`

<!-- doc:config catalog/*.properties -->

是否在 Glue 中缓存 Iceberg 列信息，默认 `true`。列举元数据时可以使用该投影。读取具体表时仍按元数据文件定位，与 `fs.cache.enabled` 分别配置。

## 表布局与分区过滤

### `iceberg.compression-codec`

<!-- doc:config catalog/*.properties -->

FE 为新写入的数据文件选择压缩编码，默认 `ZSTD`。改变配置不会重写旧文件。

### `iceberg.object-store-layout.enabled`

<!-- doc:config catalog/*.properties -->

FE 为新建表设置对象存储布局的默认值，默认 `false`。已有表继续按表属性决定数据文件位置。

### `iceberg.sorted-writing-enabled`

<!-- doc:config catalog/*.properties -->

FE 默认开启排序写入。会话属性 `sorted_writing_enabled` 可覆盖该值。关闭后写入无序文件，保留表的排序定义。

### `iceberg.dynamic-filtering.wait-timeout`

<!-- doc:config catalog/*.properties -->

FE 上每个扫描在分派首批数据前最多等动态过滤多久，非负时长，默认 `1s`。从允许这个扫描分派数据时起算，只等能减少读取的列，没有这样的列时不等。到期后照常读取，晚到的过滤仍会用在后面的数据上。`0s` 不等待。会话属性 [`dynamic_filtering_wait_timeout`](session-usage.md#dynamic_filtering_wait_timeout) 可覆盖该值。

### `iceberg.query-partition-filter-required`

<!-- doc:config catalog/*.properties -->

默认 `false`。启用后，FE 对范围内的分区表逐次检查扫描是否满足[分区过滤要求](../connectors/iceberg/partitioning.md#要求分区过滤)。

### `iceberg.query-partition-filter-required-schemas`

<!-- doc:config catalog/*.properties -->

逗号分隔的 Schema 名单。默认空名单，在开启分区过滤要求时覆盖全部 Schema。只设置名单不会启用检查。

## REST 认证、路由与发布

只在 REST 模式使用。按实际部署选择凭据或令牌。示例变量由进程本地解析，不要在日志或错误报告中输出值。分别验初始请求、表加载与各角色取得文件权限的过程。

### `iceberg.rest-catalog.security`

<!-- doc:config catalog/*.properties -->

REST 客户端选择认证方案，未启用 OAuth2 时不要附加 oauth2 专属键。

`catalog/*.properties` · FE、BE · NONE、OAUTH2 或 SIGV4 · 默认值为 `NONE`。示例为 `iceberg.rest-catalog.security=OAUTH2`。

### `iceberg.rest-catalog.signing-name`

<!-- doc:config catalog/*.properties -->

仅在 `SIGV4` 下设置，默认 `execute-api`。访问 [Glue REST](../connectors/iceberg/catalog.md#使用-sigv4-访问-glue-rest) 时 FE 和 BE 均填 `glue`，签名区域由 `s3.region` 提供。

### `iceberg.rest-catalog.max-retries`

<!-- doc:config catalog/*.properties -->

FE 和 BE 的 REST 重试上限，取正整数，默认 `5`，不含首次请求。服务可在配置发现时覆盖。提交冲突另行计数。

### `iceberg.rest-catalog.server-assigned-table-location-enabled`

<!-- doc:config catalog/*.properties -->

默认 `false`。开启后，普通新表没有指定或继承的位置时，由服务分配位置。此时 CTAS 会先创建可见空表，再装载数据。参见[失败处理](../connectors/iceberg/lifecycle.md#rest-建表与删除)。

### `iceberg.rest-catalog.oauth2.credential`

<!-- doc:config catalog/*.properties -->

OAuth2 客户端凭据，用于向令牌服务取令牌。检查变量是否存在与服务端要求的凭据格式。

`catalog/*.properties` · FE、BE · 凭据文本 · 没有默认值。示例为 `iceberg.rest-catalog.oauth2.credential=${ENV:LAKE_REST_CREDENTIAL}`。

### `iceberg.rest-catalog.oauth2.token`

<!-- doc:config catalog/*.properties -->

OAuth2 已发放令牌。直接使用固定令牌时按[认证示例](../connectors/iceberg/catalog.md)配置刷新和交换策略，过期时复核本角色的来源。

`catalog/*.properties` · FE、BE · 令牌文本 · 没有默认值。示例为 `iceberg.rest-catalog.oauth2.token=${ENV:LAKE_REST_TOKEN}`。

### `iceberg.rest-catalog.oauth2.server-uri`

<!-- doc:config catalog/*.properties -->

OAuth2 的令牌端点。相对地址追加到目录 URI 的路径后。单独设置时确认目录和令牌服务的信任边界，不能将访问令牌放入地址。

`catalog/*.properties` · FE、BE · 令牌服务地址 · 未指定时使用目录下的 `v1/oauth/tokens`。示例为 `iceberg.rest-catalog.oauth2.server-uri=https://auth.example/token`。

### `iceberg.rest-catalog.oauth2.scope`

<!-- doc:config catalog/*.properties -->

OAuth2 请求的 scope，按服务端允许的范围填写。不能与 `iceberg.rest-catalog.oauth2.token` 同时设置。认证成功但访问受限时核对令牌授予范围。

`catalog/*.properties` · FE、BE · 授权范围文本 · 没有默认值。示例为 `iceberg.rest-catalog.oauth2.scope=catalog`。

### `iceberg.rest-catalog.oauth2.token-refresh-enabled`

<!-- doc:config catalog/*.properties -->

是否刷新 OAuth2 令牌。关闭后长任务要另外核实凭据有效期和服务端行为。

`catalog/*.properties` · FE、BE · 布尔 · 默认值为 `true`。示例为 `iceberg.rest-catalog.oauth2.token-refresh-enabled=false`。

### `iceberg.rest-catalog.oauth2.token-exchange-enabled`

<!-- doc:config catalog/*.properties -->

控制续期时是否允许交换令牌。即使关闭，使用 `USER` 和 `OAUTH2` 时仍需完成首次用户令牌交换。

`catalog/*.properties` · FE、BE · 布尔 · 默认值为 `true`。示例为 `iceberg.rest-catalog.oauth2.token-exchange-enabled=false`。

### `iceberg.rest-catalog.http-headers`

<!-- doc:config catalog/*.properties -->

在 FE 的初始 REST 请求附加头，名称和值以冒号分隔。不要覆盖协议头或通过这里绕开认证。

`catalog/*.properties` · FE · 逗号分隔的名称和值对 · 没有默认值。示例为 `iceberg.rest-catalog.http-headers=X-Region:demo`。

### `iceberg.rest-catalog.vended-credentials-enabled`

<!-- doc:config catalog/*.properties -->

请求 REST 下发短期存储凭据。当前要求 `iceberg.rest-catalog.session=NONE`。与显式静态 S3 和 ECS 角色设置冲突。应检查实际访问对象的 BE 获得并能续用凭据。

`catalog/*.properties` · FE、BE · 布尔 · 默认值为 `false`。示例为 `iceberg.rest-catalog.vended-credentials-enabled=true`。

### `iceberg.rest.allowed-credential-origins`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

扩展可接收该角色 REST 凭据的精确来源。只写已授权的协议、主机和端口，不能用通配或任意路径。

`novarocks/catalog-extensions/*.properties` · FE、BE · 逗号分隔的字面 origin · 缺省时不增加接收端。示例为 `iceberg.rest.allowed-credential-origins=https://credentials.example`。

### `iceberg.rest.server-routing-headers`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

允许转交的服务端路由头名称。只列可公开的路由信息，敏感认证信息按角色配置。遇到路由拒绝先核对头的来源。

`novarocks/catalog-extensions/*.properties` · FE · 逗号分隔的头名 · 缺省时不增加转交项。示例为 `iceberg.rest.server-routing-headers=x-region`。

### `novarocks.publication.evidence-timeout-ms`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

REST 发布结果核实的时间预算。到期后仍不确定时按[提交证据](../connectors/iceberg/lake-publication.md)查明原操作，不能直接重提。

`novarocks/catalog-extensions/*.properties` · FE · 1 至 2147483647 毫秒 · 默认值为 `300000`。示例为 `novarocks.publication.evidence-timeout-ms=300000`。

## Iceberg 功能与存储布局

在实际目录名下用 [SHOW SESSION](../sql-statements/show-session.md) 检查可覆盖的初始值。其余值用预检和实际语句核对。参数变更不会重新组织既有表文件。

### `iceberg.metadata.parallelism`

<!-- doc:config catalog/*.properties -->

FE 并发列举数据库的上限，取正整数，默认 `8`。

### `iceberg.unique-table-location`

<!-- doc:config catalog/*.properties -->

FE 生成表位置时是否在路径中追加随机标识，默认 `true`。

### `iceberg.max-commit-retry`

<!-- doc:config catalog/*.properties -->

FE 为新表设置的额外提交重试次数，取非负整数。`0` 表示首次尝试后不再重试。

### `iceberg.max-previous-versions`

<!-- doc:config catalog/*.properties -->

FE 为新表设置的历史元数据版本保留数量，取正整数。

### `iceberg.delete-after-commit-enabled`

<!-- doc:config catalog/*.properties -->

FE 为新表设置的提交后清理旧元数据开关，取 `true` 或 `false`。

### `iceberg.rest-catalog.view-endpoints-enabled`

<!-- doc:config catalog/*.properties -->

REST 视图端点，需服务实现对应操作。用普通视图的创建、读回和删除单独核实。

`catalog/*.properties` · FE、BE · 布尔 · 默认值为 `true`。示例为 `iceberg.rest-catalog.view-endpoints-enabled=true`。

### `iceberg.rest.view-storage-table.enabled`

<!-- doc:config novarocks/catalog-extensions/*.properties -->

在同名扩展中启用 REST 物化视图存储表能力。先核对服务条件，再按[创建与刷新](../connectors/iceberg/materialized-views.md)验证。

`novarocks/catalog-extensions/*.properties` · FE、BE · 布尔 · 默认值为 `false`。示例为 `iceberg.rest.view-storage-table.enabled=true`。

### `iceberg.add-files-procedure.enabled`

<!-- doc:config catalog/*.properties -->

允许调用 add_files。仅可写 REST 表在满足版本和布局限制后才能登记。先读[表过程](../connectors/iceberg/procedures.md#add_files)。

`catalog/*.properties` · FE · 布尔 · 默认值为 `false`。示例为 `iceberg.add-files-procedure.enabled=true`。

### `iceberg.incremental-refresh-enabled`

<!-- doc:config catalog/*.properties -->

增量刷新选择的目录基准。用会话属性 incremental_refresh_enabled 对照。允许后仍要检查源快照、定义和实际刷新方式。

`catalog/*.properties` · FE · 布尔 · 默认值为 `true`。示例为 `iceberg.incremental-refresh-enabled=false`。

### `iceberg.max-partitions-per-writer`

<!-- doc:config catalog/*.properties -->

限制单个 Iceberg 写入器可处理的分区数。超过时核对分区基数和写入布局，不能据此推算全表最大分区数。

`catalog/*.properties` · FE · 正整数，分区数 · 默认值为 `100`。示例为 `iceberg.max-partitions-per-writer=100`。

### `iceberg.table-statistics-enabled`

<!-- doc:config catalog/*.properties -->

协调节点是否向查询提供该目录的表统计。布尔值，默认 `true`。设为 `false` 时，规划器也不会使用已缓存的统计。会话可用 [statistics_enabled](session-usage.md#statistics_enabled) 覆盖。

### `iceberg.extended-statistics.collect-on-write`

<!-- doc:config catalog/*.properties -->

协调节点是否在写入时收集扩展统计。布尔值，默认 `true`。关闭后仍可读取已有统计。适用范围及会话覆盖见 [collect_extended_statistics_on_write](session-usage.md#collect_extended_statistics_on_write)。

### `iceberg.target-max-file-size`

<!-- doc:config catalog/*.properties -->

写出数据文件的目标大小。按实际文件清单核对分区、编码和尾文件，目标值不保证每个文件相等。

`catalog/*.properties` · FE · 正数据量 · 默认值为 `1GB`。示例为 `iceberg.target-max-file-size=1GB`。

### `iceberg.planning-threads`

<!-- doc:config catalog/*.properties -->

规划阶段为统计信息同时读取的清单文件数，由该 Catalog 的所有语句共用。规划慢而对象存储仍有余力时可以调大。单条语句要读的清单少于 4 份时逐份读取，不占用这里的名额。设为 `0` 时始终逐份读取。

`catalog/*.properties` · FE · 非负整数，或核数的倍数（如 `2C`） · 默认值为 FE 核数的 2 倍。示例为 `iceberg.planning-threads=2C`。

### `iceberg.split-manager-threads`

<!-- doc:config catalog/*.properties -->

扫描取分片时同时读取的清单文件数，由该 Catalog 的所有语句共用，与规划阶段的名额分开计算。普通扫描读完一份数据清单就能交出其中的分片，其余清单在后台继续读。物化视图目标的文件清单和快照过期后回收文件时读取的清单及清单列表也共用这组名额。回收时单个步骤少于 4 份就逐份读取。设为 `0` 时始终逐份读取。

`catalog/*.properties` · FE · 非负整数，或核数的倍数（如 `2C`） · 默认值为 FE 核数的 2 倍，最多 32。示例为 `iceberg.split-manager-threads=16`。

### `iceberg.materialized-views.refresh-snapshot-retention-period`

<!-- doc:config catalog/*.properties -->

REFRESH 发布后，结果表和本次引用的状态表分别检查严格早于截止时间的快照。缩短保留期可能影响仍在读取旧快照的查询。

`catalog/*.properties` · FE · 非负时长 · 默认值为 `4h`。示例为 `iceberg.materialized-views.refresh-snapshot-retention-period=1d`。

### `iceberg.materialized-views.refresh-max-snapshots-to-expire`

<!-- doc:config catalog/*.properties -->

每张表按该批量和首次观察的快照总数换算保留数。分支、标签和发布记录会影响实际移除数。设为 `0` 可关闭刷新后的过期维护。

`catalog/*.properties` · FE · 整数，范围为 `0` 至 `2147483647` · 默认值为 `200`。示例为 `iceberg.materialized-views.refresh-max-snapshots-to-expire=0`。

### `iceberg.expire-snapshots.min-retention`

<!-- doc:config catalog/*.properties -->

expire_snapshots 的最小保留期。提高后调用也要显式给出不低于下限的 retention_threshold。需要清理时先检查各引用。

`catalog/*.properties` · FE · 非负时长 · 默认值为 `7d`。示例为 `iceberg.expire-snapshots.min-retention=14d`。

### `iceberg.remove-orphan-files.min-retention`

<!-- doc:config catalog/*.properties -->

remove_orphan_files 的最小保留期。与快照过期分别约束，检查未结束写入和其他引擎使用的路径。

`catalog/*.properties` · FE · 非负时长 · 默认值为 `7d`。示例为 `iceberg.remove-orphan-files.min-retention=14d`。

### `parquet.max-read-block-row-count`

<!-- doc:config catalog/*.properties -->

Parquet 读取块的行数设置。配合块大小核对宽行、峰值内存与读请求。

`catalog/*.properties` · Iceberg 由 FE 设置，Hive 各角色一致配置 · 128 至 65536 行 · 默认值为 `8192`。示例为 `parquet.max-read-block-row-count=8192`。

### `parquet.max-read-block-size`

<!-- doc:config catalog/*.properties -->

Parquet 读取块大小设置。与分区、文件和网络请求大小分别观察。

`catalog/*.properties` · Iceberg 由 FE 设置，Hive 各角色一致配置 · 非负数据量，读取时宜用正值 · 默认值为 `16MB`。示例为 `parquet.max-read-block-size=16MB`。

### `parquet.use-column-index`

<!-- doc:config catalog/*.properties -->

控制 Parquet 列索引的使用。需文件带相应索引和可用过滤条件。用同快照的扫描读数验证。

`catalog/*.properties` · Iceberg 在 BE 配置，Hive 各角色一致配置 · 布尔 · 默认值为 `true`。示例为 `parquet.use-column-index=true`。

## Paimon 目录配置

在 FE 和每台 BE 的 `novarocks/catalog/*.properties` 中配置同一目录，写入 `connector.name=paimon`。各角色独立解析本机凭据。下面的文件系统和 HMS 设置只适用于这个文件。完整示例见 [Paimon Connector](../connectors/paimon.md)。

### `paimon.catalog.type`

<!-- doc:config novarocks/catalog/*.properties -->

必填。用 `filesystem` 从仓库目录发现表，或用 `hive` 从 Hive Metastore 查找表。两种模式都从 S3 读取表文件。只有 `hive` 模式接受下方三个 HMS 设置。

### `warehouse`

<!-- doc:config novarocks/catalog/*.properties -->

必填。指定仓库根路径，例如 `s3://example-bucket/paimon`。从 HMS 发现的表也必须位于获准访问的仓库内。

### Paimon 的 `hive.metastore.uri`

<!-- doc:config novarocks/catalog/*.properties -->

使用 `hive` 模式时填写一个 Thrift 地址，例如 `thrift://metastore.example:9083`。不接受逗号分隔的多个端点。

### Paimon 的 `hive.metastore.thrift.catalog-name`

<!-- doc:config novarocks/catalog/*.properties -->

可选。指定 HMS 中的目录名，例如 `sales_east`。省略时使用服务端默认目录。各角色的端点和目录选择须一致。

### Paimon 的 `hive.metastore.username`

<!-- doc:config novarocks/catalog/*.properties -->

可选。指定访问 HMS 的服务用户。各角色在本机读取这个值，服务用户不参与目录版本计算。

### Paimon 的 `fs.s3.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

读取表时设为 `true`，并在各角色填写下面的端点、区域和访问密钥对。只配置 `filesystem` 和仓库地址可以展示目录，无法读取文件。

### Paimon 的 `s3.endpoint`

<!-- doc:config novarocks/catalog/*.properties -->

读取表时必填。指定可从各角色访问的 S3 服务端点，例如 `https://s3.us-east-1.amazonaws.com`。

### Paimon 的 `s3.region`

<!-- doc:config novarocks/catalog/*.properties -->

读取表时必填。指定端点对应的 S3 请求签名区域，例如 `us-east-1`。

### Paimon 的 `s3.path-style-access`

<!-- doc:config novarocks/catalog/*.properties -->

默认值为 `false`。对象存储要求把存储桶名称放在请求路径中时设为 `true`。

### Paimon 的 `s3.aws-access-key`

<!-- doc:config novarocks/catalog/*.properties -->

读取表时必填。填写本机访问密钥 ID 的环境变量引用，例如 `${ENV:PAIMON_ACCESS_KEY}`。账户需要仓库前缀内的列表和读取权限。

### Paimon 的 `s3.aws-secret-key`

<!-- doc:config novarocks/catalog/*.properties -->

读取表时必填。提供与访问密钥 ID 配对的密钥，例如 `${ENV:PAIMON_SECRET_KEY}`。在各角色进程的环境中分别设置。

### Paimon 的 `fs.cache.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认值为 `false`。各角色安装 Alluxio 缓存管理器后才可设为 `true`。启用后，角色从本机缓存读取已缓存的文件范围。

## MySQL 目录配置

在 FE 和每台 BE 的 `novarocks/catalog/*.properties` 中配置同一目录。各角色读取本机的凭据。这里的元数据缓存控制 MySQL 目录查找，与 [Iceberg 文件系统缓存](../administration/resources.md#文件系统缓存) 分开设置。

### `connection-url`

<!-- doc:config novarocks/catalog/*.properties -->

必填。使用单实例地址，例如 `jdbc:mysql://db.example:3306`。端口默认 3306，地址中不带库名或登录信息。

### `credential-provider.type`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `INLINE`，从目录配置取用户名和密码。选用 `FILE` 时改从本角色的凭据文件读取，两组设置互斥。

### `user-credential-name`

<!-- doc:config novarocks/catalog/*.properties -->

可选。指定客户端额外凭据中的用户名键名，例如 `shop_user`。未命中时沿用本角色的用户名。见 [MySQL 查询级凭据](../connectors/mysql.md#查询级凭据)。

### `password-credential-name`

<!-- doc:config novarocks/catalog/*.properties -->

可选。指定客户端额外凭据中的密码键名，例如 `shop_password`。未命中时沿用本角色的密码。显式空值会覆盖静态值。

### `insert.non-transactional-insert.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `false`。开启后，INSERT 向目标表分批提交，语句失败时之前的批次可能已生效。CTAS 先写独立表，成功后改名。见 [MySQL 写入](../connectors/mysql.md#建表和写入)。

### `merge.non-transactional-merge.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `false`。开启后允许按原主键修改和执行 MERGE。更新、删除分批生效，插入仍由 `insert.non-transactional-insert.enabled` 控制。见 [修改已有行](../connectors/mysql.md#修改已有行)。

### `connection-user`

<!-- doc:config novarocks/catalog/*.properties -->

`INLINE` 模式必填，指定非空的 MySQL 登录名。

### `connection-password`

<!-- doc:config novarocks/catalog/*.properties -->

`INLINE` 模式必填。提供与登录名对应的密码，避免在公开样例或命令行中放入真实密码。

### `connection-credential-file`

<!-- doc:config novarocks/catalog/*.properties -->

`FILE` 模式必填。指定本机的 properties 凭据文件，确保每个角色进程可读。

### `aggregation-pushdown.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `true`。只有整层分组和聚合都能精确表达时才交给 MySQL。

### `complex-expression-pushdown.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `true`。允许翻译复合条件和 LIKE 等表达式。字符比较仍需本地复查。

### `domain-compaction-threshold`

<!-- doc:config novarocks/catalog/*.properties -->

正整数，默认 `256`。超过阈值的离散值可压成范围，无法保证覆盖所有匹配值时放弃该条件。

### `dynamic-filtering.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `true`。允许用取首批时已知的连接键缩小远端读取。

### `dynamic-filtering.wait-timeout`

<!-- doc:config novarocks/catalog/*.properties -->

非负时长，默认 `20s`。从允许放置 Split 时起算，等待能用于远端读取的过滤列。没有这样的列时不等待，到期后按已知条件读取。`0s` 不等待。

### `experimental.join-pushdown.automatic.max-join-to-tables-ratio`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `1.25`。自动模式要求估计结果字节数严格小于两侧输入字节之和乘以该值。

### `experimental.join-pushdown.automatic.max-table-size`

<!-- doc:config novarocks/catalog/*.properties -->

自动模式对任一侧输入估计大小的上限，默认不设，例如 `64MB`。

### `join-pushdown.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `true`。只允许合并同一目录版本及相同有效会话下可精确执行的连接。

### `join-pushdown.strategy`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `AUTOMATIC`，按估计的传输量判断收益。选 `EAGER` 时跳过收益判断。

### `statistics.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `true`。按需读取表行数、索引基数和可用的直方图，关闭后不向 MySQL 查询估计。

### `topn-pushdown.enabled`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `true`。允许远端筛选有序的前 N 行，最终顺序仍由引擎保证。

### `mysql.connection-timeout`

<!-- doc:config novarocks/catalog/*.properties -->

建立连接的超时时间，默认 `10s`。

### `mysql.auto-reconnect`

<!-- doc:config novarocks/catalog/*.properties -->

固定为 `false`。开启自动重连会使目录准备失败。

### `mysql.jdbc.use-information-schema`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `true`，通过信息架构读取元数据。当前只接受开启。

### `metadata.cache-ttl`

<!-- doc:config novarocks/catalog/*.properties -->

表定义的缓存时间，默认 `0s`。要单独设置库列表、表列表的缓存时间或最大条目数，须先设置非零的表定义缓存时间。

### `metadata.schemas.cache-ttl`

<!-- doc:config novarocks/catalog/*.properties -->

数据库列表的缓存时间，未设置时沿用 `metadata.cache-ttl`。

### `metadata.tables.cache-ttl`

<!-- doc:config novarocks/catalog/*.properties -->

表列表的缓存时间，未设置时沿用 `metadata.cache-ttl`。

### `metadata.cache-missing`

<!-- doc:config novarocks/catalog/*.properties -->

是否记住已确认不存在的对象，默认 `false`。开启后，新建的同名对象可能要等缓存过期才可见。

### `metadata.cache-maximum-size`

<!-- doc:config novarocks/catalog/*.properties -->

元数据缓存的最大条目数，取正整数，默认 `10000`。

### `case-insensitive-name-matching`

<!-- doc:config novarocks/catalog/*.properties -->

是否忽略名称大小写，默认 `false`。需要配置名称映射时先开启此项。

### `case-insensitive-name-matching.cache-ttl`

<!-- doc:config novarocks/catalog/*.properties -->

用于名称匹配的标识符缓存时间，默认 `1m`。

### `case-insensitive-name-matching.config-file`

<!-- doc:config novarocks/catalog/*.properties -->

可选的 JSON 名称映射文件，分别指定库名和表名的映射规则。

### `case-insensitive-name-matching.config-file.refresh-period`

<!-- doc:config novarocks/catalog/*.properties -->

名称映射文件的刷新周期。仅在指定映射文件时设置，取正时长。默认不定期重读。

### `decimal-mapping`

<!-- doc:config novarocks/catalog/*.properties -->

超出精度范围的十进制数映射方式。默认 `MAP_TO_NUMBER`，也可选 `STRICT` 或 `ALLOW_OVERFLOW`。

### `decimal-default-scale`

<!-- doc:config novarocks/catalog/*.properties -->

超出精度范围时使用的默认小数位数，取 0 至 38 的整数，默认 `0`。

### `decimal-rounding-mode`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `UNNECESSARY`，需要舍入时会报错。还可选 `HALF_UP`、`HALF_DOWN`、`HALF_EVEN`、`UP`、`DOWN`、`CEILING` 或 `FLOOR`。

### `write.batch-size`

<!-- doc:config novarocks/catalog/*.properties -->

MySQL 写端每批最多提交的行数，默认 1000，可设为 1 到 10000000。目录会话属性为 `write_batch_size`。

### `write.parallelism`

<!-- doc:config novarocks/catalog/*.properties -->

MySQL 每个写入阶段的并行任务上限，默认 8，目录可设为 1 到 128。会话属性 `write_parallelism` 接受正整数。实际任务数还受可用 Worker 限制。

### `unsupported-type-handling`

<!-- doc:config novarocks/catalog/*.properties -->

默认 `IGNORE`，省略不支持的列。设为 `CONVERT_TO_VARCHAR` 时将它们映射到文本。

### `jdbc-types-mapped-to-varchar`

<!-- doc:config novarocks/catalog/*.properties -->

逗号分隔的类型名列表，默认空。列出的类型按文本读取，匹配时忽略大小写。

### `query.comment-format`

<!-- doc:config novarocks/catalog/*.properties -->

可选的远端查询注释模板。可引用 `$QUERY_ID`、`$SOURCE`、`$USER` 和 `$TRACE_TOKEN`。例如 `query.comment-format=id=$QUERY_ID`。

## Hive 目录

下列键用于 `connector.name=hive`。公开选择须在 FE 和 BE 一致，只有 FE 连接 HMS。Iceberg HMS 目录的 FE 也可以设置 `hive.metastore.username`、`hive.metastore.thrift.catalog-name` 以及下列 `hive.metastore.thrift.client.*` 规范键。每个目录单独配置。

### `hive.metastore`

<!-- doc:config catalog/*.properties -->

只支持默认值 `THRIFT`。选择 FILE 或 GLUE 会在安装时失败。

### `hive.metastore.thrift.catalog-name`

<!-- doc:config catalog/*.properties -->

指定 HMS 内的目录名。省略时由 HMS 选择默认目录。它独立于文件名决定的 SQL 目录名。

### `hive.metastore.username`

<!-- doc:config catalog/*.properties -->

仅 FE 使用。配置非空用户名后，连接在业务请求前以此名发送 `set_ugi`，组列表为空。用户模拟不生效。

### `hive.metastore.thrift.impersonation.enabled`

<!-- doc:config catalog/*.properties -->

只接受默认值 `false`。显式开启会拒绝安装。

### `hive.metastore.impersonation-enabled`

<!-- doc:config catalog/*.properties -->

旧写法，对应 `hive.metastore.thrift.impersonation.enabled`。两种写法不能同时出现。

### `hive.metastore.thrift.client.connect-timeout`

<!-- doc:config catalog/*.properties -->

连接超时，默认 `10s`。按毫秒舍入，零关闭该计时器，语句截止时间仍有效。

### `hive.metastore.thrift.client.read-timeout`

<!-- doc:config catalog/*.properties -->

单次套接字读取超时，默认 `10s`。毫秒舍入和零的含义与连接超时相同。

### `hive.metastore-timeout`

<!-- doc:config catalog/*.properties -->

旧写法，一次设置连接与读取两个超时。不能和任一新键并用。

### `hive.metastore.thrift.client.max-retries`

<!-- doc:config catalog/*.properties -->

方法的额外重试次数，非负整数，默认 `9`。设置为零仍允许首个业务请求前尝试其他已配置的地址。

### `hive.metastore.thrift.client.min-backoff-delay`

<!-- doc:config catalog/*.properties -->

方法重试的初始延迟，默认 `1s`。

### `hive.metastore.thrift.client.max-backoff-delay`

<!-- doc:config catalog/*.properties -->

方法重试的延迟上限，默认 `2s`。

### `hive.metastore.thrift.client.backoff-scale-factor`

<!-- doc:config catalog/*.properties -->

连续重试的延迟倍数，默认 `2`。

### `hive.metastore.thrift.client.max-retry-time`

<!-- doc:config catalog/*.properties -->

单个方法的重试时长，默认 `30s`，仍受原语句截止时间约束。

### `hive.metastore.thrift.client.ssl.enabled`

<!-- doc:config catalog/*.properties -->

是否使用 TLS 并校验 HMS 主机名，默认 `false`。开启时在 FE 提供 PEM 信任证书。

### `hive.metastore.thrift.client.ssl.trust-certificate`

<!-- doc:config catalog/*.properties -->

FE 读取的 PEM 信任证书文件路径。BE 无需安装证书。

### `hive.metastore.thrift.client.ssl.key`

<!-- doc:config catalog/*.properties -->

可选的客户端 PEM 文件路径。文件包含私钥和证书链，仅由 FE 加载。

### `hive.metastore.thrift.client.ssl.key-password`

<!-- doc:config catalog/*.properties -->

FE 打开加密 PEM 私钥的口令。使用本机环境引用提供。

### `hive.security`

<!-- doc:config catalog/*.properties -->

目录权限默认 `allow-all`，也可选择 `read-only`、`system` 或 `file`。系统权限始终有效，当前只提供读取能力。各模式的检查见[访问控制](../security/access.md)。

### `hive.metastore-cache-ttl`

<!-- doc:config catalog/*.properties -->

跨语句保留 HMS 库表、名称清单和分区元数据的时间。默认 `0s`，关闭这些共享缓存。非负时长，按毫秒取整。[选择有效期](catalogs.md#控制-hms-元数据的可见时间)。

### `hive.metastore-stats-cache-ttl`

<!-- doc:config catalog/*.properties -->

跨语句保留 HMS 原始列统计的时间。未指定时取 `hive.metastore-cache-ttl` 和 `5m` 的较大值。显式设置为 `0s` 时关闭统计共享。该设置不触发统计收集。

### `hive.metastore-cache-maximum-size`

<!-- doc:config catalog/*.properties -->

一个目录内每类共享 HMS 缓存的条目数上限。正整数，默认 `20000`。容量用尽时先淘汰近期未访问的条目。

### `hive.metastore-refresh-interval`

<!-- doc:config catalog/*.properties -->

可选的按访问刷新间隔，至少 `1ms`。默认不刷新。小于相应缓存的有效期时，达到间隔后的访问先取得已有结果，再尝试后台刷新。批量分区详情与分区统计不逐个刷新。

### `hive.metastore-refresh-max-threads`

<!-- doc:config catalog/*.properties -->

一个目录同时进行的 HMS 后台刷新数上限。正整数，默认 `10`。并发已满时本次访问仍取得有效值，后续访问可以再次触发刷新。

### `hive.metastore-cache.cache-partitions`

<!-- doc:config catalog/*.properties -->

是否跨语句复用分区详情、按条件获取的分区名和分区统计。默认 `true`。关闭后仍可复用表描述和表统计。

### `hive.metastore-cache.cache-missing`

<!-- doc:config catalog/*.properties -->

是否跨语句保留 HMS 明确报告的库或表不存在。默认 `true`。连接失败、超时和权限错误不会被记为不存在。

### `hive.metastore-cache.cache-missing-partitions`

<!-- doc:config catalog/*.properties -->

是否跨语句保留分区不存在的结果。未指定时沿用 `hive.metastore-cache.cache-missing`。

### `hive.metastore-cache.cache-missing-stats`

<!-- doc:config catalog/*.properties -->

是否跨语句保留已请求但未返回的列统计。未指定时沿用 `hive.metastore-cache.cache-missing`。尚未请求的列仍需补取。

### `hive.per-transaction-metastore-cache-maximum-size`

<!-- doc:config catalog/*.properties -->

同一请求、同一目录内每类 HMS 缓存的条目数上限。正整数，默认 `1000`。即使关闭跨语句共享，同一请求仍能复用已读结果。

### `hive.file-status-cache-tables`

<!-- doc:config catalog/*.properties -->

指定跨语句共享文件清单的表。默认为空。用逗号分隔，`*` 匹配全部表，`sales.*` 匹配一个库，`sales.orders` 匹配一张表。详见[刷新 Hive 目录的缓存](catalogs.md#刷新-hive-目录的缓存)。

### `hive.file-status-cache.excluded-tables`

<!-- doc:config catalog/*.properties -->

与 `hive.file-status-cache-tables` 使用相同的名称格式。默认为空。排除规则优先，同一语句仍可复用清单。

### `hive.file-status-cache-expire-time`

<!-- doc:config catalog/*.properties -->

共享文件清单从完整列举后开始计算的有效期，默认 `1m`。设为 `0s` 时关闭跨语句复用。

### `hive.file-status-cache.max-retained-size`

<!-- doc:config catalog/*.properties -->

当前协调器上每个 Hive 目录共享文件状态的容量，默认 `1GB`。按文件状态和路径等估算内存。超出容量的清单可以继续读取，完成后不保留。

### `hive.per-transaction-file-status-cache.max-retained-size`

<!-- doc:config catalog/*.properties -->

每条语句在每个 Hive 目录内复用文件状态的容量，默认 `100MB`。设为 `0B` 时关闭语句内缓存。

### `hive.file-status-cache-size`

<!-- doc:config catalog/*.properties -->

共享文件清单的旧容量参数，按每项 1 KiB 换算。使用非负整数，不能和 `hive.file-status-cache.max-retained-size` 同时设置。

### `hive.per-transaction-file-status-cache-maximum-size`

<!-- doc:config catalog/*.properties -->

语句内文件清单的旧容量参数，按每项 1 KiB 换算。使用非负整数，不能和 `hive.per-transaction-file-status-cache.max-retained-size` 同时设置。

### `hive.projection-pushdown-enabled`

<!-- doc:config catalog/*.properties -->

默认 `true`。查询只引用 ROW 的部分字段时，Hive 可按需读取 Parquet 叶列。过滤条件和访问策略引用的字段一起读取。设为 `false` 时读取所需顶层列的完整结构。可用目录会话属性 `projection_pushdown_enabled` 覆盖。

### `parquet.ignore-statistics`

<!-- doc:config catalog/*.properties -->

Hive 默认 `false`。设为 `true` 时，Worker 不用文件列条件排除 Parquet 行组和页。分区选择及 SQL 过滤仍然生效。

### `parquet.use-bloom-filter`

<!-- doc:config catalog/*.properties -->

Hive 默认 `true`。文件带 Bloom 过滤器且条件为可精确比较的离散值时，Worker 可以跳过没有任何候选值的行组。

### `parquet.small-file-threshold`

<!-- doc:config catalog/*.properties -->

Hive 默认 `3MB`，最大 `15MB`。文件不超过该值时一次读入，在本次打开期间复用。`0B` 关闭整文件预读。

### `parquet.max-merge-distance`

<!-- doc:config catalog/*.properties -->

Hive 合并相邻读取时允许的最大间隙，默认 `1MB`。`0B` 仍可合并连续区间。

### `parquet.max-buffer-size`

<!-- doc:config catalog/*.properties -->

Hive 合并多个 Parquet 读取范围时使用的大小上限，默认 `8MB`，至少 `1MB`。单个列块可以大于该值。

### `parquet.footer-read-size`

<!-- doc:config catalog/*.properties -->

Hive 首次读取文件尾部的大小，默认 `48kB`，范围为 `8B` 至 `128MB`。若元数据不全，继续读取缺少的前段。

### `parquet.max-footer-read-size`

<!-- doc:config catalog/*.properties -->

Hive 允许的页脚总大小，包括末尾的长度和文件标记。默认 `15MB`，超过时读取失败。

### `parquet.max-page-read-size`

<!-- doc:config catalog/*.properties -->

Hive 允许的单个数据页或字典页解压后大小，默认 `500MB`，至少 `4MB`。读者在解压前检查页头声明的长度。

### `hive.parquet.use-column-names`

<!-- doc:config catalog/*.properties -->

默认 `true`，按名称匹配 Parquet 列。关闭后按原始顶层列位置读取，即使只查询一个列也保留其在表中的位置。列顺序不同可能改变结果，见[读取旧文件](catalogs.md#读取演进前的-parquet-文件)。

### `hive.parquet.time-zone`

<!-- doc:config catalog/*.properties -->

默认使用各节点的本地时区。建议在所有角色显式指定同一时区，例如 `UTC` 或 `Asia/Shanghai`。仅影响 INT96 和按 UTC 调整的 INT64 时间戳。此项没有会话覆盖。

### `hive.timestamp-precision`

<!-- doc:config catalog/*.properties -->

普通时间戳列的精度。默认 `MILLISECONDS`，还可选 `MICROSECONDS` 或 `NANOSECONDS`。分区时间戳固定使用毫秒。

### `hive.query-partition-filter-required`

<!-- doc:config catalog/*.properties -->

默认为 `false`。设为 `true` 时，每次保留的分区表扫描都要有分区约束或引用至少一个分区列的过滤条件。未满足时返回 `QUERY_REJECTED`。例如自连接的两个别名分别检查，按日期过滤一侧不能代替对另一侧的检查。会话属性 `query_partition_filter_required` 可以覆盖此值。

### `hive.query-partition-filter-required-schemas`

<!-- doc:config catalog/*.properties -->

用逗号分隔需要检查的 Schema，例如 `sales,events`。默认空名单表示全部 Schema。仅在启用强制过滤时生效。重定向到 Hive 时按目标目录和 Schema 检查。会话可用 `query_partition_filter_required_schemas` 覆盖名单。

### `hive.metastore.thrift.assume-canonical-partition-keys`

<!-- doc:config catalog/*.properties -->

默认 `false`。HMS 中整数分区 `p=007` 和 `p=7` 都可满足条件 `p=7`。开启后，协调器可以直接向 HMS 请求 `7`，从而漏读 `007`。仅在已确认键值采用规范写法时开启。字符串键默认可以按原值过滤。

### `hive.domain-compaction-threshold`

<!-- doc:config catalog/*.properties -->

单列保留的范围个数阈值，默认为 1000，最小为 1。超过时取覆盖原有范围的首尾边界。例如阈值为 1 时，`p IN (1,3)` 的候选范围包含 2。最终结果仍须满足原条件。

### `hive.table-statistics-enabled`

<!-- doc:config catalog/*.properties -->

布尔值，默认 `true`。允许规划器为需要估算的扫描使用 Hive 统计。关闭后仍按 SQL 条件选分区，文件读取时的 Parquet 统计另由 `parquet.ignore-statistics` 控制。会话可用 [statistics_enabled](session-usage.md#statistics_enabled) 覆盖。

### `hive.partition-statistics-sample-size`

<!-- doc:config catalog/*.properties -->

正整数，默认 `100`。选中分区超过此数时，按分区原名先取最小项，尚有名额再取最大项，其余按确定性哈希顺序补足。样本数不限制实际读取的分区。会话可用 [partition_statistics_sample_size](session-usage.md#partition_statistics_sample_size) 覆盖。

### `hive.ignore-corrupted-statistics`

<!-- doc:config catalog/*.properties -->

布尔值，默认 `false`。设为 `true` 时，检测到损坏统计会放弃这一次扫描的整份估计。HMS 请求失败仍返回错误。会话可用 [ignore_corrupted_statistics](session-usage.md#ignore_corrupted_statistics) 覆盖。

### `hive.metastore.thrift.use-spark-table-statistics-fallback`

<!-- doc:config catalog/*.properties -->

布尔值，默认 `true`。Hive 行数缺失且 Spark 行数有效时，读取表或分区参数中的 Spark 统计。若 Hive 记录零行，非分区表保留零，分区可改用 Spark 基础统计，列统计仍取自 HMS。关闭后只使用 Hive 统计。

### `hive.max-partitions-for-eager-load`

<!-- doc:config catalog/*.properties -->

规划期完整保留的匹配分区数上限，默认为 100000，最小为 1。超过时从头按简化后的域遍历候选，SQL 仍会排除多读的行。确定分区后才按原名加载详情，文件位置取自各自的分区。

### `hive.max-partitions-per-scan`

<!-- doc:config catalog/*.properties -->

每次扫描可实际取出的分区详情数，默认为 1000000，最小为 1。超过上限返回 `HIVE_EXCEEDED_PARTITION_LIMIT`。假设有 1、2、3 三个分区，查询 `p IN (1,3)`，范围阈值为 1，扫描上限为 2。预加载上限为 2 时只读取 1 和 3。将预加载上限降到 1 后，扫描会依次取出 1、2、3，在第三个分区报错。

### `hive.metastore.partition-batch-size.min`

<!-- doc:config catalog/*.properties -->

首批向 Hive Metastore 请求详情的分区名个数，默认 10，最小为 1。候选分区有 21 个时，第一批取 10 个，第二批取余下 11 个。请求前已生效的分区动态条件可继续缩小本批，整批被排除后仍会处理下一批。

### `hive.metastore.partition-batch-size.max`

<!-- doc:config catalog/*.properties -->

后续批次的大小上限，默认 100，最小为 1。每批按上一批的候选名数翻倍，达到该值后保持不变。默认批长依次为 10、20、40、80、100。已列出的分区在加载详情时消失会导致查询失败，错误名为 `HIVE_PARTITION_DROPPED_DURING_QUERY`。

### `hive.split-loader-concurrency`

<!-- doc:config catalog/*.properties -->

每次表扫描并发装载分区的上限，默认 64，最小为 1。某个目录响应较慢时，其他目录的文件可以提前交给工作节点。查询可能在返回部分数据后收到后续批次的错误。

### `hive.max-split-iterator-threads`

<!-- doc:config catalog/*.properties -->

同一 Hive 目录实例的所有扫描共享的异步装载并发上限，默认 1000，最小为 1。请求分区详情和推进文件列举都占用名额。等待名额的扫描可取消。调高该值不会创建等量的常驻线程。

### `hive.dynamic-filtering.wait-timeout`

<!-- doc:config catalog/*.properties -->

协调器在首批 Split 生成前等候动态过滤的最长时间。默认 `0m`，立即开始。填带单位的非负时长，例如 `250ms`。只调整当前会话时，设置目录的 [`dynamic_filtering_wait_timeout`](session-usage.md#dynamic_filtering_wait_timeout)。

如果 Join 的构建侧只命中少数分区，在这段时间内收到过滤条件可以减少分区详情请求和目录列举。超过等待时间后扫描继续。Worker 打开文件前仍可跳过不匹配的分区，已经取回的分区仍计入扫描上限。

### `hive.dynamic-filtering-probe-blocking-timeout`

<!-- doc:config catalog/*.properties -->

[`hive.dynamic-filtering.wait-timeout`](#hivedynamic-filteringwait-timeout) 的别名。两者控制同一次等待，配置其中一个即可。

### `hive.max-outstanding-splits`

<!-- doc:config catalog/*.properties -->

每次扫描最多排队的内部文件描述数，默认 3000，最小为 1。达到上限后暂停列举。一个文件即使切成多个 Split，在最后一段交付之前仍占一个名额。

### `hive.max-outstanding-splits-size`

<!-- doc:config catalog/*.properties -->

每次扫描允许排队的描述估算大小，默认 `256MB`，最小为 `1MB`。估算包含路径、分区位置和分区值，文件内容不计入。等于上限可以继续，超过上限会返回 `HIVE_EXCEEDED_SPLIT_BUFFERING_LIMIT`。

### `hive.max-splits-per-second`

<!-- doc:config catalog/*.properties -->

每次扫描每秒借出的描述数，默认不限速。设置时须为正整数。按批分配许可，空闲后可短时突发。借出后被动态过滤丢弃的描述仍消耗许可，文件余段再次借出时重新计数。

### `hive.max-split-size`

<!-- doc:config catalog/*.properties -->

通用 Split 大小，默认 `64MB`，至少一个字节。按大小计算权重时用实际段长除以这个值。Parquet 的切段大小由 `hive.parquet.max-split-size` 决定。

### `hive.parquet.max-split-size`

<!-- doc:config catalog/*.properties -->

可拆分的 Parquet 文件每段的最大大小，默认 `120MB`，至少一个字节。最后两段尽量均分。例如 150MB 的文件会分为两段各 75MB。按行组的起始位置确定归属，切换投影列不会改变归属。

### `hive.size-based-split-weights-enabled`

<!-- doc:config catalog/*.properties -->

默认 `true`，调度时按段长估算未取走的工作量。设为 `false` 时每段的权重均为 1。

### `hive.minimum-assigned-split-weight`

<!-- doc:config catalog/*.properties -->

按大小计算时每段的最小权重，默认 `0.05`。须大于 0 且不超过 1。权重最高为 1，按百分之一向上取整。

### `hive.recursive-directories`

<!-- doc:config catalog/*.properties -->

默认 `false`，读取普通表目录或分区目录顶层的文件。设为 `true` 时也读取子目录。相对于读取根目录，名字以点或下划线开头的文件和目录会被忽略。例如分区中有 `a.parquet`、`more/b.parquet` 和 `_tmp/c.parquet` 时，默认只读 a，开启后读 a 和 b。

使用 SymlinkTextInputFormat 时，清单目录始终递归列举，按清单文件自身的名字排除隐藏文件。每一行引用一个 Parquet 文件，两行指向同一文件就会读两次。清单目标按其父目录检查，目标缺失或被过滤会导致查询失败。

### `hive.ignore-absent-partitions`

<!-- doc:config catalog/*.properties -->

默认 `false`。普通目录筛选后为空时，协调节点会检查目录是否存在。对象存储无法确定空前缀是否存在时返回零行。设为 `true` 可跳过这项检查。该选项不会忽略访问拒绝、清单目标缺失、已选文件消失或文件损坏。

### `hive.s3-glacier-filter`

<!-- doc:config catalog/*.properties -->

控制普通数据文件和清单目标的选择。默认 `READ_ALL`，保留所有存储类别。未恢复的归档对象可能在读取时报错。`READ_NON_GLACIER` 排除 S3 的 GLACIER 和 DEEP_ARCHIVE 对象。`READ_NON_GLACIER_AND_RESTORED` 还会读这两类中由 S3 列举响应给出恢复到期日期的对象。查询不会发起恢复。

### `hive.s3.storage-class-filter`

<!-- doc:config catalog/*.properties -->

[`hive.s3-glacier-filter`](#hives3-glacier-filter) 的别名。配置时选用其中一个键。

### `hive.partition-projection-enabled`

<!-- doc:config catalog/*.properties -->

默认 `true`。表在 HMS 中设置 `projection.enabled=true` 后，协调节点根据列规则生成分区名和目录。不会向 HMS 请求分区清单和分区详情。设置表参数 `trino.partition_projection.ignore=true` 或关闭目录开关，可让该表重新使用 HMS 中已登记的分区。

在表参数中为每个分区列设置 `projection.<列名>.type`。下表给出同一张表的四个分区列。

| 分区列 | type | 同一前缀下的其他参数 | 含义 |
| --- | --- | --- | --- |
| region STRING | enum | `values=cn,us` | 按声明中的非空值生成 |
| seq INT | integer | `range=1,5`、`interval=2`、`digits=2` | 分区名中的值为 01、03、05 |
| ds DATE | date | `format=yyyy/MM/dd`、`range=2024/02/28,2024/03/01` | UTC，包含 2 月 29 日和右端点 |
| tenant STRING | injected | 无 | 从本次扫描的静态离散条件中取值 |

例如将 `storage.location.template` 设为 `s3://target/${region}/${seq}/${ds}/${tenant}/`。当条件为 `region='cn' AND seq BETWEEN 2 AND 4 AND ds=DATE '2024-02-29' AND tenant='a'` 时，实际访问 `s3://target/cn/03/2024/02/29/a/`。模板必须包含所有键。未指定模板时，表位置下按键序生成 `列名=值/`，值中的斜线转义为 `%2F`。完整匹配这种后缀且前缀不引用分区列的模板也采用相同的转义。

日期范围支持 `NOW - 2 DAYS,NOW`。日历日期默认按天推进，日以下精度需要在 `interval.unit` 指定 `DAYS`、`HOURS`、`MINUTES` 或 `SECONDS`。日期格式使用完整年月日，例如 `yyyyMMdd` 或 `yyyy-MM-dd`。带时分秒的路径用 STRING 分区列，例如 `yyyy-MM-dd-HH`。区间步长必须为正。

`tenant IN ('a','b')` 在域压缩阈值为 2 时提供两个离散值。将阈值设为 1 会得到连续范围，注入列无法据此生成值，查询返回 `INVALID_COLUMN_PROPERTY`。缺少注入条件和模板缺列也会触发此错误。
