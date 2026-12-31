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

# 身份、权限与传输安全

[按请求验证权限](access.md) · [会话与查询授权](access.md#谁可以改会话查看或终止查询) · [四个进程启用内部 TLS](cluster-tls.md) · [HTTP 和身份配置键](../configuration/http-keys.md)

[用户手册](../README.md) · [内部通信](internal-communication.md) · [多用户授权和排队实操](../administration/multi-user.md) · [从 Trino 迁移权限](../migration/governance.md)

第一次部署请从[四台主机启用密码与加密](../deployment/linux-cluster.md#四台主机启用密码与加密)开始。示例中的 `alice`、`bob`、`etl`、`scheduler` 通过同一入口提交 SQL，在[同一批订单](access.md#从订单到区域汇总)上核对权限。`monitor` 读节点指标，`ops` 请求下线，`gateway_monitor` 观察[网关切换](../administration/disposable-frontend.md#用-gateway-23-核对蓝绿切换)。各角色均使用系统文件规则。

## 先确认请求使用哪种身份

| 请求 | 身份来源 | 排查位置 |
|---|---|---|
| FE 的 SQL 提交和后续请求 | 主监听的客户端认证，回环示例允许 `X-Trino-User` 自报 | 用相同客户端查询 `SELECT current_user, current_groups()`。检查 HTTPS 与认证方法的搭配 |
| 管理读取、`/metrics` 和 worker 下线 | 各角色主监听的认证或显式的管理身份 | 核对实际连接的角色和 `management.user`，按同一协议重试 |
| BE 公告与内部 RPC | 节点共享密钥派生的部署信任，按部署选择 TLS | 核对环境、密钥来源、时间、证书和 Control 地址，见[内部通信](internal-communication.md) |
| REST Catalog 与对象存储 | 每个角色自己的外部服务凭据及存储授权 | 对照[数据源配置](../configuration/catalogs.md)与[存储访问](../storage/README.md)，分开检查元数据和文件读取 |

认证成功后仍要检查具体操作的授权范围。默认查询访问策略允许已登录用户查看和取消其他用户的查询。请限制能访问主监听的客户端和网络。不要把自报的 `root` 当作密码验证，也不要把节点共享密钥交给 SQL 客户端。

### 在回环示例上复现 401

沿用[本机部署](../deployment/README.md)的默认自报模式和端口。此处不配置固定管理用户。

```bash
FE=http://127.0.0.1:18040
curl -sS -o /dev/null -w '%{http_code}\n' "$FE/readyz"
curl -sS -o /dev/null -w '%{http_code}\n' --data 'SELECT 1' "$FE/v1/statement"
curl -sS -o /dev/null -w '%{http_code}\n' "$FE/novarocks/v1/workers"
curl -fsSI -H 'X-Trino-User: root' "$FE/v1/statement"
```

FE 就绪后，第一条请求应返回 200。中间两条没有身份，应返回 401。最后一次带上用户头，应看到 200。再用[客户端](../clients/README.md)完成一次 SQL 并读取终页。如果 HTTP 自报被禁用，请改用部署指定的 HTTPS 和认证方法。

### 对照 SQL 身份、管理权限和数据访问

用与应用相同的连接查询身份。以下示例不访问外部表。

```sql
SELECT current_user, current_groups();
```

在没有配置组文件的本机示例中，root 看到自己的名字和空数组。配置[组文件](#客户端身份与主监听)或 [LDAP 用户组](#从-ldap-取得用户组)后重新提交语句，核实期望成员关系。查询本身的组信息与角色访问对象存储的凭据分开管理。

| 现象 | 验证步骤 |
|---|---|
| 探针成功，SQL 失败 | 检查请求实际走 HTTP 还是 HTTPS，有没有在续页请求上沿用身份。用[取页示例](../clients/http.md)对照 |
| 管理读取成功，SQL 请求缺少身份 | 检查 `management.user`，用真实 SQL 用户重新发起查询。固定管理身份只作用于管理接口 |
| 能列出表，读列失败 | 分别查角色访问 Catalog 与对象存储的权限。核对实际参与的 BE，检查该表的存储端点和路径 |
| 更换内部密钥后 BE 消失 | 核对各角色进程取得的密钥版本、节点时间、公告地址和 TLS 设置，按[内部密钥轮换](internal-communication.md#安装迁移与轮换)处理 |

保留查询 ID、时间、角色、HTTP 状态和错误名。共享诊断资料前移除凭据、认证请求头、签名 URL 以及包含业务数据的查询文本。不要把节点共用的内部密钥放进 JDBC URL 或 SQL 会话属性。

## 客户端身份与主监听

FE 在每个启用的主监听上提供 Trino SQL、管理读取、探针和 worker 公告。BE 只提供本角色的管理读取与公共信息。各角色独立安装配置。缺省 HTTP 端口 8080，HTTPS 缺省关闭，启用后端口缺省 8443。端口 0 表示由操作系统分配，READY 只列出实际绑定的 `http_port`、`https_port`。连接客户端时使用 FE 的实际主监听端口。

网页可[单独启用 JWT](web-ui-jwt.md)，也可与 SQL 共用验证器。

### 选择客户端入口

以下是四套独立的 `config.properties` 配置。主 HTTP 缺省开启，主 HTTPS 缺省关闭。启用 HTTPS 时还要配置信任和[证书](cluster-tls.md#准备公开证书)。从四机模板切换时，表中“省略”指删除对应键。如果关闭 FE 的 HTTPS，须同步改用受信实验网的 HTTP 公告、`h2c` RPC、部署共享秘密并取消内部 HTTPS 要求。隔离自报入口与业务网络，防止其他客户端自报特权账号。

| 用途 | HTTP / HTTPS enabled | `http-server.authentication.type` | `http-server.authentication.allow-insecure-over-http` | 提交结果 |
|---|---|---|---|---|
| 仅受保护的 SQL | false / true | PASSWORD | false | 正确密码成功，错误或缺失返回 401。明文未监听，若保留明文监听则其提交返回 403 |
| 可信网络 HTTP 自报 | true / false | 省略，生效为 insecure | 省略，生效为 true | 只要能访问就可声明任意用户名，查询和结果也走明文 |
| HTTPS 自报 | false / true | 省略，生效为 insecure | 省略，生效为 true | 校验证书和主机名后只给用户名即可查询。显式设为 false 也不会使 HTTPS 要求密码 |
| 双协议混合 | true / true | PASSWORD | true | HTTP 只给用户名成功，HTTPS 只给用户名返回 401，给正确密码成功。删除显式 true 并重启后同一明文端口返回 403 |

表中 enabled 的完整键是 `http-server.http.enabled` 和 `http-server.https.enabled`。明文开关显式值优先。未写时从 true 开始，只有在 HTTPS 已启用或 `http-server.process-forwarded=ACCEPT` 的前提下，原认证列表又不等于单项小写 `insecure`，才变为 false。`INSECURE` 和 `insecure` 加载同一个认证器，却能推导出不同的明文开关。检查所有方法，HTTPS 列表包含 INSECURE 也可能接受自报。有效 HTTP 只走获准的自报路径，非空 Basic 密码被拒，空密码或不传密码不能证明身份。

用[外部客户端示例](../deployment/linux-cluster.md#用外部客户端读取订单)复查。官方 CLI 484 显式传 `--user alice` 或 `--user bob`，省略时采用 JVM 的 `user.name`。自报时去掉 `--password`，JDBC 只给 `user`，省略 `password` 和 `validateConnection`。HTTP 同时去掉信任库选项并关闭 JDBC 的 SSL。两个客户端在联网前就会拒绝明文加非空密码。

`validateConnection=true` 会先发不含用户名头的 `HEAD /v1/statement`。仅自报时这个裸请求返回 401。用独立客户端带上有效 `X-Trino-User` 在自报入口验证，或在 HTTPS PASSWORD 入口带有效 Basic，均应返回 200。HEAD 不登记查询。连接构造成功后仍须执行 SQL 并取到终页。

FE 为两种入口统一应用 `query.client.timeout` 和 `query.max-length`。`sql.forced-session-time-zone` 优先，未强制时依次取会话 `time_zone_id`、`X-Trino-Time-Zone` 和 FE 进程时区。对比两个入口时固定 FE 的 `TZ`，另用未传时区的客户端核对本地缺省。

使用文件密码时，在角色目录安装 `password-authenticator.properties`，其中引用仅该角色可读的密码文件。按行存放用户名、冒号和受支持的 bcrypt 或 PBKDF2 编码。请勿提交真实密码文件。

```properties
password-authenticator.name=file
file.password-file=/etc/novarocks/password.db
file.refresh-period=5s
```

文件密码和文件组的 `file.refresh-period` 默认均为 5 秒。密码认证结果按文件版本缓存，`file.auth-token-cache.max-size` 默认 1000 条，0 关闭。逐台更新后等各自周期到达，再用新请求验证新旧密码。用户组来自可选的 `group-provider.properties`，可以用本地文件或 [LDAP 目录](#从-ldap-取得用户组)。使用本地文件的配置如下。组文件每行形如 `analysts:alice,bob`。新提交使用刷新后的组，已登记语句保留原组。执行 `SELECT current_user, current_groups()` 可查看本次有效身份。连接器操作收到有效用户和组，REST、存储凭据由各角色自行提供。

```properties
group-provider.name=file
file.group-file=/etc/novarocks/groups.txt
file.refresh-period=5s
```

`/v1/info` 和 FE 健康探针公开。管理请求按本角色的认证方法取用户，读取和[远程下线 worker](../administration/lifecycle.md#平滑下线一台-worker) 使用同一套规则。配置 `management.user` 后，HTTP 管理请求优先用固定身份。HTTPS 还须 `management.user.https-enabled=true`。固定用户不授予 SQL 权限，下线另需写权限。

允许 HTTP 自报时，能访问 worker 端口、又知道有写权限的用户名的人都能让它下线。给 `management.user` 授予写权限后，HTTP 请求不填用户名也能下线。因此应限制 worker HTTP 端口的网络访问，不要给 `management.user` 写权限。开发诊断只在明确授权的本地测试会话中经私有 Unix socket 提供。

### LDAP 登录

在每个需要目录认证的角色启用 HTTPS，并在 `config.properties` 中选择 `http-server.authentication.type=PASSWORD`。默认插件文件为 `etc/password-authenticator.properties`。例如直接绑定可用以下配置。

```properties
password-authenticator.name=ldap
ldap.url=ldaps://directory.example:636
ldap.ssl.truststore.path=/etc/novarocks/directory-ca.pem
ldap.user-bind-pattern=uid=${USER},ou=people,dc=example
ldap.user-base-dn=ou=people,dc=example
ldap.group-auth-pattern=(&(uid=${USER})(description=member))
```

直接绑定时可同时省略搜索基和组过滤器。需要验证组资格时，服务使用登录用户的连接查询。也可改成下列服务账号模式，保留上例的目录地址、信任库、搜索基与过滤器。服务先用自己的凭据查找唯一的用户 DN，再用客户密码绑定。两种模式都只决定能否登录，SQL 用户组由组文件或[目录中的组](#从-ldap-取得用户组)提供。

```properties
ldap.bind-dn=uid=lookup,ou=service,dc=example
ldap.bind-password=${ENV:LDAP_BIND_PASSWORD}
```

服务账号的两项须同时配置。两项齐备时忽略直接绑定候选，只检查搜索过滤器。直接绑定按冒号分隔，每个非空候选和配置的组过滤器都要包含字面量 `${USER}`。例如 `uid=${USER},ou=a:uid=fixed,ou=b` 的第 2 项会令预览和启动失败。诊断给出插件文件、行号和键名。

可在 `config.properties` 中设置 `password-authenticator.config-files=etc/ldap.properties,etc/file.properties` 按序尝试多个插件。用户或服务账号错密时可以继续尝试 file。必须访问的目录超时或失联时立即返回 401。连接及每次绑定由 `ldap.timeout.connect` 控制，搜索等待读取由 `ldap.timeout.read` 控制，默认各 1 分钟。成功缓存默认 1 小时，命中不续期。改密或撤销登录组后，相同凭据可能仍可用于新登录，设置 `ldap.cache-ttl=0s` 可禁用成功缓存。

### 连接 LDAP 目录

登录和取组使用[相同的连接选项](../configuration/http-keys.md#ldap-目录连接)，规则与 Trino 484 一致。两者写在各自的插件文件中，不会互相继承。

| 事项 | 行为 |
|---|---|
| 多个地址 | `ldap.url` 用空格分隔多个地址。前一个连不上就试下一个。目录回答密码错误时立即停止。已经连上后搜索失败，不再换地址 |
| 地址中的路径 | `ldaps://directory.example/dc=example` 加 `ldap.user-base-dn=ou=people`，实际从 `ou=people,dc=example` 开始搜索 |
| 是否加密 | 配置了信任库或密钥库时，所有连接都用 TLS，包括 `ldap://` 地址和转介目标。两者都没配置时按每个地址自己的写法 |
| 信任哪些证书 | 配了信任库就只信任它。只配密钥库时信任密钥库中的证书。都没配时用系统根 |
| 证书文件 | 支持 PEM、JKS 和 PKCS#12，用 `ldap.ssl.truststore.password` 和 `ldap.ssl.keystore.password` 提供密码。读不出文件、密码错误或客户端证书不在有效期内会启动失败 |
| 转介 | 默认跟随，账号和密码也会发给转介目标。`ldap.ignore-referrals=true` 时不跟随 |
| 别名 | 搜索时总是换成别名指向的条目 |

信任库可以直接放目录服务器自己的证书，包括自签名证书。此时只核对主机名，不再检查签发者和有效期。更换服务器证书后要同步更新文件并重启角色。

> **明文风险。** 没有配置信任库和密钥库时，列表中的 `ldap://` 地址以及目录返回的 `ldap://` 转介会收到明文密码，即使 `ldap.url` 以 `ldaps://` 开头。请配置 `ldap.ssl.truststore.path`，或设置 `ldap.ignore-referrals=true`。

以下写法与 Trino 484 不同。启动时能发现的会指出文件、行号和键名，其余在连接目录时失败。

| 情况 | NovaRocks 的处理 |
|---|---|
| 目录服务器证书只有 CN，没有主题备用名称（SAN） | 连接失败。请重新签发带 SAN 的证书 |
| 客户端私钥使用 P-521 曲线 | 启动失败。改用 P-256、P-384 或 RSA |
| PEM 私钥用旧式 PKCS#12 算法加密，如 `PBE-SHA1-3DES` | 启动失败。用 `openssl pkcs8 -topk8` 的默认算法重新加密 |
| `ldap:///dc=example,dc=com` 这类不写主机名、靠 DNS 查找目录的地址 | 不支持，请写出主机名 |
| 过滤器中的属性名含下划线 | 按过滤器错误处理 |
| 组来源配置了 `ldap.ssl.*` | 按配置使用证书。Trino 484 的组来源在这种配置下始终取不到组，日志报 `SSLContext was not set`，迁移后同一份配置会开始返回组 |

升级已有的 LDAP 登录前检查以下配置，它们可能使原来能登录的用户登录失败。

- `ldap.url` 带路径。路径现在会接在搜索起点之后，删掉多余的路径或缩短 `ldap.user-base-dn`。
- 配置了信任库或密钥库，地址却写成 `ldap://`。连接现在使用 TLS，端口也要支持 TLS。
- 只配置了密钥库。目录服务器现在只由密钥库中的证书校验，需要系统根或其他 CA 时加上信任库。
- 密钥库中的证书已过期。现在启动失败，先更换证书。
- 设置了 `ldap.ignore-referrals=true`，目录却仍返回转介。服务账号登录现在返回 401，应缩小搜索范围或改为跟随可信转介。

### 从 LDAP 取得用户组

在需要用户组的角色安装 `group-provider.properties`。FE 上的组用于 SQL 权限、资源组选择和 `current_groups()`，BE 的配置只影响它自己的管理请求。LDAP 登录不是前提，使用文件密码、JWT 或 OAuth2 时也可以从目录取组。

先确认目录怎样记录成员关系，再选查询方式。

| 方式 | 适用的目录 | 每次取组 |
|---|---|---|
| 读用户条目，默认 | 用户条目上有 `memberOf` 这类属性，如启用了相应功能的 OpenLDAP 或 Active Directory | 一次查询 |
| 搜索组条目，`ldap.use-group-filter=true` | 组条目用 `member` 等属性列出成员，或只想保留一部分组 | 两次查询 |

> Trino 484 的文档写 `ldap.use-group-filter` 默认为 `true`，但程序的实际默认值是 `false`。从 Trino 迁移时按实际默认值核对。

读用户条目的配置如下。

```properties
group-provider.name=ldap
ldap.url=ldaps://directory.example:636
ldap.ssl.truststore.path=/etc/novarocks/directory-ca.pem
ldap.admin-user=uid=lookup,ou=service,dc=example
ldap.admin-password=${ENV:LDAP_ADMIN_PASSWORD}
ldap.user-base-dn=ou=people,dc=example
```

改为搜索组条目时，再加上以下选项。`ldap.group-search-filter` 可以省略，这里只保留名字以 `trino_` 开头的组。

```properties
ldap.use-group-filter=true
ldap.group-base-dn=ou=groups,dc=example
ldap.group-search-filter=(cn=trino_*)
```

`ldap.user-search-filter` 默认是 `(uid={0})`，Active Directory 通常改为 `(sAMAccountName={0})`。组名默认取 `cn`，`group-provider.group-case` 可以统一大小写。其余选项见[配置键](../configuration/http-keys.md#ldap-用户组)。查询账号只需要读取权限。

重启角色后，用一个组成员执行以下语句，与目录中的成员关系核对。结果为空时先看角色日志。

```sql
SELECT current_user, current_groups();
```

组没有缓存，每个需要身份的请求都查一次目录，成员变更从下一个请求起生效。已提交的语句保留提交时的组。目录变慢会延长提交语句的等待，取组和 LDAP 登录共用每个角色 200 个并发目录访问名额。

| 情况 | 请求结果 | 日志 |
|---|---|---|
| 目录中没有该用户，或用户没有组 | 组为空，继续执行 | WARN 或 DEBUG |
| 目录连不上、超时、搜索起点不存在、只返回一部分结果或过滤器写错 | 组为空，继续执行 | ERROR `LDAP group lookup failed` |
| 目录拒绝查询账号的密码 | 提交语句返回 500，管理请求和按 ID 的查询操作返回 403，错误为 `Access Denied: Invalid credentials` | ERROR `LDAP directory refused the group lookup credentials` |

> **不要只靠“拒绝某个组”来限制访问。** 目录故障或过滤器写错时，所有用户的组都为空。按组放行的用户会暂时失去权限，但拒绝 `contractors` 组这样的规则也匹配不到任何人，后面若有放行规则，这些用户就能通过。应按组放行，最后默认拒绝，并对上述 ERROR 日志告警。

单个组的名字为空、是二进制值或不符合 DN 语法时，只忽略这个组并记 WARN。不支持展开嵌套组的专用选项。Active Directory 可以设置 `ldap.group-search-member-attribute=member:1.2.840.113556.1.4.1941:`，由目录展开嵌套组。这一写法以及 AD 单次结果超过服务器上限时的行为尚未在真实 AD 上验证，上线前请自行核对。

### OAuth2 作业与预置访问令牌

在启用 HTTPS 的 coordinator 的 `config.properties` 加入以下配置。Worker 不接受这组属性。使用可信反向代理时还要限制谁能直连 FE，并让 FE 识别公开的 HTTPS 来源。

```properties
http-server.authentication.type=OAUTH2
http-server.authentication.allow-insecure-over-http=false
http-server.authentication.oauth2.issuer=https://id.example.com
http-server.authentication.oauth2.client-id=analytics
http-server.authentication.oauth2.client-secret=${ENV:SQL_OAUTH_CLIENT_SECRET}
http-server.authentication.oauth2.scopes=openid,email
http-server.authentication.oauth2.principal-field=email
http-server.authentication.oauth2.user-mapping.pattern=^([^@]+)@example[.]com$
```

`analytics` 是 FE 的客户端标识。给[作业 CLI](../clients/cli.md#用作业身份查询) 或 [JDBC](../clients/jdbc.md#配置作业身份) 单独的服务账号，例如 `nightly`。作业只向 IdP 交付自己的秘密。若 IdP 在声明中返回 `email=etl@example.com`，上述规则映射为 `etl`。用 `SELECT current_user` 检查结果，再验证该用户的实际数据权限。SQL 登录不授予 Iceberg 目录权限。还可使用下述浏览器登录。默认只向驱动交付访问令牌。需要交互会话续期时，按下文启用刷新。

以下短名均带 `http-server.authentication.oauth2.` 前缀。

- 默认启用 `oidc.discovery`。启动时核对发行者，发现超时 `oidc.discovery.timeout` 默认 `30s`。显式的 `auth-url`、`token-url`、`jwks-url` 分别优先于发现值。关闭发现时三个地址必填，此时可以指定可选的 `end-session-url`。仅 SQL 登录不使用退出地址。开启发现时请移除这个静态键。
- 有效的 `userinfo-url` 优先于本地验签。发现模式下显式地址覆盖发现值，`oidc.use-userinfo-endpoint=false` 会忽略两者。静态模式只看显式地址。若 IdP 拒绝作业调用 UserInfo，认证失败。需要验证 JWT 时配置整个入口使用本地校验，并确认交互用户也能提供相同的主体字段。
- 本地校验按显式 `access-token-issuer`、元数据中的 `access_token_issuer`、`issuer` 选择发行者。默认允许未提供受众或空列表，有值时必须包含客户端标识或 `additional-audiences` 中的一项。旧名 `audience` 与现名不能并设。缺省允许无类型或 JWT，显式 `jwt-type` 只接受该类型。时钟偏差 `max-clock-skew` 默认 `1m`，最小 `0s`。
- 默认 `scopes=openid`、`principal-field=sub`。映射文件和正则只能选择一个。401 时先查[挑战顺序](../clients/http.md#按顺序读取登录挑战)、主体字段和映射。请求用户不同还要核对代理权限。要求所有请求都验证凭据时，移除 INSECURE 并关闭明文自报。

### 浏览器登录与回调登记

[CLI](../clients/cli.md#通过浏览器登录) 和 [JDBC](../clients/jdbc.md#在-jdbc-中启用浏览器登录) 复用上述 FE 客户端。在提供方启用授权码流程和 Client Secret Basic，精确登记浏览器可达的 HTTPS 回调。直连示例为 `https://sql.example.com/oauth2/callback`。若边缘声明前缀 `/lake`，登记 `https://sql.example.com/lake/oauth2/callback`。边缘接收根路径 `/v1/statement` 与带前缀的握手请求，转发时去掉前缀并设置可信的协议、主机、端口和 `X-Forwarded-Prefix`。只让受信代理设置这些头。公开地址和连接安全判定冲突时，握手返回 400。让登录与轮询回到原 FE，重启后重新登录。

`scopes` 含 `openid` 时 FE 验证 ID token。发现开关独立生效。NovaRocks 将临时 `__Secure-Trino-Nonce` Cookie 的路径设为公开回调路径，Trino 484 使用固定的根路径回调。同一路径一次仅有一个 nonce，同一浏览器同时发起两次登录可能需要重试。同时启用[网页 OAuth2](web-ui-oauth2.md) 时，客户端登录还会建立网页会话。成功后回到原客户端核对查询。代理和应用日志应省略握手地址、回调参数、Cookie 和令牌。

`challenge-timeout` 默认 `15m`，最小 `1ms`。驱动默认只等两分钟。可设置 `domain-hint` 提示提供方选择账号。`state-key` 缺省时 FE 随机生成密钥。详见[配置说明](../configuration/http-keys.md#http-serverauthenticationoauth2state-key)。

**Browser login** · Register the exact HTTPS callback above with the provider, including any public prefix. Configure the trusted proxy to strip that prefix once and forward the external scheme, host, port and prefix. Route both clients to the original FE. The `openid` scope enables ID token checks independently of discovery. NovaRocks scopes the temporary nonce cookie to the public callback path. Trino 484 uses the fixed callback path. Complete one login at a time in each browser. The FE challenge defaults to 15 minutes and the client waits two minutes by default. Check the query in the client even when the page reports success.

### 交互会话续期

在上面的 FE 配置中启用[刷新令牌](../configuration/http-keys.md#http-serverauthenticationoauth2refresh-tokens)。示例提供方要求申请 `offline_access`，请按实际授权策略设置范围。把独立的 Base64 编码 AES 密钥注入 FE 的 `SQL_SESSION_KEY` 环境变量。

```properties
http-server.authentication.oauth2.refresh-tokens=true
http-server.authentication.oauth2.scopes=openid,email,offline_access
http-server.authentication.oauth2.refresh-tokens.secret-key=${ENV:SQL_SESSION_KEY}
http-server.authentication.oauth2.refresh-tokens.issued-token.timeout=1h
```

驱动把 FE 返回的加密会话当作 Bearer 使用。FE 会在签发时再次读取主体字段。比如配置 `principal-field=email`，UserInfo 只有 `sub` 时，启用刷新会在回调时返回 400，驱动轮询得到错误。关闭刷新时，驱动能取回访问令牌，重发 SQL 时才得到 401。

会话有效期从每次签发开始计算。访问令牌先到期或当前声明已不可用时，有刷新材料的 FE 按部署的 `scopes` 请求续期。提供方没有发放刷新令牌、会话本身已过期或无法解封时，交互客户端需要重新登录。轮换密钥、改变签发者或受众、升级节点版本时也应预留重登窗口。相同密钥不能共享进行中的登录结果，也不保证跨引擎接受私有会话。

选择短期访问令牌验证部署。在到期前后通过同一客户端分别运行 `SELECT current_user`，确认用户及权限。用实际令牌长度核对代理和 FE 的请求头上限，只记录 `Authorization` 的字节数。加密会话包含两种令牌时可能明显变长。观察服务端是否只在需要时请求刷新。作业自行获取的访问令牌继续由作业更新。

**Session renewal** · Enable refresh on the coordinator and request the scopes required by your provider. Supply a separate Base64-encoded AES key through the environment. The coordinator issues a new protected session on each successful renewal. A key or version change can require a fresh login. Test both sides of access token expiry with the same client. Check the actual header size at every proxy without logging credentials.

### Bearer JWT 与撤钥

在已启用 HTTPS 的角色配置以下属性。只选 JWT 时移除密码插件、INSECURE 和固定管理身份，关闭明文自报。用 Bearer 分别检查 SQL、按 ID 读取详情和各角色受保护的管理读，仍须给映射后的用户授予对应权限。JDBC 将令牌作为 `accessToken` 连接属性传入，避免放入 URL、命令行和日志。

```properties
http-server.authentication.type=JWT
http-server.authentication.allow-insecure-over-http=false
http-server.authentication.jwt.key-file=https://issuer.example/keys
http-server.authentication.jwt.required-issuer=https://issuer.example
http-server.authentication.jwt.required-audience=analytics
http-server.authentication.jwt.principal-field=sub
http-server.authentication.jwt.user-mapping.pattern=([^@]+)@corp
```

签发人和受众检查按配置启用。默认取字符串 `sub`，可通过 `user-mapping.pattern` 或 `user-mapping.file` 映射。上例中主体 `alice@corp` 映射到 `alice`，JDBC 的 `user` 应填写 `alice`。令牌可以通过连接检查，但显式提交原登录名会触发冒充拒绝。仅 PASSWORD 处理登录名回送。

| 密钥来源 | 操作与撤销生效点 |
|---|---|
| 固定文件 | 使用 PEM 公钥或 Base64 编码的 HMAC 密钥。更新文件后逐角色重启，固定文件忽略 kid |
| 文件模板，例如 `etc/keys/${KID}.pem` | 缺少 kid 用 `default-key`。英文字母、数字、下划线和连字符以外的字符替换为下划线。首次成功后缓存至角色退出。删除旧钥后须重启已加载它的角色 |
| HTTP 或 HTTPS JWKS | 首取失败阻止启动。按原始 kid 查找，每轮完成 15 分钟后再取。先发布新旧公钥，确认各角色接受新钥，再删除旧钥并逐角色验证旧令牌返回 401。成功发布空集合会撤下全部旧钥 |

HTTPS JWKS 以及未配置信任库和密钥库的 LDAPS 使用系统根，尊重 `SSL_CERT_FILE`。HTTP JWKS 依赖部署网络保护公钥完整性。刷新失败时检查每个角色的最近尝试与成功记录。服务保留上次成功集合，持续失联时没有固定撤钥期限。需要限制令牌寿命时由签发方写入 `exp`。已提交的语句仍可凭原有效分页地址继续，按查询 ID 查看或取消须重新认证。

例如先发布 A、B 两把公钥，签发带 `kid=B`、`exp` 为签发后 5 分钟的短期令牌。确认四个角色都接受 B，再停止签发 A、撤下 A 的公钥。若一次拉取失败，等待该轮结束后再过 15 分钟核对下一轮。用仍在有效期内、分别由 A 和 B 签发的样本区分撤钥和自然过期。`exp`、`nbf` 均可省略，若令牌没有 `exp` 且密钥服务持续失联，旧令牌可能一直有效。外部轮换不改变节点间的部署身份。

混合配置如 `http-server.authentication.type=PASSWORD,JWT` 按顺序选择首个验证和映射成功的身份。明确加入 INSECURE 会允许自报，即使其他方法拒绝也可能登录。要求凭据时请移除 INSECURE，并关闭明文自报。有效 HTTP 只按自报开关处理，Bearer 本身不提供自报用户名。

### 证书、公告和转发

面向客户端的 PEM 文件包含证书链和未加密私钥，应限制为服务账号可读，客户端校验公开 DNS 名。启用 `internal-communication.https.required=true` 和 HTTPS 后，同部署节点可使用自动证书，worker 的 `discovery.uri` 指向可达的 FE HTTPS 名称和端口。双证书模式为公开 JDBC 分配独立 DNS 名，SNI 为该名称时选择 PEM。节点名或无 SNI 时选择自动证书。自动证书覆盖节点 IP 及对应编码名。不同用途的名称不能重叠。只使用公开 PEM 或外部代理时，给 worker 配置相应的原生信任根。公告始终要求部署 JWT。

只在可信代理和内部节点能直连主监听的网络启用 `http-server.process-forwarded=ACCEPT`。边缘先清除外部转发头，再写入实际公开协议、主机、端口和可选的 `X-Forwarded-Prefix`，并把带前缀的续页和取消转发到 FE。缺省 REJECT 遇到 `X-Forwarded-*` 返回 406，IGNORE 使用直接连接。转发不改变节点公布的 URI。双开时内部 HTTPS 必需则节点公布 HTTPS，否则公布 HTTP。

ACCEPT 也可写作 `true`。限制所有直连来源，清除外来的 `Forwarded` 和全部 `X-Forwarded-*`。按真实来源写回 For、Proto、Host、Port，路径前缀单独用 `X-Forwarded-Prefix` 替换外部基路径。ACCEPT 优先采用标准 `Forwarded` 中存在的分量，再按各字段处理 X 系列。同级同字段用首先给出的分量，底层 TLS 的安全事实保留。选中值不能构成合法公开地址时返回 400。REJECT 下单独的 `Forwarded` 不改变地址，IGNORE 连前缀也忽略。检查实际返回的 `infoUri`、每个 `nextUri` 的协议、主机、端口和前缀，并按原地址取完页或取消。

**保护分页地址如同保护凭据。** 续页、心跳和协议取消校验原查询 ID、随机 slug 和相应 token，无需重新登录。双开时，即使 HTTP 禁止自报，原查询的有效凭据仍可能用于另一主协议，分页基址沿用提交时的地址。请在业务入口关闭明文，日志只保留脱敏路径、用户、查询 ID、节点和阶段，不记录完整分页地址、认证头或密钥。

### 网页界面的身份

FE 安装[网页界面](../administration/web-ui.md)后，浏览器使用单独的会话，不能用来提交 SQL。[OAuth2](web-ui-oauth2.md) 和 [JWT](web-ui-jwt.md) 在 HTTPS 上以原主体和映射用户检查查询权限。表单登录经过用户映射，会话只保存映射后的名字。每次查看或终止查询都以这个名字作为主体和用户检查一次 `SetUser`，再检查查询规则。使用 `principals` 规则时，要允许映射后的名字代表它自己，否则登录成功后仍会得到 403。

## 启动与请求故障

| 现场现象 | 核对和恢复 |
|---|---|
| 预览通过但未就绪 | 用本版 `bin/novarocks --config-support` 查文件名和角色，核对插件、证书、规则初装、目录配置及 JWKS 首取。按诊断修复源文件和键后重启。勿删除安全插件来恢复服务 |
| 提交失败 | 先区分未监听、TLS 校验、客户端拒绝与收到 HTTP 响应。明文自报关闭且无适用固定身份时，有效 HTTP 提交、HEAD、独立查询控制和管理读返回 403。有效 HTTPS 认证失败返回 401，已认证但缺管理授权返回 403 |
| SQL 返回 HTTP 200 却失败 | 查错误页。冒充被拒时提交已有 ID、`FAILED` 和 `PERMISSION_DENIED`，无 `nextUri`，未登记。首次有效 GET 才检查 EXECUTE 和会话属性，拒绝会留下失败历史。重放不会重复结算 |
| 握手、上传或登录卡住 | HTTP/1 首部读取限时 30 秒。`http-server.net.max-idle-time` 默认 200 秒，按握手和正文等连接读写进展回收，0 只关闭空闲回收。持续上传可超过空闲时长，正文未传完就中断不会登记 SQL |
| 目录失联或改密后结果不一 | 分角色按文件刷新周期、LDAP 成功缓存和冷请求核对。LDAP 明确拒绝可继续尝试下一插件，必须访问目录却超时或失联时返回带 Basic 挑战的 401，不再尝试文件密码。检查本地认证服务不可用导致的 503。恢复后用冷请求重新登录 |
| 登录成功但组为空，或按组授权突然失效 | 查执行请求的角色日志。`LDAP group lookup failed` 给出阶段和原因，按[取组结果表](#从-ldap-取得用户组)区分目录故障、过滤器错误和用户不存在。提交返回 500 且正文为 `Access Denied: Invalid credentials` 时，检查 `ldap.admin-user` 和密码 |
| 规则修改后无变化 | 未配刷新时重新启动对应角色。到期加载失败时该次调用报告来源故障，恢复来源后由后续请求重试。先用独立请求确认新版本，再比较已绑定语句、新提交与重新执行的预处理语句 |
| 写入或重建中断 | 按原 ID 核实终态、实际快照、当前定义和剩余工作，检查[发布和恢复](access.md#从订单到区域汇总)后再决定是否重试 |

认证没有统一总期限。各角色独立执行认证计算，等待可以取消，已经开始的计算占用线程直到退出。LDAP 登录和取组共用出站并发名额。检查慢登录时，同时核对原查询还能取页、探针可用、三台 BE 仍在续报。取消后确认等待结束、实际连接释放，再验证服务恢复。

## 配置支持与 Trino 484

按[部署配置支持矩阵](../configuration/config-support.md)核对准确文件、键及适用角色。以下列出迁移时影响部署的行为，具体配置以所装程序的 `--config-support` 为准。

| 范围 | 部署时的判断 |
|---|---|
| 客户端与认证 | 两端均区分有效 HTTP 与 HTTPS，支持上述自报、PASSWORD、JWT 路径和有序认证。FE 也支持 OAuth2 作业、预置访问令牌、浏览器登录及交互会话续期。NovaRocks 只采用已注册的插件和配置键。LDAP 目录证书支持 PEM、JKS 和 PKCS#12，HTTPS 服务证书只支持 PEM。LDAP 的其余差别见[连接 LDAP 目录](#连接-ldap-目录) |
| 对象和查询 | 两端均区分认证、查询执行与对象权限。NovaRocks 在首次有效 GET 检查执行权。基表策略不保护独立的文件清单或原始变更，详见[权限边界](access.md#不同对象和操作的边界) |
| 物化视图 | 刷新从执行用户开始。上游过期处理、默认宽限、存储和转让有[具体差别](access.md#与-trino-484-的差别)。私有状态、发布记录和透明改写须在 NovaRocks 单独检查 |
| 节点和运维 | 公开信息与 worker 下线沿用 Trino 接口。NovaRocks 的 Data、Control、成员核验、`novarocks.properties`、管理清单及最终清理标记独立配置和检查 |
