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

[按请求验证权限](access.md) · [四个进程启用内部 TLS](cluster-tls.md) · [HTTP 和身份配置键](../configuration/http-keys.md)

[用户手册](../README.md) · [内部通信](internal-communication.md)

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

在没有配置组文件的本机示例中，root 看到自己的名字和空数组。配置组文件后重新提交语句，核实期望成员关系。查询本身的组信息与角色访问对象存储的凭据分开管理。

| 现象 | 验证步骤 |
|---|---|
| 探针成功，SQL 失败 | 检查请求实际走 HTTP 还是 HTTPS，有没有在续页请求上沿用身份。用[取页示例](../clients/http.md)对照 |
| 管理读取成功，SQL 请求缺少身份 | 检查 `management.user`，用真实 SQL 用户重新发起查询。固定管理身份只作用于管理接口 |
| 能列出表，读列失败 | 分别查角色访问 Catalog 与对象存储的权限。核对实际参与的 BE，检查该表的存储端点和路径 |
| 更换内部密钥后 BE 消失 | 核对各角色进程取得的密钥版本、节点时间、公告地址和 TLS 设置，按[内部密钥轮换](internal-communication.md#安装迁移与轮换)处理 |

保留查询 ID、时间、角色、HTTP 状态和错误名。共享诊断资料前移除凭据、认证请求头、签名 URL 以及包含业务数据的查询文本。不要把节点共用的内部密钥放进 JDBC URL 或 SQL 会话属性。

## 客户端身份与主监听

FE 在每个启用的主监听上提供 Trino SQL、管理读取、探针和 worker 公告。BE 只提供本角色的管理读取与公共信息。各角色独立安装配置。缺省 HTTP 端口 8080，HTTPS 缺省关闭，启用后端口缺省 8443。端口 0 表示由操作系统分配，READY 只列出实际绑定的 `http_port`、`https_port`。连接客户端时使用 FE 的实际主监听端口。

### 选择客户端入口

以下各行列出需在角色 `config.properties` 中设置的键。保留原有部署共享秘密和节点配置。

| 部署 | 配置 | 客户端 |
|---|---|---|
| 可信网络 HTTP 自报 | 使用缺省方法，设置 `http-server.http.port=8040` | 发送 `X-Trino-User`，可达者都能声明用户名，明文不保护查询和结果 |
| HTTPS 自报 | `http-server.http.enabled=false`、`http-server.https.enabled=true`、`http-server.https.keystore.path=/etc/novarocks/public.pem` | HTTPS 保护传输，用户名仍由客户端声明 |
| HTTPS 密码 | 在 HTTPS 自报示例上增加 `http-server.authentication.type=PASSWORD`，安装下述文件 | JDBC 连接 `jdbc:trino://sql.example:8443?SSL=true`，单独传用户名和密码 |
| 双协议混合 | 在 HTTPS 密码示例上启用 `http-server.http.enabled=true` 并设置 `http-server.authentication.allow-insecure-over-http=true` | HTTPS 要求密码，HTTP 只允许自报。须限制能访问 HTTP 的来源 |

双开时缺省方法列表为小写 insecure，允许明文自报。其他原始方法列表默认关闭明文自报，显式开关优先。禁用明文自报时，HTTP 语句请求得到 403。允许自报却缺少用户名，或凭据验证失败时返回 401。裸 `HEAD /v1/statement` 也要求身份。JDBC 的 `validateConnection=true` 只传用户名时可能因 HEAD 没有用户头而失败。自报模式下先用普通提交验证可用性。任何模式都应限制对查询的访问范围，当前默认策略允许已登录用户查看和取消其他用户的查询。

使用文件密码时，在角色目录安装 `password-authenticator.properties`，其中引用仅该角色可读的密码文件。按行存放用户名、冒号和受支持的 bcrypt 或 PBKDF2 编码。请勿提交真实密码文件。

```properties
password-authenticator.name=file
file.password-file=/etc/novarocks/password.db
file.refresh-period=5s
```

可选的 `group-provider.properties` 如下。组文件每行形如 `analysts:alice,bob`。新提交使用刷新后的组，已登记语句保留原组。执行 `SELECT current_user, current_groups()` 可查看本次有效身份。连接器操作收到有效用户和组，REST、存储凭据由各角色自行提供。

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

直接绑定时可同时省略搜索基和组过滤器。需要验证组资格时，服务使用登录用户的连接查询。也可改成下列服务账号模式，保留上例的目录地址、信任库、搜索基与过滤器。服务先用自己的凭据查找唯一的用户 DN，再用客户密码绑定。两种模式都只决定能否登录，SQL 用户组仍由组文件提供。

```properties
ldap.bind-dn=uid=lookup,ou=service,dc=example
ldap.bind-password=${ENV:LDAP_BIND_PASSWORD}
```

服务账号的两项须同时配置。两项齐备时忽略直接绑定候选，只检查搜索过滤器。直接绑定按冒号分隔，每个非空候选和配置的组过滤器都要包含字面量 `${USER}`。例如 `uid=${USER},ou=a:uid=fixed,ou=b` 的第 2 项会令预览和启动失败。诊断给出插件文件、行号和键名。

可在 `config.properties` 中设置 `password-authenticator.config-files=etc/ldap.properties,etc/file.properties` 按序尝试多个插件。用户或服务账号错密时可以继续尝试 file。必须访问的目录超时或失联时立即返回 401。连接及每次绑定由 `ldap.timeout.connect` 控制，搜索等待读取由 `ldap.timeout.read` 控制，默认各 1 分钟。默认跟随转介，请仅使用可信目录和转介目标。设置 `ldap.ignore-referrals=true` 可忽略转介。成功缓存默认 1 小时，命中不续期。改密或撤销登录组后，相同凭据可能仍可用于新登录，设置 `ldap.cache-ttl=0s` 可禁用成功缓存。

显式配置的信任库只采用其中的 PEM CA。需要客户端证书时，`ldap.ssl.keystore.path` 指向含证书链及未加密私钥的 PEM。JKS 和 PKCS#12 须先转换，删除库密码键。只有 `ldap.allow-insecure=true` 才允许 `ldap://`，该链路会传送明文密码。

### Bearer JWT 与撤钥

在已启用 HTTPS 的角色配置以下属性。只选 JWT 时无需密码插件。JDBC 将令牌作为 `accessToken` 连接属性传入，避免放入 URL、命令行和日志。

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

HTTPS JWKS 和未指定信任库的 LDAPS 使用系统根，尊重 `SSL_CERT_FILE`。HTTP JWKS 依赖部署网络保护公钥完整性。刷新失败时检查每个角色的最近尝试与成功记录。服务保留上次成功集合，持续失联时没有固定撤钥期限。需要限制令牌寿命时由签发方写入 `exp`。已提交的语句仍可凭原有效分页地址继续，按查询 ID 查看或取消须重新认证。

混合配置如 `http-server.authentication.type=PASSWORD,JWT` 按顺序选择首个验证和映射成功的身份。明确加入 INSECURE 会允许自报，即使其他方法拒绝也可能登录。要求凭据时请移除 INSECURE，并关闭明文自报。有效 HTTP 只按自报开关处理，Bearer 本身不提供自报用户名。

### 证书、公告和转发

面向客户端的 PEM 文件包含证书链和未加密私钥，应限制为服务账号可读，客户端校验公开 DNS 名。启用 `internal-communication.https.required=true` 和 HTTPS 后，同部署节点可使用自动证书，worker 的 `discovery.uri` 指向可达的 FE HTTPS 名称和端口。双证书模式为公开 JDBC 分配独立 DNS 名，SNI 为该名称时选择 PEM。节点名或无 SNI 时选择自动证书。自动证书覆盖节点 IP 及对应编码名。不同用途的名称不能重叠。只使用公开 PEM 或外部代理时，给 worker 配置相应的原生信任根。公告始终要求部署 JWT。

只在可信代理和内部节点能直连主监听的网络启用 `http-server.process-forwarded=ACCEPT`。边缘先清除外部转发头，再写入实际公开协议、主机、端口和可选的 `X-Forwarded-Prefix`，并把带前缀的续页和取消转发到 FE。缺省 REJECT 遇到 `X-Forwarded-*` 返回 406，IGNORE 使用直接连接。转发不改变节点公布的 URI。双开时内部 HTTPS 必需则节点公布 HTTPS，否则公布 HTTP。
