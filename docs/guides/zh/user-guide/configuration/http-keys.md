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

# HTTP、身份文件和日志

[按完整键名查找](keys.md) · [配置预检](roles.md) · [配置总览](README.md) · [认证入口和条件缺省](../security/README.md#选择客户端入口)

本页的监听、认证、日志键来自 `config.properties`，插件选项位于各自文件。示例用于单项查阅。预检通过后重启受影响的角色，证书和身份文件内容按各自刷新规则处理。

## 不在键表中的两个文件

环境凭据引用可在每个角色的 `secrets.toml` 中选择提供方。按[起步步骤](../getting-started/README.md#2-创建两个角色目录)向启动进程传入环境变量，保持 properties 文件中的引用文本不被终端提前展开。

```toml
[env]
secrets-provider.name = "env"
```

默认日志级别文件为角色目录的 `log.properties`，每行按日志名称指定级别。例如 `novarocks=INFO`。级别可写 OFF、ERROR、WARN、INFO、DEBUG、TRACE。检查格式通过后还要确认具体日志名称和实际输出，避免在共享环境持续输出敏感诊断。

## 主监听和转发

至少留一个可用入口。FE 的主监听处理 SQL、公告与管理请求，BE 的主监听提供角色信息和管理读取。启用 HTTPS 时同时核对证书、客户端身份和公告协议。端口 0 交给系统分配，连接使用启动日志的实际端口。

### `http-server.http.enabled`

<!-- doc:config config.properties -->

开启明文主监听。关闭前先配置能被客户端和 worker 访问的 HTTPS 入口。

`config.properties` · FE、BE · 布尔 · 默认值为 `true`。示例为 `http-server.http.enabled=false`。

### `http-server.http.port`

<!-- doc:config config.properties -->

HTTP 监听端口。同机多角色需要避开占用，在就绪行核对 http_port。

`config.properties` · FE、BE · 0 至 65535 的端口 · 默认值为 `8080`。示例为 `http-server.http.port=8040`。

### `http-server.https.enabled`

<!-- doc:config config.properties -->

开启 HTTPS 主监听，需要可加载的 PEM。分别验证客户端连接和服务间公告。

`config.properties` · FE、BE · 布尔 · 默认值为 `false`。示例为 `http-server.https.enabled=true`。

### `http-server.https.port`

<!-- doc:config config.properties -->

HTTPS 监听端口，生效时与 HTTP 使用不同套接字。检查客户端 URL 中的协议。

`config.properties` · FE、BE · 0 至 65535 的端口 · 默认值为 `8443`。示例为 `http-server.https.port=8443`。

### `http-server.https.keystore.path`

<!-- doc:config config.properties -->

HTTPS 使用的证书链与私钥 PEM 文件。核对角色读权限、主机名和有效期，切勿记录文件内容。

`config.properties` · FE、BE · 非空文件路径 · 使用公开 PEM 时指定。仅用[自动证书](../security/cluster-tls.md)时可省略。示例为 `http-server.https.keystore.path=/etc/novarocks/public.pem`。

### `http-server.https.ssl-context.refresh-time`

<!-- doc:config config.properties -->

仅用于已启用的 HTTPS。更新 PEM 后用新连接核对加载的证书，避免从已有连接推断已刷新。

`config.properties` · FE、BE · 时长，至少 1 秒 · 默认值为 `1m`。示例为 `http-server.https.ssl-context.refresh-time=1m`。

### `http-server.net.max-idle-time`

<!-- doc:config config.properties -->

主监听连接的空闲时限。与查询结果的拉取超时分别计算，排查时对照代理和客户端连接时限。

`config.properties` · FE、BE · 非负时长 · 默认值为 `200s`。示例为 `http-server.net.max-idle-time=200s`。

### `http-server.process-forwarded`

<!-- doc:config config.properties -->

依次表示拒绝、忽略或使用代理转发头。ACCEPT 只用于可控制来源且清洗转发头的边界，核对 nextUri 和外部访问地址。

`config.properties` · FE、BE · REJECT、IGNORE、ACCEPT，亦接受布尔拼写 · 默认值为 `REJECT`。示例为 `http-server.process-forwarded=REJECT`。

## 身份、管理读和映射

先按[客户端入口](../security/README.md#选择客户端入口)选协议，再决定认证方式。显式文件路径要对服务进程可读。同一种认证方式的映射文件和正则至多选一个，规则见[用户映射规则](#用户映射规则)。变更后比较新连接的 current_user 与管理读，并验证错误身份的响应。

### `http-server.authentication.type`

<!-- doc:config config.properties -->

按配置顺序在有效 HTTPS 上尝试认证。PASSWORD 使用文件或 LDAP 插件。只启用 JWT 时无需安装密码插件。自报模式只适用于受信环境。

`config.properties` · FE、BE · 有序方法列表，两种角色都可选 INSECURE、PASSWORD、JWT，只有 FE 可选 OAUTH2 · 默认值为 `insecure`。示例为 `http-server.authentication.type=PASSWORD,JWT`。

### `http-server.authentication.allow-insecure-over-http`

<!-- doc:config config.properties -->

控制明文入口是否接受自报身份。纯 HTTP 默认场景允许，双协议若需明文自报应明确配置。禁用时检查 HTTP 请求是否返回 403。

`config.properties` · FE、BE · 布尔 · 缺省时由 HTTPS、转发和认证方式决定。示例为 `http-server.authentication.allow-insecure-over-http=false`。

### `http-server.authentication.insecure.user-mapping.file`

<!-- doc:config config.properties -->

处理自报身份的[映射规则](#用户映射规则)，适用于要区分多条规则的情况。先用允许和拒绝的测试名核对。

`config.properties` · FE、BE · 非空规则文件路径 · 没有默认值。示例为 `http-server.authentication.insecure.user-mapping.file=/etc/novarocks/insecure-mapping.json`。

### `http-server.authentication.insecure.user-mapping.pattern`

<!-- doc:config config.properties -->

按正则映射自报名字。用捕获组取目标用户名，核对不匹配输入。需要文件规则时删除此项。

`config.properties` · FE、BE · 正则文本 · 没有默认值。示例为 `http-server.authentication.insecure.user-mapping.pattern=([a-z]+)`。

### `http-server.authentication.password.user-mapping.file`

<!-- doc:config config.properties -->

对通过密码认证的身份应用映射。规则文件和密码散列文件是两类不同文件。

`config.properties` · FE、BE · 非空规则文件路径 · 没有默认值。示例为 `http-server.authentication.password.user-mapping.file=/etc/novarocks/password-mapping.json`。

### `http-server.authentication.password.user-mapping.pattern`

<!-- doc:config config.properties -->

从通过密码验证的主体取用户名。比较认证使用的名称和 SQL 中的有效身份。

`config.properties` · FE、BE · 正则文本 · 没有默认值。示例为 `http-server.authentication.password.user-mapping.pattern=([a-z]+)`。

## 用户映射规则

每种认证方式可以用 `user-mapping.pattern` 写一条正则，或用 `user-mapping.file` 指向 JSON 规则文件。只写正则时，替换文本固定为 `$1`，正则至少要有一个捕获组。两者都不设置时用户名不变。

规则文件从上往下取第一条匹配的规则，没有匹配就拒绝登录。

| 字段 | 含义 |
|---|---|
| `pattern` | 必填。匹配整个登录名，写法见[配置文件里的正则](patterns.md) |
| `user` | 替换文本，默认 `$1`。`$1`、`${name}` 引用捕获组，`\$` 表示美元符号本身 |
| `allow` | 设为 `false` 时拒绝匹配的登录名，默认 `true` |
| `case` | `keep`、`lower` 或 `upper`，不区分大小写，默认 `keep` |

下例拒绝 `test@example.com`，将 `alice@example.com` 映射为 `alice`，将 `bob@uk.example.com` 映射为 `bob_uk`，并把 `carol@uppercase.com` 映射为 `CAROL`。

```json
{
  "rules": [
    {"pattern": "test@example\\.com", "allow": false},
    {"pattern": "(.+)@example\\.com"},
    {"pattern": "(?<user>.+)@(?<region>.+)\\.example\\.com", "user": "${user}_${region}"},
    {"pattern": "(.*)@uppercase.com", "case": "upper"}
  ]
}
```

**替换会作用于每一处匹配。** 规则匹配整个登录名后，再从头查找 `pattern` 并逐处替换，这与 Trino 相同。`(.*)` 在末尾还能匹配一次空串，因此带固定文字的替换文本会多出一份：

| `pattern` | `user` | 登录名 | 结果 |
|---|---|---|---|
| `(.*)` | `$1_ops` | `alice` | `alice_ops_ops` |
| `.*` | `guest` | `alice` | `guestguest` |
| `(.+)` 或 `^(.*)$` | `$1_ops` | `alice` | `alice_ops` |

替换文本含固定文字时，用 `+` 代替 `*`，或在两端写 `^` 和 `$`。

错误会指出规则中的字段，例如 `rules[1].pattern`。先做[配置预检](roles.md)，再用允许、拒绝和不匹配的登录名各试一次，用 `current_user` 核对结果。

## OAuth2 访问令牌与作业认证

FE 的 SQL 认证列表包含 `OAUTH2` 或启用的[网页选择 OAUTH2](../security/web-ui-oauth2.md) 时使用以下配置。仅网页启用时不会向 SQL 客户端提供 OAuth2 挑战。配置示例和客户端选择见 [OAuth2 作业与预置访问令牌](../security/README.md#oauth2-作业与预置访问令牌)。

### `http-server.authentication.oauth2.issuer`

<!-- doc:config config.properties -->

指定提供方的发行者。开启发现时使用绝对地址，发现文档的 issuer 必须完全匹配，注意末尾的斜杠。

`config.properties` · FE · 字符串，必填。示例为 `http-server.authentication.oauth2.issuer=https://id.example.com`。

### `http-server.authentication.oauth2.client-id`

<!-- doc:config config.properties -->

指定 FE 在提供方注册的客户端标识。本地验证接受该受众。作业取令牌时使用自己的服务账号。

`config.properties` · FE · 字符串，必填。示例为 `http-server.authentication.oauth2.client-id=analytics`。

### `http-server.authentication.oauth2.client-secret`

<!-- doc:config config.properties -->

提供 FE 的客户端秘密。使用角色环境变量注入，预检只显示脱敏状态。

`config.properties` · FE · 秘密字符串，必填。示例为 `http-server.authentication.oauth2.client-secret=${ENV:SQL_OAUTH_CLIENT_SECRET}`。

### `http-server.authentication.oauth2.state-key`

<!-- doc:config config.properties -->

FE 用它签名并核对浏览器回调中的 state。未设置时在进程内随机生成。使用相同密钥的 FE 仍各自保管本机的登录结果。

`config.properties` · FE · 可选秘密字符串。示例为 `http-server.authentication.oauth2.state-key=${ENV:OAUTH_STATE_KEY}`。

### `http-server.authentication.oauth2.challenge-timeout`

<!-- doc:config config.properties -->

限制授权挑战的有效时间。浏览器发起时开始计算 state 的有效期，FE 首次收到轮询、删除或交付结果时开始计算等待时间。驱动另有自己的等待期限。

`config.properties` · FE · 时长，默认 `15m`，最小 `1ms`。示例为 `http-server.authentication.oauth2.challenge-timeout=10m`。

### `http-server.authentication.oauth2.domain-hint`

<!-- doc:config config.properties -->

设置后，FE 在授权请求中同时发送 `domain_hint` 和 `prompt=select_account`。未设置时省略这两个参数。

`config.properties` · FE · 可选字符串。示例为 `http-server.authentication.oauth2.domain-hint=example.org`。

### `http-server.authentication.oauth2.refresh-tokens`

<!-- doc:config config.properties -->

启用后，FE 为浏览器登录签发受保护的会话。只有提供方返回刷新令牌时才能按需续期。关闭时请移除以下四个专用配置项。

`config.properties` · FE · 布尔值，默认 `false`。示例为 `http-server.authentication.oauth2.refresh-tokens=true`。

### `http-server.authentication.oauth2.refresh-tokens.secret-key`

<!-- doc:config config.properties -->

用于加密会话的独立 AES 密钥。非空值使用标准 Base64 编码，解码后为 16、24 或 32 字节。省略或留空时 FE 在启动时生成随机密钥，重启后原会话需要重新登录。

`config.properties` · FE · 可选秘密字符串，仅开启刷新时适用。示例为 `http-server.authentication.oauth2.refresh-tokens.secret-key=${ENV:SQL_SESSION_KEY}`。

### `http-server.authentication.oauth2.refresh-tokens.issued-token.timeout`

<!-- doc:config config.properties -->

从每次签发开始计算的会话有效期。建议不超过提供方的刷新令牌寿命。内层访问令牌独立到期。

`config.properties` · FE · 时长，默认 `1h`，仅开启刷新时适用。示例为 `http-server.authentication.oauth2.refresh-tokens.issued-token.timeout=45m`。

### `http-server.authentication.oauth2.refresh-tokens.issued-token.issuer`

<!-- doc:config config.properties -->

设置 FE 会话的签发者前缀。有效值在前缀后追加下划线和节点版本。版本改变后需要重新登录。

`config.properties` · FE · 非空字符串，默认 `Trino_coordinator`，仅开启刷新时适用。示例为 `http-server.authentication.oauth2.refresh-tokens.issued-token.issuer=analytics`。

### `http-server.authentication.oauth2.refresh-tokens.issued-token.audience`

<!-- doc:config config.properties -->

限定 FE 所签发会话的受众。此项与提供方访问令牌的受众校验相互独立。

`config.properties` · FE · 非空字符串，默认 `Trino_coordinator`，仅开启刷新时适用。示例为 `http-server.authentication.oauth2.refresh-tokens.issued-token.audience=analytics-clients`。

### `http-server.authentication.oauth2.oidc.discovery`

<!-- doc:config config.properties -->

启动时按 issuer 读取发现文档。设为 `false` 时需显式配置授权、令牌和公钥地址。

`config.properties` · FE · 布尔值，默认 `true`。示例为 `http-server.authentication.oauth2.oidc.discovery=false`。

### `http-server.authentication.oauth2.oidc.discovery.timeout`

<!-- doc:config config.properties -->

限定发现时等待和重试的总时间。临时网络错误、HTTP 408、429 和服务端错误可重试。发行者不符时停止启动。

`config.properties` · FE · 时长，默认 `30s`，仅开启发现时适用。示例为 `http-server.authentication.oauth2.oidc.discovery.timeout=45s`。

### `http-server.authentication.oauth2.auth-url`

<!-- doc:config config.properties -->

指定授权端点，显式值优先于发现文档中的 `authorization_endpoint`。作业凭据流程不访问此地址。

`config.properties` · FE · URI，静态模式必填。示例为 `http-server.authentication.oauth2.auth-url=https://id.example.com/authorize`。

### `http-server.authentication.oauth2.token-url`

<!-- doc:config config.properties -->

指定令牌端点，显式值优先于 `token_endpoint`。FE 在挑战中给出此地址，作业客户端需要能访问它。

`config.properties` · FE · URI，静态模式必填。示例为 `http-server.authentication.oauth2.token-url=https://id.example.com/token`。

### `http-server.authentication.oauth2.jwks-url`

<!-- doc:config config.properties -->

指定公钥集地址，显式值优先于 `jwks_uri`。本地验证使用提供方发布的 RSA 或 EC 公钥。

`config.properties` · FE · URI，静态模式必填。示例为 `http-server.authentication.oauth2.jwks-url=https://id.example.com/keys`。

### `http-server.authentication.oauth2.end-session-url`

<!-- doc:config config.properties -->

仅关闭发现时接受此键。开启发现时只读取 `end_session_endpoint`，省略即没有退出地址。仅网页退出使用此地址。

`config.properties` · FE · URI，静态模式可选。示例为 `http-server.authentication.oauth2.end-session-url=https://id.example.com/logout`。

### `http-server.authentication.oauth2.oidc.use-userinfo-endpoint`

<!-- doc:config config.properties -->

允许使用 UserInfo 端点。设为 `false` 时同时忽略显式及发现的 UserInfo 地址，使用本地 JWT 验证。

`config.properties` · FE · 布尔值，默认 `true`，仅开启发现时适用。示例为 `http-server.authentication.oauth2.oidc.use-userinfo-endpoint=false`。

### `http-server.authentication.oauth2.userinfo-url`

<!-- doc:config config.properties -->

显式地址优先于 `userinfo_endpoint`。静态模式省略时使用本地验签。选中 UserInfo 后，服务拒绝或请求失败时该方法认证失败。

`config.properties` · FE · URI，可选。示例为 `http-server.authentication.oauth2.userinfo-url=https://id.example.com/userinfo`。

### `http-server.authentication.oauth2.access-token-issuer`

<!-- doc:config config.properties -->

指定本地验证所需的访问令牌发行者。省略时先取发现文档的 `access_token_issuer`，再取配置的 `issuer`。

`config.properties` · FE · 字符串，可选。示例为 `http-server.authentication.oauth2.access-token-issuer=https://tokens.example.com`。

### `http-server.authentication.oauth2.scopes`

<!-- doc:config config.properties -->

指定作业挑战中提示的授权范围。客户端显式指定的 scope 优先。

`config.properties` · FE · 逗号分隔的字符串集合，默认 `openid`。示例为 `http-server.authentication.oauth2.scopes=openid,email`。

### `http-server.authentication.oauth2.additional-audiences`

<!-- doc:config config.properties -->

扩展本地验证的受众集合。令牌列出受众时，至少一个值须匹配此列表或 FE 的客户端标识。未提供受众或空列表也可通过此项检查。

`config.properties` · FE · 逗号分隔的字符串列表，默认无额外受众。示例为 `http-server.authentication.oauth2.additional-audiences=nightly,reporting`。

### `http-server.authentication.oauth2.audience`

<!-- doc:config config.properties -->

沿用 [`additional-audiences`](#http-serverauthenticationoauth2additional-audiences) 的类型、默认行为和作用范围。两种拼写只能使用一种。

`config.properties` · FE · 兼容别名。示例为 `http-server.authentication.oauth2.audience=nightly`。

### `http-server.authentication.oauth2.jwt-type`

<!-- doc:config config.properties -->

限定本地验证的 JWT 头字段 `typ`，忽略大小写。省略配置时允许字段缺失或值为 `JWT`。

`config.properties` · FE · 字符串，可选。示例为 `http-server.authentication.oauth2.jwt-type=at+jwt`。

### `http-server.authentication.oauth2.max-clock-skew`

<!-- doc:config config.properties -->

指定本地检查 `exp` 和 `nbf` 时容许的时钟偏差。直接提交的令牌可省略这两个字段。

`config.properties` · FE · 时长，默认 `1m`，最小 `0s`。示例为 `http-server.authentication.oauth2.max-clock-skew=30s`。

### `http-server.authentication.oauth2.principal-field`

<!-- doc:config config.properties -->

从已验证的声明读取字符串主体。即使 UserInfo 请求成功，缺少指定字段也无法登录。

`config.properties` · FE · 字符串，默认 `sub`。示例为 `http-server.authentication.oauth2.principal-field=email`。

### `http-server.authentication.oauth2.user-mapping.file`

<!-- doc:config config.properties -->

按文件中的规则顺序将主体映射为 SQL 用户。与正则选项互斥。

`config.properties` · FE · 非空文件路径，可选。示例为 `http-server.authentication.oauth2.user-mapping.file=etc/oauth-mapping.json`。

### `http-server.authentication.oauth2.user-mapping.pattern`

<!-- doc:config config.properties -->

通过捕获组提取用户名。不能与规则文件同时配置。两项都省略时使用主体原名。

`config.properties` · FE · 正则文本，可选。示例为 `http-server.authentication.oauth2.user-mapping.pattern=^([^@]+)@example[.]com$`。

## JWT 验签和用户映射

在启用 JWT 的角色上配置以下选项。FE 的 SQL 与[网页 JWT](../security/web-ui-jwt.md) 共用同一份配置，任一入口均可单独启用。换钥时逐个角色检查新令牌和旧令牌，见 [Bearer JWT 与撤钥](../security/README.md#bearer-jwt-与撤钥)。

### `http-server.authentication.jwt.key-file`

<!-- doc:config config.properties -->

指定固定密钥文件、含 `${KID}` 的路径模板或 HTTP(S) JWKS 地址。固定密钥和已加载的模板密钥会保留到角色重启。远程首取失败阻止启动，后续刷新失败保留上次成功的集合。

`config.properties` · FE、BE · 启用 JWT 时必填。示例为 `http-server.authentication.jwt.key-file=https://issuer.example/keys`。

### `http.authentication.jwt.key-file`

<!-- doc:config config.properties -->

[`http-server.authentication.jwt.key-file`](#http-serverauthenticationjwtkey-file) 的别名。两个拼写只能选一个。

### `http-server.authentication.jwt.principal-field`

<!-- doc:config config.properties -->

从已验证令牌读取字符串主体，再应用用户映射。字段缺失或类型不符时拒绝登录。

`config.properties` · FE、BE · 默认 `sub`。示例为 `http-server.authentication.jwt.principal-field=preferred_username`。

### `http-server.authentication.jwt.required-issuer`

<!-- doc:config config.properties -->

要求 `iss` 字符串与配置值完全一致。核对签发方是否包含结尾斜杠。

`config.properties` · FE、BE · 省略时不限制签发方。示例为 `http-server.authentication.jwt.required-issuer=https://issuer.example`。

### `http.authentication.jwt.required-issuer`

<!-- doc:config config.properties -->

[`http-server.authentication.jwt.required-issuer`](#http-serverauthenticationjwtrequired-issuer) 的别名。两个拼写只能选一个。

### `http-server.authentication.jwt.required-audience`

<!-- doc:config config.properties -->

要求 `aud` 字符串等于配置值，或受众数组包含该值。启用后，缺少受众的令牌不能登录。

`config.properties` · FE、BE · 省略时不限制受众。示例为 `http-server.authentication.jwt.required-audience=analytics`。

### `http.authentication.jwt.required-audience`

<!-- doc:config config.properties -->

[`http-server.authentication.jwt.required-audience`](#http-serverauthenticationjwtrequired-audience) 的别名。两个拼写只能选一个。

### `http-server.authentication.jwt.user-mapping.file`

<!-- doc:config config.properties -->

用规则文件将 JWT 主体映射为 SQL 用户。与下方的正则选项互斥。用允许和拒绝的主体分别验证。

`config.properties` · FE、BE · 可选，规则文件路径。示例为 `http-server.authentication.jwt.user-mapping.file=/etc/novarocks/jwt-mapping.json`。

### `http-server.authentication.jwt.user-mapping.pattern`

<!-- doc:config config.properties -->

从正则捕获组取得用户名。下例将 `alice@corp` 映射为 `alice`，客户端应以 `alice` 提交 SQL。

`config.properties` · FE、BE · 可选，正则文本。示例为 `http-server.authentication.jwt.user-mapping.pattern=([^@]+)@corp`。

## 管理身份和密码认证器

### `management.user`

<!-- doc:config config.properties -->

为 HTTP 管理请求配置固定用户，包括管理读取和[远程下线 worker](../administration/lifecycle.md#平滑下线一台-worker)。该用户不会自动成为 SQL 用户，先核对可访问管理入口的网络。不要给它 `system_information` 的写权限，否则能访问该端口的人都能让 worker 下线。

`config.properties` · FE、BE · 非空用户名 · 没有默认值。示例为 `management.user=monitor`。

### `management.user.https-enabled`

<!-- doc:config config.properties -->

将已设的固定管理用户用于 HTTPS 管理请求。核对该入口实际身份，避免用管理读成功推断 SQL 认证成功。

`config.properties` · FE、BE · 布尔 · 默认值为 `false`。示例为 `management.user.https-enabled=true`。

### `password-authenticator.config-files`

<!-- doc:config config.properties -->

采用 PASSWORD 时按顺序列出认证器文件，以逗号分隔。每个文件选择一个插件。目录明确拒绝凭据时可以继续尝试后续插件，目录失联或超时则停止并返回 401。

`config.properties` · FE、BE · 认证器属性文件列表 · 省略时按角色目录查找 password-authenticator.properties。示例为 `password-authenticator.config-files=/etc/novarocks/password-authenticator.properties`。

## 文件认证器和用户组

密码选项写入 password-authenticator.properties，组提供器选项写入 group-provider.properties。文件来源的刷新周期可分别设置。选用组件时核对文件所有者、格式和刷新后的新请求，错误时先查报告中的插件文件路径。

### `password-authenticator.name`

<!-- doc:config plugin properties -->

选择本地密码文件或 [LDAP 目录](../security/README.md#ldap-登录)。两个插件的配置分别写入各自的文件。

`plugin properties` · FE、BE · `file` 或 `ldap` · 每份密码认证器配置必填。示例为 `password-authenticator.name=ldap`。

## LDAP 目录连接

以下选项在 [LDAP 登录](../security/README.md#ldap-登录)和[取得用户组](../security/README.md#从-ldap-取得用户组)中含义相同，分别写入 password-authenticator.properties 和 group-provider.properties。两份文件互不继承，都用目录时各写一遍。

### `ldap.url`

<!-- doc:config plugin properties -->

目录地址，多个地址用空格分隔，按顺序尝试。连不上时试下一个，目录回答密码错误时立即停止。地址可以带路径，如 `ldaps://directory.example:636/dc=example`，路径接在各搜索起点之后。启动时只检查开头是否为 `ldap://` 或 `ldaps://`，其余错误在连接时才报告。先验证每个角色都能连接目录并信任其证书。

`plugin properties` · FE、BE · 使用 LDAP 时必填。示例为 `ldap.url=ldaps://ldap1.example:636 ldaps://ldap2.example:636`。

### `ldap.allow-insecure`

<!-- doc:config plugin properties -->

允许 `ldap.url` 以 `ldap://` 开头。没有配置信任库和密钥库时，这种连接会明文传输密码，优先使用 `ldaps://`。

`plugin properties` · FE、BE · 布尔，默认 `false`。示例为 `ldap.allow-insecure=false`。

### `ldap.ignore-referrals`

<!-- doc:config plugin properties -->

默认跟随目录转介，并把同一账号的密码发给转介目标，需信任这些目标。设为 `true` 后只用本地条目，并要求目录把转介当作普通条目返回。目录仍返回转介时，需要读完全部结果的搜索按失败处理。

`plugin properties` · FE、BE · 布尔，默认 `false`。示例为 `ldap.ignore-referrals=true`。

### `ldap.timeout.connect`

<!-- doc:config plugin properties -->

分别限制建连和每次绑定等待。设为 `0s` 关闭此计时器。

`plugin properties` · FE、BE · 非负时长，默认 1 分钟。示例为 `ldap.timeout.connect=5s`。

### `ldap.timeout.read`

<!-- doc:config plugin properties -->

分别限制启动搜索和等待下一条目录响应的时间。设为 `0s` 关闭此计时器。

`plugin properties` · FE、BE · 非负时长，默认 1 分钟。示例为 `ldap.timeout.read=10s`。

### `ldap.ssl.truststore.path`

<!-- doc:config plugin properties -->

校验目录服务器的证书文件，可以是 PEM、JKS 或 PKCS#12，按内容识别。设置后只信任其中的证书，而且所有目录连接都使用 TLS，写成 `ldap://` 的地址和转介也一样。旧名 `ldap.ssl-trust-certificate` 仍有效，两个名字都写会启动失败。PKCS#12 只采用带 Java 可信标记的证书，`keytool` 导入的证书都有。

`plugin properties` · FE、BE · 可选，默认使用密钥库中的证书，两者都没有时使用系统信任根。示例为 `ldap.ssl.truststore.path=/etc/novarocks/directory-ca.pem`。

### `ldap.ssl.truststore.password`

<!-- doc:config plugin properties -->

信任库的密码。PEM 忽略它。JKS 不写密码也能读取。加密的 PKCS#12 不写密码时可以启动，但读不出证书，之后的连接都会失败。使用密钥引用。

`plugin properties` · FE、BE · 可选。示例为 `ldap.ssl.truststore.password=${ENV:LDAP_TRUST_PASSWORD}`。

### `ldap.ssl.keystore.path`

<!-- doc:config plugin properties -->

目录要求客户端证书时，提供含证书和私钥的 PEM、JKS 或 PKCS#12 文件。证书不在有效期内会启动失败。没有配置信任库时，目录服务器只能由这个文件中的证书校验。设置后所有目录连接都使用 TLS。限制文件读取权限。

`plugin properties` · FE、BE · 可选，默认不提供客户端证书。示例为 `ldap.ssl.keystore.path=/etc/novarocks/directory-client.p12`。

### `ldap.ssl.keystore.password`

<!-- doc:config plugin properties -->

密钥库的密码。JKS、PKCS#12 和加密的 PEM 私钥必须填写，未加密的 PEM 忽略它。使用密钥引用。

`plugin properties` · FE、BE · 按文件格式可选或必填。示例为 `ldap.ssl.keystore.password=${ENV:LDAP_KEY_PASSWORD}`。

### `ldap.user-base-dn`

<!-- doc:config plugin properties -->

查找用户条目的起点，搜索整个子树，范围需覆盖目标用户。直接绑定且不检查登录资格时无需搜索。取组时允许写空值，此时从地址中的路径或目录根开始。

`plugin properties` · FE、BE · 登录插件配置搜索过滤器时必填，取组必填。示例为 `ldap.user-base-dn=ou=people,dc=example`。

## LDAP 目录认证

以下选项写入选择 `password-authenticator.name=ldap` 的插件文件，还要配置上述[目录连接](#ldap-目录连接)。直接绑定和服务账号搜索的完整示例见 [LDAP 登录](../security/README.md#ldap-登录)。

### `ldap.user-bind-pattern`

<!-- doc:config plugin properties -->

按冒号分隔候选 DN。每个生效的非空候选都须包含字面量 `${USER}`。服务账号模式忽略这些候选。

`plugin properties` · FE、BE · 直接绑定时必填。示例为 `ldap.user-bind-pattern=uid=${USER},ou=people,dc=example`。

### `ldap.bind-dn`

<!-- doc:config plugin properties -->

指定搜索用户的服务账号。必须同时提供绑定密码、搜索起点和过滤器。查到唯一用户 DN 后，再用用户密码绑定。

`plugin properties` · FE、BE · 服务账号模式必填。示例为 `ldap.bind-dn=uid=lookup,ou=service,dc=example`。

### `ldap.bind-password`

<!-- doc:config plugin properties -->

提供与 `ldap.bind-dn` 配对的服务账号密码。使用密钥引用，并确保角色进程能读取相应环境变量。

`plugin properties` · FE、BE · 服务账号模式必填。示例为 `ldap.bind-password=${ENV:LDAP_BIND_PASSWORD}`。

### `ldap.group-auth-pattern`

<!-- doc:config plugin properties -->

过滤器须包含 `${USER}`。直接绑定时用于检查登录资格，服务账号模式下用于查找唯一 DN。它不产生 SQL 用户组，用户组由[组提供器](#group-providername)决定。

`plugin properties` · FE、BE · 直接绑定时可选，服务账号模式必填。示例为 `ldap.group-auth-pattern=(&(uid=${USER})(description=member))`。

### `ldap.cache-ttl`

<!-- doc:config plugin properties -->

相同凭据命中成功缓存时不会延长有效期。改密或撤销资格后，旧凭据在到期前仍可能登录。设为 `0s` 可禁用缓存。

`plugin properties` · FE、BE · 非负时长，默认 1 小时。示例为 `ldap.cache-ttl=5m`。

## LDAP 用户组

以下选项写入选择 `group-provider.name=ldap` 的 group-provider.properties，还要配置上述[目录连接](#ldap-目录连接)。先按[两种查询方式](../security/README.md#从-ldap-取得用户组)选择，写了另一种方式的选项会启动失败。过滤器在启动时不检查，写错会使所有用户的组为空，角色日志中有 ERROR。

### `ldap.admin-user`

<!-- doc:config plugin properties -->

查询用户和组所用账号的完整 DN，与登录用户无关。与密码同时写空值表示匿名访问。

`plugin properties` · FE、BE · 取组必填，允许空值。示例为 `ldap.admin-user=uid=lookup,ou=service,dc=example`。

### `ldap.admin-password`

<!-- doc:config plugin properties -->

查询账号的密码。目录拒绝它时，提交语句返回 500，管理请求和按 ID 的查询操作返回 403。使用密钥引用。

`plugin properties` · FE、BE · 取组必填，允许空值。示例为 `ldap.admin-password=${ENV:LDAP_ADMIN_PASSWORD}`。

### `ldap.user-search-filter`

<!-- doc:config plugin properties -->

查找用户条目的过滤器，`{0}` 代表用户名，其中的特殊字符会自动转义。匹配多个条目时取第一个。

`plugin properties` · FE、BE · LDAP 过滤器，默认 `(uid={0})`。示例为 `ldap.user-search-filter=(sAMAccountName={0})`。

### `ldap.group-name-attribute`

<!-- doc:config plugin properties -->

组名取自哪个属性。读用户条目时与组 DN 最前面一段的类型比较，搜索组条目时读取该属性的第一个值。对不上或没有值时，用组的完整 DN 作为组名。

`plugin properties` · FE、BE · 属性名，默认 `cn`。示例为 `ldap.group-name-attribute=cn`。

### `ldap.use-group-filter`

<!-- doc:config plugin properties -->

`false` 读取用户条目上的组属性，`true` 按成员搜索组条目。Trino 484 的文档写默认 `true`，实际默认是 `false`，NovaRocks 与实际行为一致。

`plugin properties` · FE、BE · 布尔，默认 `false`。示例为 `ldap.use-group-filter=true`。

### `ldap.user-member-of-attribute`

<!-- doc:config plugin properties -->

用户条目上列出组 DN 的属性。目录需要维护这个属性。

`plugin properties` · FE、BE · `ldap.use-group-filter=false` 时可用，不能为空，默认 `memberOf`。示例为 `ldap.user-member-of-attribute=memberOf`。

### `ldap.group-base-dn`

<!-- doc:config plugin properties -->

查找组条目的起点，搜索整个子树。

`plugin properties` · FE、BE · `ldap.use-group-filter=true` 时必填，允许空值。示例为 `ldap.group-base-dn=ou=groups,dc=example`。

### `ldap.group-search-filter`

<!-- doc:config plugin properties -->

只保留符合该条件的组，与成员条件同时生效。

`plugin properties` · FE、BE · `ldap.use-group-filter=true` 时可选。示例为 `ldap.group-search-filter=(cn=trino_*)`。

### `ldap.group-search-member-attribute`

<!-- doc:config plugin properties -->

组条目上列出成员 DN 的属性。

`plugin properties` · FE、BE · `ldap.use-group-filter=true` 时可用，默认 `member`。示例为 `ldap.group-search-member-attribute=uniqueMember`。

## 密码文件和组文件

### `file.password-file`

<!-- doc:config plugin properties -->

密码文件每行用户名、冒号及支持的散列编码。按[示例](../security/README.md)建立仅服务身份可读的文件。

`plugin properties` · FE、BE · 非空文件路径 · 选用此模式时必填。示例为 `file.password-file=/etc/novarocks/password.db`。

### `file.auth-token-cache.max-size`

<!-- doc:config plugin properties -->

每代密码文件的认证结果缓存容量，0 关闭。修改认证输入后用新请求检查，不要复用旧连接推断。

`plugin properties` · FE、BE · 非负整数，条 · 默认值为 `1000`。示例为 `file.auth-token-cache.max-size=0`。

### `file.refresh-period`

<!-- doc:config plugin properties -->

文件认证器或组提供器重新检查本地文件的周期。文件内容可刷新，已登记查询仍沿用当时的身份。

`plugin properties` · FE、BE · 时长，至少 1 毫秒 · 默认值为 `5s`。示例为 `file.refresh-period=5s`。

### `group-provider.name`

<!-- doc:config plugin properties -->

选择用户组的来源，[本地组文件](#filegroup-file)或 [LDAP 目录](#ldap-用户组)。每个角色最多一个来源，没有该文件时用户组为空。用 `current_groups()` 核对结果。

`plugin properties` · FE、BE · `file` 或 `ldap` · 安装 group-provider.properties 时必填。示例为 `group-provider.name=ldap`。

### `file.group-file`

<!-- doc:config plugin properties -->

组文件每行采用 `analysts:alice,bob` 形式。记录新的组后等刷新再发起新语句。

`plugin properties` · FE、BE · 非空文件路径 · 选用此模式时必填。示例为 `file.group-file=/etc/novarocks/groups.txt`。

### `group-provider.group-case`

<!-- doc:config plugin properties -->

保留、转小写或转大写组名，两种来源都适用。核对的是组名，用户名映射另行配置。

`plugin properties` · FE、BE · KEEP、LOWER、UPPER · 默认值为 `KEEP`。示例为 `group-provider.group-case=LOWER`。

## 系统授权

主 HTTP 和 HTTPS 共用本角色的规则。先核对[授权顺序和失败处理](../security/access.md#部署两层规则)。

### `access-control.config-files`

<!-- doc:config config.properties -->

按逗号分隔列出系统插件文件。显式非空列表替换默认选择，按顺序检查，任一拒绝即失败。缺省文件也不存在时使用 default。

`config.properties` · FE、BE · 路径列表 · 省略时按角色目录查找 access-control.properties。示例为 `access-control.config-files=/etc/novarocks/access-control.properties`。

### `access-control.name`

<!-- doc:config plugin properties -->

default 拒绝冒充及系统信息写。allow-all 全放行。read-only 限制写操作且拒绝系统信息读。file 从 JSON 加载策略。

`plugin properties` · FE、BE · default、allow-all、read-only、file · 插件文件中必填。示例为 `access-control.name=file`。

### `security.config-file`

<!-- doc:config plugin properties -->

选择 file 的系统规则。部署者控制该来源，使用受信目录或 HTTPS。规则与[披露示例](../security/access.md#核对列和清单)对应。

`plugin properties` · FE、BE · 本地路径或 HTTP(S) URL · file 必填。示例为 `security.config-file=/etc/novarocks/system.json`。

### `security.json-pointer`

<!-- doc:config plugin properties -->

从该 JSON 文档选择规则对象。指向缺失字段或非对象会导致加载失败。

`plugin properties` · FE、BE · JSON Pointer · 默认取根对象。示例为 `security.json-pointer=/system`。

### `security.refresh-period`

<!-- doc:config plugin properties -->

期限从成功加载起算。到期后首次检查等待刷新，读取失败时该检查报错，后续检查可重试。

`plugin properties` · FE、BE · 时长，至少 1ms · 默认沿用初装版本。示例为 `security.refresh-period=1m`。

## 网页界面

安装步骤、登录方式和代理要求见[网页界面](../administration/web-ui.md)。只在 FE 配置。

### `web-ui.enabled`

<!-- doc:config config.properties -->

是否提供网页。未设置时由安装根下是否有 `web-ui/` 决定。设为 `true` 而文件缺失时，预检和启动都会失败。

`config.properties` · FE · 布尔值 · 省略时按安装目录判断。示例为 `web-ui.enabled=false`。

### `web-ui.authentication.type`

<!-- doc:config config.properties -->

网页的登录方式，与 SQL 的认证方法分别设置。SQL 列表含 PASSWORD 时默认 FORM，否则首项是 JWT 时使用 [JWT](../security/web-ui-jwt.md)，首项是 INSECURE 时使用 INSECURE，首项是 OAUTH2 时使用 [OAUTH2](../security/web-ui-oauth2.md)。

`config.properties` · FE · FORM、INSECURE、JWT、OAUTH2 或 FIXED · 省略时按 SQL 的认证列表推导。示例为 `web-ui.authentication.type=FORM`。

### `web-ui.user`

<!-- doc:config config.properties -->

FIXED 模式下所有访问者使用的身份，权限按这个用户判断。其他模式设置它会报错。

`config.properties` · FE · 非空用户名 · FIXED 时必填。示例为 `web-ui.user=dashboard`。

### `web-ui.session-timeout`

<!-- doc:config config.properties -->

表单登录后会话的有效时长，到期需要重新登录。FIXED 和 OAUTH2 模式不接受此键。

`config.properties` · FE · 时长 · 默认值为 `1d`。示例为 `web-ui.session-timeout=8h`。

### `web-ui.shared-secret`

<!-- doc:config config.properties -->

签发会话的密钥。设置后，FE 重启不会让已登录的用户退出。省略时每次启动随机生成。FIXED 和 OAUTH2 模式不接受此键。

`config.properties` · FE · 非空字符串，用环境变量引用提供 · 省略时随机生成。示例为 `web-ui.shared-secret=${ENV:NOVAROCKS_WEB_UI_SECRET}`。

## 其他插件选择器

### `cache-manager.config-files`

<!-- doc:config config.properties -->

在每台 FE 和 BE 上按逗号分隔的列表加载文件。重复赋值以最后一个完整列表为准。以 `etc/` 开头的路径相对所选配置目录，其他相对路径从角色数据根解析。未选择内存管理器时仍自动安装一个。显式选择时同类只允许一份。可在[存储配置](../storage/properties.md#icebergmetadata-cacheenabled)中为每个 Iceberg 目录选择是否使用。

`config.properties` · FE、BE · 路径列表 · 默认值为 `空列表`。示例为 `cache-manager.config-files=/etc/novarocks/cache-manager.properties`。

### `cache-manager.name`

<!-- doc:config plugin properties -->

缓存管理器文件中的必填名称。可选 `memory` 和 `alluxio`，分别使用独立的文件。名称按字面选择工厂，不能写环境变量引用。其他属性值可使用已有的环境变量引用语法。属性按管理器文件设置，不能放入目录或会话。

### `fs.cache.directories`

<!-- doc:config plugin properties -->

必填，按顺序列出本机绝对目录，用逗号分隔。各角色进程独占自己的目录。示例为 `/data/nvme0/iceberg,/data/nvme1/iceberg`。容量列表须按相同次序逐项对应。

### `fs.cache.max-sizes`

<!-- doc:config plugin properties -->

每个目录的 DataSize 列表，默认为空。例如 `50GB,100GB`。与 `fs.cache.max-disk-usage-percentages` 二选一。小于一整页的额度只可能放下足够短的文件尾页。

### `fs.cache.max-disk-usage-percentages`

<!-- doc:config plugin properties -->

每个目录所在文件系统总容量的整数百分比，取值 0 到 100，默认为空。示例为 `40,60`。按总容量计算，同一文件系统的多个目录应合计规划，另留日志和临时文件空间。

### `fs.cache.page-size`

<!-- doc:config plugin properties -->

每页 DataSize，默认 `1MB`，最小 `64kB`，最大 `15MB`。读取小范围可能向存储请求完整页。

### `fs.cache.ttl`

<!-- doc:config plugin properties -->

Duration，默认 `7d`，换算到整秒，半秒向上取整。按页写入时间过期，读取和重启不续期。有效值为零时不查页、不填页，也不为填页扩大回源范围。目录仍选择磁盘管理器。

### `fs.memory-cache.max-size`

<!-- doc:config plugin properties -->

DataSize，例如 `128MB`，覆盖整个角色所有目录的共享容量。省略时取进程内存上界的 2%，向下取整到字节。不能显式写 `2%`。`0B` 不保留副本。容量包含键和保留的文件内容，读者仍在使用的副本可能在逐出后继续占用内存。

### `fs.memory-cache.max-content-length`

<!-- doc:config plugin properties -->

单个文件可保留的最大长度，类型为 DataSize，默认为 `8MB`，最高 `15MB`。等于上限时仍可缓存，超过上限时直接读取。

### `fs.memory-cache.ttl`

<!-- doc:config plugin properties -->

从成功写入起计的保留时间，类型为 Duration，默认为 `1h`。命中不会续期，`0s` 关闭保留。重启后重新读取。

### `event-listener.config-files`

<!-- doc:config config.properties -->

选中事件监听文件只影响检查记录。未提供外部事件投递，排查请求请查查询记录和日志。

`config.properties` · FE · 路径列表 · 省略时按角色目录查找 event-listener.properties。示例为 `event-listener.config-files=/etc/novarocks/event-listener.properties`。

### `exchange-manager.config-file`

<!-- doc:config config.properties -->

示例用于识别部署残留。选中的外部持久化交换插件不受支持，预检拒绝时不要用空文件绕过。

`config.properties` · FE、BE · 非空路径 · 省略时按角色目录查找 exchange-manager.properties。示例为 `exchange-manager.config-file=/etc/novarocks/exchange-manager.properties`。

## 日志

先确定前台 run 还是后台 start。后台应用日志还受启动器输出文件参数控制，详见[启动器](../administration/launcher.md)。检查新进程的实际日志位置、轮转和磁盘可用量。

### `log.enable-console`

<!-- doc:config config.properties -->

前台是否向控制台输出。后台应用日志关闭控制台，另查启动器和服务日志。

`config.properties` · FE、BE · 布尔 · 默认值为 `true`。示例为 `log.enable-console=true`。

### `log.path`

<!-- doc:config config.properties -->

应用日志目标。选择文件时先确保父目录可写，并为同机的多个角色分开设置。

`config.properties` · FE、BE · console 或文件路径 · 默认值为 `console`。示例为 `log.path=/var/log/novarocks/server.log`。

### `log.output-file`

<!-- doc:config config.properties -->

[`log.path`](#logpath) 的别名。两个拼写只能选一个。

### `log.levels-file`

<!-- doc:config config.properties -->

选择日志级别文件。使用不存在的显式路径或无效等级会使预检失败。

`config.properties` · FE、BE · 非空文件路径 · 省略时按角色目录查找 log.properties。示例为 `log.levels-file=/etc/novarocks/log.properties`。

### `log.max-size`

<!-- doc:config config.properties -->

活动日志文件的滚动大小。核对文件输出是否启用及实际轮转记录。

`config.properties` · FE、BE · 正数据量 · 默认值为 `100MB`。示例为 `log.max-size=100MB`。

### `log.max-total-size`

<!-- doc:config config.properties -->

活动文件和保留文件的总量限制。按角色合计本机磁盘需求，不能当成整机上限。

`config.properties` · FE、BE · 正数据量 · 默认值为 `1GB`。示例为 `log.max-total-size=1GB`。
