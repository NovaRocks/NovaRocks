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

[按完整键名查找](keys.md) · [配置预检](roles.md) · [配置总览](README.md)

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

先按[客户端入口](../security/README.md#选择客户端入口)选协议，再决定认证方式。显式文件路径要对服务进程可读。同一种认证方式的映射文件和正则至多选一个。变更后比较新连接的 current_user 与管理读，并验证错误身份的响应。

### `http-server.authentication.type`

<!-- doc:config config.properties -->

决定有效 HTTPS 上的认证方式。密码方式同时安装文件认证器。自报模式只适用于受信环境。

`config.properties` · FE、BE · 有序方法列表，INSECURE 或 PASSWORD · 默认值为 `insecure`。示例为 `http-server.authentication.type=PASSWORD`。

### `http-server.authentication.allow-insecure-over-http`

<!-- doc:config config.properties -->

控制明文入口是否接受自报身份。纯 HTTP 默认场景允许，双协议若需明文自报应明确配置。禁用时检查 HTTP 请求是否返回 403。

`config.properties` · FE、BE · 布尔 · 缺省时由 HTTPS、转发和认证方式决定。示例为 `http-server.authentication.allow-insecure-over-http=false`。

### `http-server.authentication.insecure.user-mapping.file`

<!-- doc:config config.properties -->

处理自报身份的映射规则，适用于要区分多条规则的情况。先用允许和拒绝的测试名核对。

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

### `management.user`

<!-- doc:config config.properties -->

为 HTTP 管理读配置固定用户。该用户不会自动成为 SQL 用户，先核对可访问管理入口的网络。

`config.properties` · FE、BE · 非空用户名 · 没有默认值。示例为 `management.user=monitor`。

### `management.user.https-enabled`

<!-- doc:config config.properties -->

将已设的固定管理用户用于 HTTPS 管理读。核对该入口实际身份，避免用管理读成功推断 SQL 认证成功。

`config.properties` · FE、BE · 布尔 · 默认值为 `false`。示例为 `management.user.https-enabled=true`。

### `password-authenticator.config-files`

<!-- doc:config config.properties -->

采用 PASSWORD 时选择认证器文件。每个文件再指向本地密码文件，路径与用户身份都要核实。

`config.properties` · FE、BE · 认证器属性文件列表 · 省略时按角色目录查找 password-authenticator.properties。示例为 `password-authenticator.config-files=/etc/novarocks/password-authenticator.properties`。

## 文件认证器和用户组

密码选项写入 password-authenticator.properties，组提供器和组文件选项写入 group-provider.properties。刷新周期可分别设置。选用组件时核对文件所有者、格式和刷新后的新请求，错误时先查报告中的插件文件路径。

### `password-authenticator.name`

<!-- doc:config plugin properties -->

选择密码文件认证器。认证器文件不能直接填写用户密码。

`plugin properties` · FE、BE · 仅 file · 选用此模式时必填。示例为 `password-authenticator.name=file`。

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

组提供器使用本地文件，核对加载结果以及 current_groups() 的返回值。

`plugin properties` · FE、BE · 仅 file · 选用此模式时必填。示例为 `group-provider.name=file`。

### `file.group-file`

<!-- doc:config plugin properties -->

组文件每行采用 `analysts:alice,bob` 形式。记录新的组后等刷新再发起新语句。

`plugin properties` · FE、BE · 非空文件路径 · 选用此模式时必填。示例为 `file.group-file=/etc/novarocks/groups.txt`。

### `group-provider.group-case`

<!-- doc:config plugin properties -->

保留、转小写或转大写组名。核对的是组名，用户名映射另行配置。

`plugin properties` · FE、BE · KEEP、LOWER、UPPER · 默认值为 `KEEP`。示例为 `group-provider.group-case=LOWER`。

## 其他插件选择器

这些键选文件。预检会区分找不到文件、策略不支持和文件已识别但无执行效果。不能据此宣称已经启用外部插件。若未使用相应功能，省略键并检查默认目录中是否存在旧文件。

### `access-control.config-files`

<!-- doc:config config.properties -->

指定访问控制文件。示例是排错用的选择器，现有实现会拒绝选中的外部安全插件，不能用来打开 SQL 授权。

`config.properties` · FE、BE · 路径列表 · 省略时按角色目录查找 access-control.properties。示例为 `access-control.config-files=/etc/novarocks/access-control.properties`。

### `cache-manager.config-files`

<!-- doc:config config.properties -->

选择缓存管理器文件，已选性能插件没有运行效果。需要当前文件缓存时查 BE 的 page-cache-capacity。

`config.properties` · FE、BE · 路径列表 · 默认值为 `空列表`。示例为 `cache-manager.config-files=/etc/novarocks/cache-manager.properties`。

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
