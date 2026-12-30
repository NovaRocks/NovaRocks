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

# 内部通信、JWT 与可选 TLS

[在本机验证自动 TLS 和公告失败](cluster-tls.md) · [验证管理入口](access.md)

[身份与安全](README.md) · [发现与管理 worker](../administration/cluster.md#发现与管理-worker)

本指南说明 NovaRocks 内部通信的认证和传输配置。它适用于所有 deployable `fe` 与 `be`
进程，以及 all-in-one 中的两份正常 role config。设计裁决见
[ADR-0110](../../../../adr/ADR-0110-native-trust-authenticated-plaintext-and-optional-tls.md)。

## 内部通信的必需配置

FE→BE 和 BE→BE RPC 以及 worker HTTP 公告都要求部署 JWT。同一部署的角色通过
`node.properties` 声明相同环境，例如 `node.environment=analytics_prod`。在每份
`config.properties` 中配置共享材料。

```properties
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
```

环境名使用 `[a-z0-9][_a-z0-9]*`。NovaRocks 对带版本前缀的完整环境名做 SHA-256，
以 `env1.` 和小写无填充 Base32 形成部署域。该域供 JWT、密钥派生和成员描述符使用。
原始环境名保留在 FE 的节点信息中。

每个部署使用密码学随机数生成至少 32 字节随机材料，并安全分发给各角色。

```bash
export NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET=$(openssl rand -base64 32)
```

配置解析和引用展开后的完整 UTF-8 原样进入密钥派生。配置值须至少 32 字节，
预检拒绝缺失或无效的输入。JWT 诊断的 subject 为角色名 `fe` 或 `be`。

JWT 只证明 caller 知道该 deployment secret。它不是 SQL authorization、backend membership、
topology generation、query identity 或 protobuf message MAC；终止或移除一个 Backend 也不会撤销已泄露的
deployment secret。

## BE Data／Control 的准确入口

每个 worker 提供独立的 Data 和 Control RPC。两者的配置键分别为 `novarocks.internal-communication.port` 和 `novarocks.internal-communication.control-port`，缺省分别为 9080 和 9081。公布地址共用规范的 `node.internal-address`。NAT 映射可通过 `advertise-port` 和 `advertise-control-port` 独立覆盖，缺省取相应有效监听端口。

`ApplyTaskControlOperations`、`Heartbeat`、`GetMemoryInfo`、`GetNodeStatus` 和 catalog manifest 分页使用 Control。Task 下发、状态和结果、catalog prune、worker 间 exchange 和 runtime filter 使用 Data。入口先认证再按 method manifest 检查域，错误域在读取正文前拒绝。各端口应分别映射到原监听。coordinator 只发起 RPC。

coordinator 向登记地址发起 Heartbeat。应答只能核实返回的 Control 地址和部署一致的进程。描述符在同一进程内固定，catalog 分页及其余精确进程 RPC 继续由请求围栏验证。

Data 和 Control 使用各自的监听与运行时。连接绑定到准确的进程、端点、方向和通信类别。
握手和首个认证请求受原期限保护。长订阅与短观察分开拨号，同代并发拨号共享结果。
每个实际参与的 worker 进程使用独立的状态订阅。coordinator 对每个 worker 进程固定使用
4 条连接承载长订阅，轮流分配，不限制每条连接上的订阅数。断开其中一条约影响四分之一的订阅，
它们会自动重连。估算文件描述符及认证开销时，还要计入连接换代时新旧连接的重叠。
读取最终 Task 信息和参与的运行时过滤器信息走短观察连接。
HTTP/2 保活间隔和超时固定为各 20 秒。间隔与超时之和需要小于
`query.remote-task.max-error-duration`，坏连接才能在 coordinator 放弃查询之前断开并重连。
把该参数调到 40 秒以下时，连接失联可能来不及恢复，查询会失败。
结果读取用同一个窗口重试，读取超时后换一条连接。
断网检测结束后才开始计算无订阅时间。
同一连接的其他查询、连接 PING 和已替换订阅的迟到退出都不能刷新这次参与的活性。
连接、流和实际响应数据各自保留到退出。部署同版角色即可获得 Root 支持，放置仍核对身份、
版本和目录清单。准备线程数、Root 存储及消息设置由实际使用方管理。

部署者按峰值并发、长期订阅、连接换代、目录和存储文件的实际使用设置进程 `RLIMIT_NOFILE`。
服务不提高或预留描述符，也不再按角色核对固定启动下限。监听遇到 `EMFILE` 或 `ENFILE` 后
等待 100 ms 再尝试接受连接，关闭可以打断等待。核对进程和系统的打开文件数以及各连接的
实际寿命，释放占用后用新连接验证恢复。已失败的发起请求仍按原期限和结果处理。

## 传输模式

使用 automatic 或 pem 时，worker 的每个 `discovery.uri` 必须使用 HTTPS。先按[完整示例](cluster-tls.md)配置公告的信任来源。以下 transport 仅控制 RPC。

TLS 是可选的额外传输安全层，JWT 在三种模式下都强制存在。整个 deployment 只能选择一个
mode；系统不做 mode negotiation、h2c fallback 或 TLS 1.2 fallback。

| mode | 配置 | RPC transport | 适用边界 |
| --- | --- | --- | --- |
| `h2c` | 省略 `novarocks.internal-communication.transport` 或显式设置为 `h2c` | authenticated plaintext h2c | 仅限可信内网 |
| `automatic` | 下方 automatic 示例 | TLS 1.3 + ALPN `h2` | 需要自动派生的 server identity |
| `pem` | 下方 PEM 示例 | TLS 1.3 + ALPN `h2` | 使用 operator/企业 PKI |

### 默认：authenticated plaintext h2c

缺省 `novarocks.internal-communication.transport=h2c`。它仍拒绝没有有效 JWT 的 RPC，适合
内部可信网络的低运维部署；但它**不提供** body/query/result 的保密性、gRPC body integrity、
server cryptographic identity、监听后的 bearer-token replay 防护或主动中间人修改防护。JWT
签署 claims，而不是 protobuf body。存在被动监听者、重放风险或 active on-path attacker 时必须启用
TLS，不能通过给 plaintext RPC 补 private request MAC 来替代。

### automatic TLS

automatic mode 从同一部署域与 shared secret 派生 deployment-wide Ed25519 identity，
并为每个 role 的精确 advertised reference host 生成自己的 self-signed server leaf。
同一个 BE 的 Data 与 Control listener 共用该 TLS 材料，证书按准确 reference host 验证，
两个端口独立：

在每份 `novarocks.properties` 中配置：

```properties
novarocks.internal-communication.transport=automatic
```

不需要 operator 提供 PEM。自动证书只覆盖精确 advertised IP SAN 或 canonical DNS SAN；不要把
wildcard/unspecified advertise address 或 load-balanced service DNS 当作一个 backend identity。DNS
reference 以 lowercase ASCII A-label/punycode 比较，不能用 U-label、trailing dot 或 wildcard。

### PEM TLS

PEM mode 要求各角色指定出站信任根。worker 还指定服务端证书链和私钥。以下为 worker 示例，coordinator 配置其中的 transport 和 trust roots 两项。

```properties
novarocks.internal-communication.transport=pem
novarocks.internal-communication.tls.certificate-chain-path=/run/novarocks/tls/server-chain.pem
novarocks.internal-communication.tls.private-key-path=/run/novarocks/tls/server-key.pem
novarocks.internal-communication.tls.trust-roots-path=/run/novarocks/tls/native-roots.pem
```

TLS 相对路径以各角色的配置目录为基准。

各 worker 可用不同的服务端证书和私钥。每个角色的信任根应验证实际目标的主机名。同一 BE 的 Data 与 Control 共用 server chain/key，并要求两个 advertised
endpoint 的 reference host 相同；SAN 身份比较与端口无关，端口映射仍须分别正确。
PEM certificate CN 不必等于部署域；JWT 仍负责 deployment caller
authentication。使用受保护 mount 与正确 file permissions 是 operator 的责任。

automatic 与 PEM 都固定为 TLS 1.3 和 `h2`：无 TLS 1.2、h2c、0-RTT、session resumption、mTLS 或
client certificate；每条新连接验证 server certificate，每个 RPC 仍独立携带和验证 JWT。

## Worker 公告入口和 HTTPS 信任

可信内网的 `h2c` 部署可用 `discovery.uri=http://fe.native.example:8040` 直达主监听。RPC 使用 `automatic` 或 `pem` 时，每个入口都须为 HTTPS。比如使用 `discovery.uri=https://coordinator-gateway.example/analytics` 时，代理把 `/analytics/novarocks/v1/announce` 转发到 FE 主 HTTP 的 `/novarocks/v1/announce`。透传 `X-NovaRocks-Internal-Bearer` 和正文。代理附加转发头时，FE 可设置 `http-server.process-forwarded=IGNORE`，可信边缘同时代理 SQL 时参阅[转发条件](README.md#证书公告和转发)选择 ACCEPT。该策略作用于整个主监听。

开启内部自动 HTTPS 后，worker 使用同部署的自动信任根验证 FE。其他 HTTPS 公告使用平台信任根并校验入口主机名。为私有代理 CA 配置 worker 进程的 `SSL_CERT_FILE` 或 `SSL_CERT_DIR`，两个变量同时设置时取并集。选定显式来源后，加载器报告错误、DER 导入被拒或根集合为空均使受影响的 HTTPS 客户端准备失败。平台来源有部分错误时记录诊断并保留有效根。公告不跟随重定向，且忽略环境代理。

这两个变量影响整个 worker 进程。未来同进程的 Iceberg 或 S3 客户端若采用原生根，也可能继承同一私有 CA。RPC 的 PEM 信任根仍由各角色的 RPC 配置提供。

### 主监听如何选择证书

当 `internal-communication.https.required=true` 且省略内部密钥库和信任库时，启用自动 HTTPS 信任。四机模板的 `node.properties` 明确给出 `node.internal-address`，例如 `10-0-0-10.ip`。有显式地址时优先采用它。省略地址时采用显式 `node.internal-address-source`。两者都未指定时，自动 HTTPS 将来源缺省改为 `IP_ENCODED_AS_HOSTNAME`，其他情况通常为 `IP`。多网卡主机请核对真实选择和 `node.bind-ip`。自动 HTTPS 证书覆盖所选 IP 和对应编码名，部署环境与共享秘密共同决定信任。

| 同一个 8443 端口 | 证书和校验 |
|---|---|
| JDBC、CLI 或管理员连接 `orders-fe.example.org` | 公开 DNS 的 SNI 选择[公开 PEM](cluster-tls.md#准备公开证书)。客户端按公开 CA 和主机名校验 |
| BE 访问 `https://10.0.0.10:8443` | 原始 IP 无 SNI 时选择自动证书。节点编码名的 SNI 也选择自动证书。节点仍须携带部署 JWT |
| 显式 PEM 或外部 TLS 代理提供公告入口 | 按实际入口名校验系统根或显式配置的 CA。核名失败时修复证书或入口名，不要关闭验证 |

避免公开 DNS 与节点名称重叠。主监听 HTTP/1.1 和 RPC 是两套配置。`novarocks.internal-communication.transport=automatic` 选择的是 Data 和 Control 的传输，不能代替 `config.properties` 中的 HTTPS 配置。参见[四机部署](../deployment/linux-cluster.md#交付凭据和角色目录)。

## 安装、迁移与轮换

在维护窗口内为整组 FE 和 BE 部署一致的身份材料与传输模式。

1. 选定 `node.environment`，生成部署独享的 shared secret，并安全分发给每台 FE/BE。
2. 更新所有角色目录。可信网络可使用 `h2c`，需要 TLS 时整组选择 `automatic` 或 `pem`。
3. 为每个 BE 配置独立 Control bind port，核对 Data/Control advertised host 相同、端口不同，
   两条 NAT 映射和防火墙路径均可达。若使用 TLS，所有 FE/BE peer endpoint 都必须采用精确
   IP/DNS reference；automatic 必须能生成该 SAN，PEM 的 explicit roots 必须验证它。
4. 停止所有 FE/BE 角色进程，替换配置和受保护的 secret/PEM material，然后启动全部 BE，最后启动 FE。
5. 可在启动前运行 `bin/launcher run --etc-dir DIR --print-config --format json`，核对角色的 `node.environment`、传输模式和脱敏后的共享秘密行。启动后通过 FE 主 HTTP 端口携带 `X-Trino-User` 访问 `GET /novarocks/v1/workers`，检查 `identity_verified`、`eligible`，再执行分布式查询。

secret、环境名、transport mode 或 PEM material 的变更都是 **restart-only**。当前版本没有
secret/certificate hot reload、old/new secret overlap、rolling upgrade 或 per-node transport revocation。轮换时
必须在维护窗口停止全部 FE/BE、把新材料同时部署、再 homogeneous restart；如果任一旧 role 仍在运行，连接会
按 JWT authentication 或 TLS handshake fail-close。不能通过暂时移除 trust、切换到另一个 mode 或接受旧 secret
来“平滑”轮换。

## 运维排障

| 症状 | 检查与处理 |
| --- | --- |
| startup 在 bind 前拒绝 RPC trust | 核对 `node.environment` 和共享材料的配置来源、格式与可用性。 |
| all-in-one preflight mismatch | FE/BE 的部署域、展开后的 secret bytes 和 transport mode 必须一致；修复两份 config 后整体重启。 |
| `Unauthenticated` RPC | 检查所有 role 是否使用同一 deployment secret、时钟是否合理、没有重复/格式错误 authorization metadata；不要以 subject 做 membership 或 authorization 判断。 |
| automatic TLS handshake failure | 检查 advertise/peer endpoint 不是 wildcard，IP/DNS reference 与 automatic SAN 精确匹配，且所有 role 都为 `automatic`。 |
| PEM TLS handshake failure | 检查 cert/key match、chain、显式 roots、serverAuth EKU、有效期与 exact IP/DNS SAN；不要依赖系统 roots 或 CN fallback。 |
| Data 可达而 Heartbeat／Control 失败 | 检查 `novarocks.internal-communication.control-port`、可选 advertised Control port 和独立 NAT／防火墙路径；不要把 Control 拨号改回 Data。 |
| 接受连接时出现 `EMFILE` 或 `ENFILE` | 分别检查进程和系统的打开文件数，区分长流、换代重叠和泄漏。释放描述符后验证新连接。 |
| 想立即拒绝已移除/泄露的节点 | Backend drain/终止只改变 future admission。轮换 deployment secret 并 homogeneous restart 才是当前完整 transport-trust revoke。 |

内部 JWT 和 TLS 作用于 gRPC。FE SQL 采用主监听的客户端认证配置。见[分布式部署](../configuration/roles.md)。
