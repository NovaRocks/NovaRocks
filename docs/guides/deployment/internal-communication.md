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

本指南说明 NovaRocks 内部通信的认证和传输配置。它适用于所有 deployable `fe` 与 `be`
进程，以及 all-in-one 中的两份正常 role config。设计裁决见
[ADR-0110](../../adr/ADR-0110-native-trust-authenticated-plaintext-and-optional-tls.md)。

## 内部通信的必需配置

所有 FE→BE、BE→BE、BE→FE RPC 都要求 deployment JWT。同一部署的角色通过
`node.properties` 声明相同环境，例如 `node.environment=analytics_prod`。在每份
`config.properties` 中配置共享材料。

```properties
internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}
```

环境名使用 `[a-z0-9][_a-z0-9]*`。NovaRocks 对带版本前缀的完整环境名做 SHA-256，
以 `env1.` 和小写无填充 Base32 形成 部署域。该域供 JWT、密钥派生和成员描述符使用。
原始环境名保留在 FE 的节点信息中。FE SQLite 的 `novarocks.state-store.cluster-id`
单独标识本地库。

每个部署使用密码学随机数生成至少 32 字节随机材料，并安全分发给各角色。

```bash
openssl rand -base64 32
```

配置解析和引用展开后的完整 UTF-8 原样进入密钥派生。配置值须至少 32 字节，
预检拒绝缺失或无效的输入。JWT 诊断的 subject 为角色名 `fe` 或 `be`。

JWT 只证明 caller 知道该 deployment secret。它不是 SQL authorization、backend membership、
topology generation、query identity 或 protobuf message MAC；终止或移除一个 Backend 也不会撤销已泄露的
deployment secret。

## BE Data／Control 的准确入口

每个 BE 显式配置两个独立 RPC listener：Data 使用 `novarocks.internal-communication.port`，Control
必须配置非零 `novarocks.internal-communication.control-port`，并与 Data、management HTTP 端口不同。
两者使用同一 `node.internal-address` 的准确 IP/DNS reference host；Data 的外部端口
由 `novarocks.internal-communication.advertise-port` 指定，Control 的外部端口可由
`novarocks.internal-communication.advertise-control-port` 单独指定，未写时使用显式的 Control bind 端口。
Control 不从 Data 端口猜测，也不会在不可达时降级为 Data。

`ApplyTaskControlOperations`、`Heartbeat` 只在 BE Control endpoint 接受；task
submission、status/result、普通 split/domain updates、catalog prune、peer exchange/runtime-filter
使用 BE Data endpoint。每个 RPC 都先认证，再按唯一 method manifest 检查
endpoint domain；错误域在 body decode 与 handler 调用前拒绝。BE announce 仍发往
`novarocks.internal-communication.frontend-endpoint` 指定的 FE 原有 RPC listener，其 manifest domain 是
`FrontendMembership`，不是 BE Control。

BE announce 的不可变 descriptor 包含 process identity、Data endpoint、mandatory
Control endpoint 和其余兼容性事实。FE 冻结该 descriptor，并拨其中准确 Control endpoint
做 heartbeat；完整 descriptor 与 announce 一致才允许新调度。TLS/JWT 认证不能替代
这个精确身份检查，也不能令同一 process 的漂移 endpoint 合法。

若使用 NAT、防火墙或端口映射，必须分别开放并映射准确 Data 和 Control 端口；BE→BE
exchange/runtime-filter 需要 Data，FE→BE heartbeat/lifecycle control 需要 Control。
FE 的 announce/report 端口保持原有配置。不能只开放 Data 后把 Control 转发回同一
Data listener。

BE 两条 listener/runtime 独立，acquisition 资格分别为 Data 32、Control 8，同类
accepted/dial 路径共用计数，两个类别不互借。绝对 2 秒握手期限包含 TLS、preface、
peer 初始 SETTINGS 的校验/应用以及初始 SETTINGS/ACK 的实际 flush；完成后清除握手
期限，正常应用 stream 不沿用它。握手失败或取消等待实际 owner 退出再归还位置。
这使 Data 半开握手满位不会占用 Control 位置；不表示完整进程资源图已经隔离。

启动前只查询 `getrlimit(RLIMIT_NOFILE)`，要求 BE soft limit 至少 1024、FE 至少 2048；
不自动 `setrlimit`，也不预留 FD。BE 的 RPC 描述符预算包括 518 Data + 20 Control + 2 listeners +
2 refusal transients = 542，留下 482 的基线算术余量，不代表 Connector、普通文件或其他
使用者已有预留。这些入口与 trust 规则不宣称完整 bounded-root/V1 支持。

## 传输模式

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

automatic mode 从同一 部署域与 shared secret 派生 deployment-wide Ed25519 identity，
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

PEM mode 使用 operator 显式提供的 server chain、private key 与 outbound trust roots。三个 path
都必须存在；没有 system-root fallback、inline PEM、combined-file guessing、hot reload 或 password
prompt：

```properties
novarocks.internal-communication.transport=pem
novarocks.internal-communication.tls.certificate-chain-path=/run/novarocks/tls/server-chain.pem
novarocks.internal-communication.tls.private-key-path=/run/novarocks/tls/server-key.pem
novarocks.internal-communication.tls.trust-roots-path=/run/novarocks/tls/native-roots.pem
```

TLS 相对路径以各角色的配置目录为基准。

每个 role 可有不同 server leaf/key，但各 role 的 roots 必须让对端的 exact reference-host
SAN 通过验证。同一 BE 的 Data 与 Control 共用 server chain/key，并要求两个 advertised
endpoint 的 reference host 相同；SAN 身份比较与端口无关，端口映射仍须分别正确。
PEM certificate CN 不必等于 部署域；JWT 仍负责 deployment caller
authentication。使用受保护 mount 与正确 file permissions 是 operator 的责任。

automatic 与 PEM 都固定为 TLS 1.3 和 `h2`：无 TLS 1.2、h2c、0-RTT、session resumption、mTLS 或
client certificate；每条新连接验证 server certificate，每个 RPC 仍独立携带和验证 JWT。

## 安装、迁移与轮换 runbook

首次为一个已有 deployment 启用 NWT-3 时，不能逐节点混用旧的无认证模式与内部通信认证：新配置在
启动前必须已经存在于所有 role。推荐维护窗口流程：

1. 选定 `node.environment`，生成部署独享的 shared secret，并安全分发给每台 FE/BE。
2. 更新所有角色目录。可信网络可使用 `h2c`，需要 TLS 时整组选择 `automatic` 或 `pem`。
3. 为每个 BE 配置独立 Control bind port，核对 Data/Control advertised host 相同、端口不同，
   两条 NAT 映射和防火墙路径均可达。若使用 TLS，所有 FE/BE peer endpoint 都必须采用精确
   IP/DNS reference；automatic 必须能生成该 SAN，PEM 的 explicit roots 必须验证它。
4. 停止所有 FE/BE 角色进程，替换配置和受保护的 secret/PEM material，然后启动全部 BE，最后启动 FE。
5. 检查每个 role 的 `rpc_trust_ready` startup log（可出现 deployment id、transport mode，绝不能
   出现 secret 或 token），通过 FE 主 HTTP 端口携带 `X-Trino-User` 访问 `GET /v1/frontend/backends`，核对 `identity_verified`、`eligible`，再执行一条真实分布式查询。

secret、环境名、transport mode 或 PEM material 的变更都是 **restart-only**。当前版本没有
secret/certificate hot reload、old/new secret overlap、rolling upgrade 或 per-node transport revocation。轮换时
必须在维护窗口停止全部 FE/BE、把新材料同时部署、再 homogeneous restart；如果任一旧 role 仍在运行，连接会
按 JWT authentication 或 TLS handshake fail-close。不能通过暂时移除 trust、切换到另一个 mode 或接受旧 secret
来“平滑”轮换。

## 运维排障

| 症状 | 检查与处理 |
| --- | --- |
| startup 在 bind 前拒绝 RPC trust | 核对 `node.environment` 和共享材料的配置来源、格式与可用性。 |
| all-in-one preflight mismatch | FE/BE 的 部署域、展开后的 secret bytes 和 transport mode 必须一致；修复两份 config 后整体重启。 |
| `Unauthenticated` RPC | 检查所有 role 是否使用同一 deployment secret、时钟是否合理、没有重复/格式错误 authorization metadata；不要以 subject 做 membership 或 authorization 判断。 |
| automatic TLS handshake failure | 检查 advertise/peer endpoint 不是 wildcard，IP/DNS reference 与 automatic SAN 精确匹配，且所有 role 都为 `automatic`。 |
| PEM TLS handshake failure | 检查 cert/key match、chain、显式 roots、serverAuth EKU、有效期与 exact IP/DNS SAN；不要依赖系统 roots 或 CN fallback。 |
| Data 可达而 Heartbeat／Control 失败 | 检查 `novarocks.internal-communication.control-port`、可选 advertised Control port 和独立 NAT／防火墙路径；不要把 Control 拨号改回 Data。 |
| 启动拒绝 RPC 文件描述符基线 | 在启动环境配置 BE soft FD limit ≥1024、FE ≥2048；查询不会提高或预留限制。 |
| 想立即拒绝已移除/泄露的节点 | Backend drain/终止只改变 future admission。轮换 deployment secret 并 homogeneous restart 才是当前完整 transport-trust revoke。 |

NWT-3 只保护 GRPC surface。FE 本机 SQL 和主 HTTP 各自执行部署入口的访问策略。见[分布式部署](distributed.md)。
