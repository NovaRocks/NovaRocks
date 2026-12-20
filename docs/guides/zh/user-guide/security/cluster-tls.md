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

# 在同一台主机上核对内部 TLS 和成员恢复

[内部通信参数](internal-communication.md) · [身份与权限](access.md) · [集群操作](../administration/cluster.md)

## 两段连接分别配置

BE 首先经主监听向 FE 公告。随后 FE 连接公告给出的 Control 地址核验节点，查询还要访问 Data 地址。自动 RPC 证书和 HTTPS 公告的证书分别配置。切换 RPC 为 `automatic` 或 `pem` 后，继续使用 HTTP 公告会在 BE 启动前被拒绝。

从[扩至三个 BE](../deployment/README.md#扩至三个-be)的四份目录开始。只在回环地址保留 HTTP 自报用于本次检查。记录原配置和密钥版本，停下全部进程。每份 `node.properties` 保留相同环境、不同节点 ID，内部地址和绑定地址均为 `127.0.0.1`。所有进程继承同一份已设置的部署密钥，不要在每次启动前重新生成。

在每份 `config.properties` 修改已有键或补充缺项。以下为 FE，对三个 BE 只把各自的 HTTPS 监听端口改为 18441、18442、18443。保留原有 HTTP 和独立 RPC 端口。每份配置的 `discovery.uri` 都指向 FE。

```properties
http-server.https.enabled=true
http-server.https.port=18440
internal-communication.https.required=true
http-server.authentication.allow-insecure-over-http=true
discovery.uri=https://127.0.0.1:18440
```

每份 `novarocks.properties` 另加一项，保留已有端口设置。

```properties
novarocks.internal-communication.transport=automatic
```

启动后观察各进程的 `NOVAROCKS_READY` 行，按[成员检查](../administration/cluster.md)核对三个不同的进程都已验证且合格。只为 FE 配置自动 HTTPS，BE 没有对应的自动信任根时，即使都打印 READY 也可能没有合格节点。自动证书适用于同部署内部连接。对外客户端使用可校验的公开名称和证书，不要关闭证书验证。

## 比较相同现象背后的原因

以下只在可丢弃的独立部署操作，先保留其他节点的正确材料。用[存储检查](../storage/verify.md#一次独立检查)创建专用表，完成三行写入，暂缓清理。先核对有序行。没有数据湖时只能检查成员和无表查询，无法验收文件权限。

1. 正常停下 BE3。等 FE 中合格节点降至两个，记录原进程 ID。其余节点和表必须仍可用。
2. 只在启动 BE3 的临时子进程环境中替换成另一份等长随机材料，保持其他参数不变。观察该进程的公告日志和 FE 成员资格。勿导出原值或 JWT。
3. 停止错误配置的进程，使用原部署环境重启同一 BE。等合格数恢复为三，检查该 BE 的新进程 ID 和另外两个未变化的 ID，再查相同行并执行表清理。一次查询可能只分配给部分节点，需分别核对资格和查询结果。

| 部署与观测 | 可以确认什么 | 接下来查什么 |
|---|---|---|
| 默认 HTTP 公告、h2c，错误材料时返回 `401 Unauthorized` | FE 已回 HTTP 拒绝 | 部署环境、密钥版本、节点时钟 |
| 上述自动 TLS，错误材料时显示 `HTTP transport failed` | 没有成功的公告响应。单凭这条日志无法确定 TLS 失败原因 | 先核对 FE 地址、证书名称和信任来源，再查共享材料。不要把它记录为已收到 401 |
| 公告可达但身份一直未验证 | 尚无合格的 Control 核验 | Control 端口、主机名、部署身份和版本。仅 Data 可达不足以放置任务 |
| 已合格却读表失败 | 还需要目录一致性和实际读权限 | 分别核查 Catalog、Data 地址和[外部服务拒绝](../storage/verify.md#从首个失败点继续) |

## 企业证书与回退

使用[PEM RPC](internal-communication.md#pem-tls)时，所有角色指定 RPC 出站信任根，BE 安装与公布地址匹配的服务端证书链和私钥。另行配置主监听 HTTPS。BE 访问使用公开 PEM 的 FE 时，公告客户端应有合适的原生信任根，检查进程的 `SSL_CERT_FILE`、`SSL_CERT_DIR` 或平台信任库。仅修改 RPC 的根文件不能配置这个客户端。证书链、有效期、用途和精确 SAN 要逐项核实。

按[安装迁移与轮换](internal-communication.md#安装迁移与轮换)整组变更。公开主监听的 PEM 刷新周期不代表 RPC 可以热换证。任一角色校验失败时停止切流，回到整套已验证且仍受信的配置和材料。若材料已经泄露，不再启用旧值，应换发后再恢复服务。自动模式与普通 HTTP 的成员演练可在本机复现，企业 CA、外部代理和真实存储授权须在目标环境独立验收。
