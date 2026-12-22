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

# 节点、发现与内部通信配置

[按完整键名查找](keys.md) · [配置预检](roles.md) · [配置总览](README.md)

先按[分布式部署](roles.md)准备完整目录。下列单项示例用于查阅，不能直接拼成一套配置。文本默认值来自角色声明，取决于本机的地址和路径以角色预检为准。变更后重启相关角色，检查监听、公告与实际参与查询的节点。`node.id` 的完整[示例](lookup.md#nodeid)单列。

## 节点身份和发现

每个进程一个角色目录，单独预检。相同环境名和共享材料是内部通信的前提，节点 ID、数据目录、监听地址和端口则按实例区分。启动后查看就绪行和 [FE 成员清单](../administration/cluster.md)。

### `coordinator`

<!-- doc:config config.properties -->

true 选择 coordinator，false 选择 worker。核对部署期望角色和启动日志，给 worker 填反会改变服务职责。

`config.properties` · FE、BE · 布尔 · 默认值为 `true`。示例为 `coordinator=false`。

### `node.data-dir`

<!-- doc:config node.properties -->

本实例数据根，影响运行文件和相对路径。核对所属用户和写权限，避免两个进程复用同一路径。

`node.properties` · FE、BE · 非空目录路径 · 省略时按启动目录和启动器规则解析。示例为 `node.data-dir=/var/lib/novarocks/worker1`。

### `node.environment`

<!-- doc:config node.properties -->

所有角色使用相同环境名。核对启动行中的 environment，跨环境不能混入一个集群。

`node.properties` · FE、BE · 非空环境名 · 选用此模式时必填。示例为 `node.environment=analytics_prod`。

### `node.bind-ip`

<!-- doc:config node.properties -->

主监听绑定地址。回环示例只供同机访问。通配绑定与公告地址要分开检查，地址不属于当前主机可能绑定失败。

`node.properties` · FE、BE · 本机可绑定 IP · 省略时按角色绑定规则选取。示例为 `node.bind-ip=127.0.0.1`。

### `node.internal-address`

<!-- doc:config node.properties -->

内部通信使用的本机地址。对端要能解析和连接，TLS 模式同时核对证书身份。

`node.properties` · FE、BE · 可解析的地址或主机名 · 缺省时由地址来源推导。示例为 `node.internal-address=worker1.example`。

### `node.ip`

<!-- doc:config config.properties | node.properties -->

[`node.internal-address`](#nodeinternal-address) 的别名。两个拼写只能选一个。

### `node.internal-address-source`

<!-- doc:config node.properties -->

未直接指定地址时的自动选择方式。重启后核对最终公告地址，主机名或 DNS 配置会影响结果。

`node.properties` · FE、BE · IP、HOSTNAME、FQDN 或 IP_ENCODED_AS_HOSTNAME · 默认值为 `IP`。示例为 `node.internal-address-source=IP`。

### `node.prefer-ipv6-address`

<!-- doc:config node.properties -->

在自动选择时影响地址族偏好。双栈环境要检查对端的路由和实际选中地址。

`node.properties` · FE、BE · 布尔 · 省略时按本机地址选择规则处理。示例为 `node.prefer-ipv6-address=false`。

### `discovery.uri`

<!-- doc:config config.properties -->

worker 向 FE 的主监听公告 Control 地址。若能连接却没有获得执行资格，核对声明地址、认证、反向连接与目录。

`config.properties` · FE、BE · 逗号分隔的 HTTP(S) URI · BE 必填，FE 可省略。示例为 `discovery.uri=http://fe.example:8080`。

### `novarocks.cluster.heartbeat-interval-ms`

<!-- doc:config novarocks.properties -->

FE 检查后端心跳的周期。观察工作节点的状态更新时间。公告过期有独立判定。

`novarocks.properties` · FE · 正整数毫秒 · 默认值为 `1000`。示例为 `novarocks.cluster.heartbeat-interval-ms=1000`。

### `novarocks.cluster.heartbeat-timeout-retries`

<!-- doc:config novarocks.properties -->

FE 心跳超时的重试次数。持续失败先查对端进程与 Control 网络，调高不能恢复失联节点。

`novarocks.properties` · FE · 正整数，次 · 默认值为 `3`。示例为 `novarocks.cluster.heartbeat-timeout-retries=3`。

## 目录来源

公开目录和 NovaRocks 专用扩展用同名文件。先查最终采用的目录路径，再在每个角色检查实际选中的清单。参见[静态和开发目录](catalogs.md)。

### `catalog.config-dir`

<!-- doc:config config.properties -->

公共目录定义的搜索位置。默认布局对应角色目录的 catalog 子目录。预检时核对解析后的实际路径，避免相对路径指向错误工作目录。

`config.properties` · FE、BE · 非空目录路径 · 默认值为 `etc/catalog`。示例为 `catalog.config-dir=etc/catalog`。

### `plugin.config-dir`

<!-- doc:config config.properties -->

[`catalog.config-dir`](#catalogconfig-dir) 的别名。两个拼写只能选一个。

### `catalog.disabled-catalogs`

<!-- doc:config config.properties -->

跳过指定公共目录。修改后比较 SHOW CATALOGS 与各 BE 的清单，注意大小写与文件名。

`config.properties` · FE、BE · 目录名列表 · 默认值为 `空列表`。示例为 `catalog.disabled-catalogs=archive,test`。

### `novarocks.catalog.skip-catalogs`

<!-- doc:config novarocks.properties -->

按列出的字面目录名称跳过加载。格式不同于逗号分隔列表，JSON 错误会使预检失败。

`novarocks.properties` · FE、BE · 字符串 JSON 数组 · 默认值为 `[]`。示例为 `novarocks.catalog.skip-catalogs=["archive"]`。

### `catalog.management`

<!-- doc:config config.properties -->

静态角色从部署文件准备目录。动态模式限开发条件，需各角色一致。先检查构建与目录来源。

`config.properties` · FE、BE · static 或 dynamic · 默认值为 `static`。示例为 `catalog.management=static`。

### `catalog.store`

<!-- doc:config config.properties -->

仅供开发 FE 动态目录模式使用，显式选择。重启会丢失进程内定义，不能据此恢复目录或替代静态部署。

`config.properties` · FE · 仅 memory · 动态模式下指定。示例为 `catalog.store=memory`。

## BE 监听、公告与传输

客户端主监听与 gRPC 分开配置。Control 和 Data 分别核对本地监听、公告地址和网络映射。两端采用同一传输模式。TLS 配套示例见[内部通信](../security/internal-communication.md)。

### `novarocks.internal-communication.bind-ip`

<!-- doc:config novarocks.properties -->

绑定 BE 的 RPC 监听。回环地址只适合同机演示。远端访问前核对进程实际监听的网卡。

`novarocks.properties` · BE · 本机 IP 地址 · 省略时按 worker 的绑定规则解析。示例为 `novarocks.internal-communication.bind-ip=127.0.0.1`。

### `novarocks.internal-communication.control-port`

<!-- doc:config novarocks.properties -->

BE Control 端口。与 Data 端口和主监听分开，冲突时先查同机其他实例。

`novarocks.properties` · BE · 端口 1 至 65535 · 默认值为 `9081`。示例为 `novarocks.internal-communication.control-port=9081`。

### `novarocks.internal-communication.port`

<!-- doc:config novarocks.properties -->

BE Data 端口。就绪后还应核对 FE、其他 BE 到数据面的连接。

`novarocks.properties` · BE · 端口 1 至 65535 · 默认值为 `9080`。示例为 `novarocks.internal-communication.port=9080`。

### `novarocks.internal-communication.advertise-control-port`

<!-- doc:config novarocks.properties -->

向外公告的 Control 端口。有端口映射时对照实际转发规则，不能填成 FE HTTP 端口。

`novarocks.properties` · BE · 端口 1 至 65535 · 缺省时取 Control 监听端口。示例为 `novarocks.internal-communication.advertise-control-port=19081`。

### `novarocks.internal-communication.advertise-port`

<!-- doc:config novarocks.properties -->

向外公告的 Data 端口。控制面正常但数据传输失败时检查这一路映射。

`novarocks.properties` · BE · 端口 1 至 65535 · 缺省时取 Data 监听端口。示例为 `novarocks.internal-communication.advertise-port=19080`。

### `internal-communication.shared-secret`

<!-- doc:config config.properties -->

部署内各角色使用相同的可信来源。缺失变量会使预检失败，角色间值不同会使内部认证失败。

`config.properties` · FE、BE · 角色本地的非空共享材料 · 选用此模式时必填。示例为 `internal-communication.shared-secret=${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}`。

### `internal-communication.https.required`

<!-- doc:config config.properties -->

要求内部通信使用 HTTPS 时，核对主监听、discovery.uri 的协议与传输方案。仅开启客户端 HTTPS 不会替代 RPC 配置。

`config.properties` · FE、BE · 布尔 · 默认值为 `false`。示例为 `internal-communication.https.required=true`。

### `novarocks.internal-communication.transport`

<!-- doc:config novarocks.properties -->

分别为明文、自动 TLS 和自备证书 TLS。模式不一致时不能依赖降级，检查握手和角色公告。

`novarocks.properties` · FE、BE · h2c、automatic 或 pem · 默认值为 `h2c`。示例为 `novarocks.internal-communication.transport=automatic`。

### `novarocks.internal-communication.tls.certificate-chain-path`

<!-- doc:config novarocks.properties -->

BE 服务端证书链。检查公告主机的 SAN、链和有效期。

`novarocks.properties` · BE · 可读 PEM 文件路径 · pem 模式下必填。示例为 `novarocks.internal-communication.tls.certificate-chain-path=/etc/novarocks/tls/worker-chain.pem`。

### `novarocks.internal-communication.tls.private-key-path`

<!-- doc:config novarocks.properties -->

BE 证书配套私钥。限制文件读取权限，启动前验证密钥与证书匹配。

`novarocks.properties` · BE · 可读 PEM 私钥路径 · pem 模式下必填。示例为 `novarocks.internal-communication.tls.private-key-path=/etc/novarocks/tls/worker-key.pem`。

### `novarocks.internal-communication.tls.trust-roots-path`

<!-- doc:config novarocks.properties -->

各角色 RPC 客户端使用的信任根。握手失败时检查颁发者和部署版本。

`novarocks.properties` · FE、BE · 可读 PEM 信任根路径 · pem 模式下必填。示例为 `novarocks.internal-communication.tls.trust-roots-path=/etc/novarocks/tls/roots.pem`。

## 公开字段的来源声明

例如节点文件中把 `node.environment` 的整个值写为 `${ENV:CLUSTER_ENV}`，在 novarocks.properties 中另行声明 `novarocks.public-source.node.environment=env:CLUSTER_ENV`。这里授权的是准确引用来源，名称与值要逐一对应，不能用私有材料、拼接表达式或其他字段的来源代替。字面配置不需要这组声明。

### `novarocks.public-source.http-server.http.port`

<!-- doc:config novarocks.properties -->

允许 `http-server.http.port` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · FE、BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.http-server.http.port=env:HTTP_PORT`。

### `novarocks.public-source.http-server.https.port`

<!-- doc:config novarocks.properties -->

允许 `http-server.https.port` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · FE、BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.http-server.https.port=env:HTTPS_PORT`。

### `novarocks.public-source.node.bind-ip`

<!-- doc:config novarocks.properties -->

允许 `node.bind-ip` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · FE、BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.node.bind-ip=env:BIND_ADDRESS`。

### `novarocks.public-source.node.environment`

<!-- doc:config novarocks.properties -->

允许 `node.environment` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · FE、BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.node.environment=env:CLUSTER_ENV`。

### `novarocks.public-source.node.id`

<!-- doc:config novarocks.properties -->

允许 `node.id` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · FE、BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.node.id=env:NODE_ID`。

### `novarocks.public-source.node.internal-address`

<!-- doc:config novarocks.properties -->

允许 `node.internal-address` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · FE、BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.node.internal-address=env:INTERNAL_ADDRESS`。

### `novarocks.public-source.novarocks.internal-communication.bind-ip`

<!-- doc:config novarocks.properties -->

允许 `novarocks.internal-communication.bind-ip` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.novarocks.internal-communication.bind-ip=env:RPC_BIND_IP`。

### `novarocks.public-source.novarocks.internal-communication.control-port`

<!-- doc:config novarocks.properties -->

允许 `novarocks.internal-communication.control-port` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.novarocks.internal-communication.control-port=env:RPC_CONTROL_PORT`。

### `novarocks.public-source.novarocks.internal-communication.port`

<!-- doc:config novarocks.properties -->

允许 `novarocks.internal-communication.port` 从指定环境引用取得公开值。预检时同时核对原字段、引用名称和解析后的类型。

`novarocks.properties` · BE · 整值引用来源 · 缺省时不授权引用。示例为 `novarocks.public-source.novarocks.internal-communication.port=env:RPC_DATA_PORT`。
