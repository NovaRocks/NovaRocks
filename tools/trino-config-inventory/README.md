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

# Trino 484 配置清单

Server 直接读取版本化的 `trino_484_keys.json`。常规构建、测试和配置准备无需 Trino、Docker 或网络。清单只记录上游事实，NovaRocks 的解释策略由配置声明提供。

## 固定输入

- Trino `484` 对应 `e2d50bb733e193607c44be84ad80ce2430ba1d01`，本地 Git checkout 必须拥有该对象和标签。
- 使用本地 Trino 484 发行镜像的 ID 或 digest。工具核对 JDK 25、Trino、Airlift 451、Launcher 321 和 units 1.13，并把实际镜像引用、平台、命令、退出和容器收束保存在尝试目录。
- Python 3.9+、Docker 和 Git。探针只用合成配置。容器禁用网络，挂载输入只读，且不拉取镜像。

## 清单边界

`manifest.json` 声明按源码核对的绑定类、前缀、Guice 注解和适用选项。直接建立的 Bootstrap 配置通过发行包字节码核对。Launcher 消费的 `node.data-dir`、静态 catalog 的 `connector.name`、由具体插件 loader 消费的键和文件分别带上游锚点。静态 catalog 目录、禁用列表以及日志级别域各自保留读取规则。插件默认路径以其原 loader 解释，相对路径不从 Launcher 的 `--etc-dir` 推断。

`profiles.json` 是独立观察输入。它只包含角色、上游选项和使用真实模块所需的合成属性。Server 使用发行版 Server 的 `getAdditionalModules()`，Iceberg 由生产类加载器运行实际 `createConnector`。两个观察模块只注册 Airlift binding listener，它报告实际的 Guice key、类和完整前缀。配置哨兵令 Bootstrap 在校验后退出。观察在注册期发生，不依赖应用成功启动。

已核对的 Server profile 包含 coordinator 和 worker 的静态、动态 catalog 装配，以及双协议 PASSWORD、Web UI 表单认证和固定用户认证的对照。固定用户 profile 的 SQL 方法为 INSECURE，显式选择 FIXED 并给出合成的 `web-ui.user`。PASSWORD profile 启用 HTTPS 以观察 Airlift HttpsConfig 的绑定，合成路径仅用于到达配置哨兵，不作为证书或握手通过的证据。Iceberg profile 覆盖 REST/NONE、REST/OAUTH2 和 HMS，分别核对两种角色及 S3 开关的绑定。`manifest.json` 的 scope 用 `null` 选择未设置该选项的 profile。OAuth2 的三个 coordinator 样本覆盖静态端点、发现和开启刷新。关闭 UI 时保留 `WebUiConfig`，不装配 UI 认证。启用 UI 时按实际方法核对表单或固定用户配置。SQL 仅用 OAuth2 且未指定 UI 类型时不会加载表单配置。每个 profile 的完整性只适用于该输入及其实际启用的模块。其它 Trino 模块组合需要自己的参考装配。`node` 域收录该文件的节点配置和 Launcher 直读项。Launcher 还会把节点条目传给 JVM 系统属性层，这不将所有 JVM 参数列为 NovaRocks 的节点配置键。

键的身份包含域、绑定类、完整前缀、Guice key、拼写和正式名。正式名、旧名、独立旧 setter、废弃以及敏感标记来自实际发行包的 Airlift 元数据。Iceberg 的元数据在同一生产插件类加载器内读取。清单保留同一拼写在多个配置类中的来源，以及同一旧名映射到多个正式名的关系。只有有独立源码依据的参考缺省会写入清单。其他缺省由对应声明或领域 owner 提供，不能用探针 JVM 的派生值填充。

## 复现与核对

把下面的路径和镜像 ID 改为已核对的本地输入。尝试目录在仓库外独占建立。

```bash
cfg_source=/path/to/trino
cfg_image=sha256:...
cfg_attempt=/path/to/exclusive/attempt
cfg_tool=tools/trino-config-inventory/inventory.py

python3 "$cfg_tool" capture-profiles --source "$cfg_source" --image "$cfg_image" --output "$cfg_attempt/registered"
python3 "$cfg_tool" verify-coverage --source "$cfg_source" --observed "$cfg_attempt/registered" \
  --verify-missing-group --output "$cfg_attempt/coverage"

python3 "$cfg_tool" generate --source "$cfg_source" --image "$cfg_image" --output "$cfg_attempt/trino-484-a.json"
python3 "$cfg_tool" generate --source "$cfg_source" --image "$cfg_image" --output "$cfg_attempt/trino-484-b.json"
cmp "$cfg_attempt/trino-484-a.json" "$cfg_attempt/trino-484-b.json"
cmp "$cfg_attempt/trino-484-a.json" novarocks/server/process/src/deployment_config/trino_484_keys.json

python3 "$cfg_tool" verify-bindings --source "$cfg_source" --image "$cfg_image" --output "$cfg_attempt/binding-differences"
python3 "$cfg_tool" verify-readers --image "$cfg_image" --output "$cfg_attempt/readers"
```

`generate` 独立观察实际绑定，并在相邻的 `.evidence` 目录保留执行和差异记录。它可以生成标为未完整的数据，用于分析未核实的域。`verify-coverage` 在声明与观察不一致时失败，输出缺少和多出的完整身份。`--verify-missing-group` 从独立清单的副本移除整组 `worker-info`，复用同一次实际观察，核对有该组的 coordinator profile 全部失去完整资格。它也验证把该组错误加入 worker 会产生多项差异。用 `generate --observed` 可对同一次捕获重生成原清单和缺组副本。

Launcher 差分核对 coordinator/worker 的 `catalog.store`、S3 开关下的 `s3.region`、REST/NONE 与 REST/OAUTH2 的 token 键，以及默认 HMS 和 REST 对 `hive.metastore.uri` 的处理。12 次配置校验退出均保留原始错误。双读取器探针将相同字节分别交给 Airlift `ConfigurationLoader` 和 Launcher 321，从 JVM 系统属性观察节点值，并独立确认 Launcher 实际以该节点值选择数据目录。材料保留输入字节、配置、镜像身份、日志与每个容器的退出及清理状态。

## 会话属性

用同一个固定镜像生成 `trino_484_session_reference.json`。探针从原版 Server 实际装配的 `SessionPropertyManager` 读取名称、公开 SQL 类型、hidden、枚举域与验证结果。系统 profile 分别在关闭与开启 spooling 时采集。Iceberg profile 启动真实静态 Connector，按实际 catalog handle 读取该实例安装的属性。样本使用 `SessionPropertyManager` 的实际校验入口；输出同时保存 spooling 改变的基础属性值域。

```bash
python3 "$cfg_tool" capture-sessions --source "$cfg_source" --image "$cfg_image" \
  --output "$cfg_attempt/trino_484_session_reference.json"
cmp "$cfg_attempt/trino_484_session_reference.json" \
  tools/trino-config-inventory/trino_484_session_reference.json
```

NovaRocks 的类型、规则和处置由 Query Application 声明。其对账测试比较上游安装结果和取值样本。CFG-3e 对毫秒期限和 JSON 字符串数组执行产品输入约束。Trino 参考值和安装条件不会成为 NovaRocks 的部署缺省。

### LDAP 与 JWT 注册范围

两个角色各自观察 PASSWORD/ldap、JWT 文件和 HTTPS JWKS。LDAP 的 Server 绑定与 PASSWORD/file 一致，插件内部键由 Trino 484 的 LdapClientConfig、LdapAuthenticatorConfig 和本地解析测试核对。两种 JWT 输入都注册 JwtAuthenticatorConfig。仅远程来源额外注册带 ForJwt 注解的 jwk 客户端，NovaRocks 拒绝该客户端的独立参数。

## Hive 的独立参考资料

先供给本机平台的 `image:trino`，将 `cfg_source` 指向已含 484 标签的 Trino Git 仓库，`cfg_attempt` 指向新建的独占目录。在改动 Hive 配置来源、会话元数据、观察器或参照版本时重新采集。

```bash
for run in a b; do
  python3 tools/trino-config-inventory/inventory.py capture-hive \
    --source "$cfg_source" --image novarocks/fixture-trino:484 \
    --output "$cfg_attempt/hive-$run.json"
done
cmp "$cfg_attempt/hive-a.json" "$cfg_attempt/hive-b.json"
cmp "$cfg_attempt/hive-a.json" tools/trino-config-inventory/hive/trino_484_reference.json
```

`hive/` 按上游源码独立列出 Thrift HMS、默认安全配置、文件授权和可选原生 S3 的绑定。原有八组输入覆盖角色、S3 开关和具名目录。另两组仅在各角色启用文件模式，核对三项规则配置的适用范围。静态目录先消费 `connector.name`，插件工厂只收到其余属性。原版 Launcher 另行加载静态目录，核实关闭 S3 时拒绝区域键。各观察目录保留清单差异、故意删去一组声明后的诊断、校验样本、进程退出和清理记录。任一必要观察失败都不写出最终文件。

配置项的作用域、原始类型、别名、敏感性和来源与 SQL 会话属性分别保存。未标明的默认值与约束仍需从源码或后续观察确认。实际会话句柄区分两种 Connector 的同名等待属性。隐藏属性仍可能接受赋值，有限样本只表示这次赋值结果。这里列出上游的写入与读取能力，不据此启用产品功能。普通构建与生产目录继续消费原有清单。
