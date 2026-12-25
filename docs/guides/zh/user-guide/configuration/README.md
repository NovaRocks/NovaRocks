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

# 配置文件和 Session 属性

[逐项设置会话属性与检查实际效果](session-usage.md)

[节点与内部通信](node-keys.md) · [监听、身份、日志](http-keys.md) · [语句和内存](query-keys.md) · [运行时配置](runtime-keys.md) · [Catalog 选项](connector-keys.md) · [存储项](../storage/properties.md) · [配置文件里的正则](patterns.md)

[按文件和键查部署配置](keys.md) · [设置方法与状态](lookup.md)

[用户手册](../README.md) · [Catalog 部署配置](catalogs.md) · [部署配置支持矩阵](config-support.md) · [Session 属性索引](session.md)

部署时先按文件和角色查矩阵。运行中只想改变当前连接的行为时，查 Session 属性。两个列表覆盖不同的入口，名称也可能不同。

先看[部署键、会话属性与预检](lookup.md)，核对矩阵里每种状态的含义和更改后的验证步骤。

## 启动时读取的文件

每个角色使用单独的 `--etc-dir`。将 `node.id` 放在 `node.properties`，不要在多个文件中重复声明。两个公共文件有[来源优先级](lookup.md#nodeid)。在矩阵中搜索键后先核对 File 和 Roles，再看 Status 与拒绝时的处理提示。

| 相对角色目录 | 用途 | 示例 |
|---|---|---|
| `node.properties` | 节点身份、监听和数据根 | 共享 `node.environment`，区分 `node.id`、`node.data-dir` |
| `config.properties` | 选择角色并设置服务 | `coordinator=false` 的 worker 通过 `discovery.uri` 指向 FE。两端配置同一内部密钥。 |
| `novarocks.properties` | NovaRocks 专有设置 | 用 `novarocks.internal-communication.control-port` 区分同机的 BE 实例 |
| `catalog/lake.properties` | 一个名为 lake 的 Catalog | [连接 REST 或 HMS](../connectors/iceberg/catalog.md) |
| `novarocks/catalog-extensions/lake.properties` | 同名 Catalog 的专有扩展 | 例如 HMS 仓库设置 |
| `secrets.toml`、`log.properties` | 凭据引用来源与日志设置 | [本机配置](../getting-started/README.md#2-创建两个角色目录)、[日志位置](../administration/launcher.md#数据目录与日志) |

改动静态配置后，按[部署步骤](../deployment/README.md)逐个预检和重启。预检报告会列出配置来源和拒绝原因。它不会替你验证每个对象存储路径都可访问。

## 查询当前会话

在同一 CLI 中运行。第一列是属性名，后面依次给出当前值、默认值、类型和说明。以下以入门配置为准。

```sql
SHOW SESSION LIKE 'enable!_dynamic!_filtering' ESCAPE '!';
SET SESSION enable_dynamic_filtering = false;
SHOW SESSION LIKE 'enable_dynamic_filtering';
RESET SESSION enable_dynamic_filtering;
```

中间一次 SHOW 的当前值为 false，默认值仍为 true。RESET 恢复本次部署的默认值。过滤模式里的下划线可匹配一个字符，使用 ESCAPE 可以精确匹配名称。指定 Catalog 时要用实际名称，例如 `SHOW SESSION LIKE 'lake.%'`。

| 索引中的状态 | 设置后的含义 |
|---|---|
| 生效 | `enable_dynamic_filtering` 控制动态过滤是否开启。能否在某个 Join 用到还取决于计划。 |
| 无执行效果 | `adaptive_filter_reordering_enabled` 接受设置，不能据此认定引擎会重排条件。 |
| 受限 | `resource_overcommit` 默认 false，设置 true 返回 `NOT_SUPPORTED`。 |
| 不支持 | 如 `force_spilling_join`，显示在兼容属性中，不能据此开启功能。 |

[索引](session.md)仅列公开声明，说明文字来自服务端。部署来源的值按未定制配置展示，实际取值以目标服务为准。执行节点决定的默认值留空，例如 Iceberg 的 `parquet_use_column_index`。隐藏项、私有值和本次 SET 的结果不会写入生成文件。

## 更新参考

贡献者在仓库根运行 `tools/ci/docs-reference.sh write` 重建，运行 `tools/ci/docs-reference.sh check` 复查。部署矩阵仍来自 `novarocks --config-support`。Session 页使用[服务端注册表](../../../../../novarocks-server/library/src/connector_manifest.rs)及[公开声明](../../../../../novarocks/query/statements/src/sql/session/registry.rs)，生成时无需启动集群。
