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

# ADR-0462：按每次引用授权 Iceberg REST 访问

## 问题

Alice 在同一条 SQL 中直读订单表，又经 Bob 的定义者视图读取它。查询需要选定一致的输入。只按表名复用第一次目录响应，会让第二次读取缺少对应用户的授权。分别选择两个当前版本，又可能在并发写入时读到不同的行。

## 决策

沿用 [ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) 的角色本地凭据和 [ADR-0369](ADR-0369-authorize-view-bodies-in-their-execution-context.md) 的访问主体。按 Trino 484 的 `IcebergRestCatalogConfig`、`TrinoRestCatalog.convert` 和 Iceberg 1.12.0 的 `OAuth2Manager` 选择目录会话。

- 目录代次保管服务会话。FE 先用本机配置认证并获取配置，按 defaults、客户端属性、overrides 的顺序合并，最后处理空值。BE 随原签发路径取得非秘密策略，按本地部署核对目的地并独立认证。使用静态文件身份的 BE 无需请求目录。
- `NONE` 仅在父令牌报告的剩余寿命严格超过一分钟时共享该令牌。端点的 `expires_in` 可用于续期，不能代替这项报告。其他情况先取部署令牌，再考虑凭据。`USER` 使用服务令牌作为代理凭据，以当前引用的连接器用户作主体。缓存区分用户与组、来源、查询和定义者上下文。超时只约束闲置复用。
- 语句表绑定保留输入选择。目录观察、缺失结果、统计与执行期重取跟随各自的访问主体。不同访问者分别取权，核对同一对象和原快照后各自得到扫描绑定。访问失败原样返回。原语句继续持有发布权限、停止信号和截止时间。
- 初次加载用当前目录身份。响应中优先选择对象令牌，其次按 ID token、access token、JWT、SAML 2、SAML 1 的顺序交换。没有适用授权时继承原上下文。同一操作的刷新和提交保留所选授权，拒绝时结束该操作。新加载可以重新选择。OAuth2 令牌和文件凭据由不同消费者解释。
- [ADR-0175](ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md) 的发布证据继续生效。替换已有视图先取得旧定义的授权。创建空表或视图时流式读取授权属性，先记录已提交证据再完成交换。后置失败向 SQL 报错，禁止重试。暂存建表沿已生效但无法使用的路径清理。结果未知时不执行这项收尾。

## 影响与验证

第二个读者可能多发一次目录请求。只按查询用户名缓存会混淆同名定义者的组和授权来源。把访问令牌下发给执行节点则会破坏各角色独立认证的部署约束。协议只增加可比较的策略字段，保持令牌、密钥和私有端点在原角色内。

用 `oauth/rest-user-sessions` 观察真实目录请求、拒绝后的视图定义和各角色的签发行为。该场景需要独立 REST 环境和本地已有的 Trino 484 镜像，属于显式验证。默认开发组合与该场景分别记录结果。
