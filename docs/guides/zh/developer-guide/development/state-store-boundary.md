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

# StateStore 退役与升级

NovaRocks 已移除通用 StateStore、SQLite、MySQL 和 FoundationDB 实现及其专项测试。
FE、BE 均不打开、迁移或清理旧数据库。已有文件、卷和外部服务由原持有人管理。
Iceberg REST 测试夹具独立使用的 JDBC SQLite 不受影响。

## 升级和排错

- 升级前从两类角色配置移除 `novarocks.state-store.*` 与 `novarocks.application.state-store-policy.*`。
  预览和启动均对旧键报告 `UnknownKey`。见[部署指南](../../user-guide/administration/launcher.md)。
- 生产目录在每个角色单独配置。开发模式的动态目录和本地视图随 FE 重启消失。
  重建同名目录会获得新来源身份。连接同一仓库后可重新读取原湖上对象。
- 开发目录 CREATE 报装载失败时，先检查定义是否已发布。定义已存在和实例就绪是两个独立事实。
  DROP 只移除准确的内存目录实例，不清除湖上对象。

## 维护入口

[ADR-0343](../../../../adr/ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md) 记录退役范围与提交语义。
目录来源及凭据见 [ADR-0292](../../../../adr/ADR-0292-install-catalogs-and-credentials-per-native-role.md)，
MV 的重启与核验见 [ADR-0338](../../../../adr/ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md)。
使用 [System 场景](../../../../../tests/system-test-runner/README.md) 中的
`catalog-state/dev-memory-restart`、`catalog-state/drop-with-mv-reference` 与 `mv/lake-restart`
分别检查目录重建、删除后重新接入和 MV 读取刷新。
