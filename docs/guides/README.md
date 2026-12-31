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

# NovaRocks 使用与开发手册

[中文用户手册](zh/user-guide/README.md) · [中文开发者手册](zh/developer-guide/README.md)

NovaRocks 是用 Rust 编写的分布式 SQL 查询引擎。你可以用 Trino 客户端连接 NovaRocks，查询对象存储上的 Iceberg 表。项目仍处于实验阶段。初次接触时，可以先看[一条读表查询怎样执行](zh/user-guide/overview/README.md)。

| 我想做什么 | 从这里开始 |
|---|---|
| 第一次运行 | [在本机执行第一条 SQL](zh/user-guide/getting-started/README.md)。从源码构建，无需数据湖。 |
| 部署集群 | [独立启动协调节点和计算节点](zh/user-guide/deployment/README.md)，检查每个节点是否能接收查询。 |
| 读写真实数据 | [接入第一张 Iceberg 表](zh/user-guide/getting-started/first-iceberg-table.md)，用同一张表比较两个快照。 |
| 查 Iceberg 支持范围 | [按操作和格式版本查阅](zh/user-guide/connectors/iceberg/README.md)，确认已有表能否读取、变更或维护。 |
| 编写查询 | 从[按月统计销售额](zh/user-guide/sql-statements/monthly-sales.md)开始，查[语句](zh/user-guide/sql-statements/README.md)、[数据类型](zh/user-guide/sql-language/types.md)和[函数](zh/user-guide/functions/README.md)。 |
| 写入后连接中断 | 暂停重提，先[按提交证据核对目标引用](zh/user-guide/connectors/iceberg/lake-publication.md#不确定提交)。 |
| 接入应用 | 选择[客户端](zh/user-guide/clients/README.md)，用 [HTTP 接口](zh/user-guide/clients/http.md)读取结果、翻页或取消查询。 |
| 排查连接和节点 | [从症状查起](zh/user-guide/administration/README.md#从症状查起)，再按[一次查询的排查步骤](zh/user-guide/administration/troubleshooting.md)收集证据。 |
| 查找性能瓶颈 | [按现象选案例](zh/user-guide/performance/README.md#按现象选案例)，对照文件与行组、连接顺序、热点、交换、内存和整理效果。 |
| 调整配置 | [定位文件和会话属性](zh/user-guide/configuration/lookup.md)，再查[各角色的配置说明](zh/user-guide/configuration/README.md)。 |
| 从 Trino 迁移 | [迁移月报并逐笔复算](zh/user-guide/migration/monthly-report.md)，再查[部署与切换条件](zh/user-guide/migration/README.md)。 |
| 参与开发 | [从源码到验证](zh/developer-guide/README.md)，[追踪一次查询](zh/developer-guide/architecture/request.md)，[调试问题](zh/developer-guide/development/debugging.md)并[补回归用例](zh/developer-guide/testing/cases.md)。也可[动手复现一次改动](zh/developer-guide/README.md#动手复现一次改动)。 |

[从 Trino 484 迁移 OAuth2 登录、会话与目录授权](zh/user-guide/migration/governance.md) · [Migrate OAuth2 from Trino 484](en/user-guide/migration/README.md)

[Use JWT for the Web UI](en/user-guide/security/web-ui-jwt.md)

[Sign in to the Web UI with OAuth2](en/user-guide/security/web-ui-oauth2.md)

[Route OAuth2 through a blue-green cutover](en/user-guide/administration/disposable-frontend.md) ·
[Switch the SQL user on a pooled connection](en/user-guide/session-authorization.md)

[全部文档](../README.md) · [返回仓库首页](../../README.md)
