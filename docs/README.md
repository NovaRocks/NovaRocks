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

# NovaRocks 文档

NovaRocks 是用 Rust 编写的分布式 SQL 查询引擎。你可以用 Trino 客户端连接 NovaRocks，查询对象存储上的 Iceberg 表。项目仍处于实验阶段。初次接触时，可以先看[一条读表查询怎样执行](zh/user-guide/overview/README.md)。

| 我想做什么 | 从这里开始 |
|---|---|
| 第一次运行 | [在本机执行第一条 SQL](zh/user-guide/getting-started/README.md)。从源码构建，无需数据湖。 |
| 部署集群 | [独立启动协调节点和计算节点](zh/user-guide/deployment/README.md)，检查每个节点是否能接收查询。 |
| 读写真实数据 | [接入第一张 Iceberg 表](zh/user-guide/getting-started/first-iceberg-table.md)，用同一张表比较两个快照。 |
| 排查连接和节点 | [从症状查起](zh/user-guide/administration/README.md#从症状查起)，区分身份、发现、任务和存储问题。 |
| 查找性能瓶颈 | [读执行计划和统计信息](zh/user-guide/performance/README.md)，再用 SSB 复现 Join 顺序差异。 |
| 查 SQL 和配置 | [查 Iceberg 操作、Catalog 和配置项](zh/user-guide/README.md#查-sql-和配置)，了解客户端、引擎和数据源各自的支持范围。 |
| 参与开发 | [从源码到验证](zh/developer-guide/README.md)，定位一次查询涉及的模块，选择适合改动的测试。 |

## 两本手册

- [用户手册](zh/user-guide/README.md)面向运行集群、接入数据和编写查询的人。
- [开发者手册](zh/developer-guide/README.md)面向修改源码、测试和文档的贡献者。

## 设计与实践

[架构决策记录（ADR）](adr/README.md#领域索引)解释设计选择和取舍。阅读时先看决策状态和后续替代关系。

[技术博客](blog/)按文章记录项目在不同阶段的实践。复现实验或部署时，请使用对应代码版本的手册。

[返回仓库首页](../README.md)
