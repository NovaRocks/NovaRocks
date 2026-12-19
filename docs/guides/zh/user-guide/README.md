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

# NovaRocks 用户手册

[手册首页](../../README.md) · [产品概览](overview/README.md) · [开发者手册](../developer-guide/README.md)

本机试用可以在一个进程里启动两个角色。搭建分布式集群时，协调节点（FE）和计算节点（BE）各自运行。两种方式都使用独立的角色配置目录。

## 第一次运行

从[第一次运行](getting-started/README.md)开始，用 Trino CLI 对三笔销售额做分组。不需要 Docker 或存储凭据。已有运行中的 FE 时，直接查看 [CLI、JDBC 和 HTTP](clients/README.md)。

## 部署集群

[从构建到独立进程](deployment/README.md)介绍安装包、先启动 FE 再添加 BE、成员检查和排空停机。可以从快速入门继续，也可以直接部署。另见[跨机部署](deployment/README.md#多机部署)和 [Linux 容器](deployment/containers.md)。

## 诊断性能

先用两张三行小表[看懂统计、扫描、连接与实际耗时](performance/README.md)，再用独立的 1 FE 和 3 BE [复现 SSB SF1 连接顺序实验](performance/ssb.md)。后者需要额外准备数据湖服务和 SSB 数据。

## 运行与保护集群

[集群运维与故障定位](administration/README.md) · [客户端身份、授权与 TLS](security/README.md) · [排空和升级](administration/lifecycle.md)

## 接入数据湖

从[第一张 Iceberg 表](getting-started/first-iceberg-table.md)开始，或按已有环境选择[数据源](connectors/README.md)和[文件存储](storage/README.md)。已有表可直接查 [Iceberg 操作与格式版本](connectors/iceberg/README.md)。

## 查 SQL 和配置

[SQL 语言](sql-language/README.md) · [按语句查用法](sql-statements/README.md) · [函数与运算符](functions/README.md) · [公开签名](functions/index.md) · [从 Trino 迁移](migration/README.md)

NovaRocks 使用 Trino SQL 语法。语句是否可执行还取决于引擎、Connector、表格式版本和具体选项。

| 要解决的问题 | 参考 |
|---|---|
| 怎样筛选和汇总销售额，连接后怎样核对行数？ | [SELECT 查询](sql-statements/select.md) · [JOIN 与匹配行数](sql-statements/join.md) |
| 怎样用一条查询算出各地区达成率，同时区分零目标和缺失金额？ | [月度销售报表示例](sql-statements/monthly-sales.md) |
| 类型转换、正则和时间精度怎么核对？ | [类型与字面量](sql-language/types.md) · [各类函数](functions/README.md#按数据类型和任务查找) |
| 服务可连接但查询迟迟不返回，怎样找原因？ | [从连接到查询 ID](administration/troubleshooting.md) · [分析耗时](performance/profile.md) |
| 如何在程序里处理终页、取消和 NULL？ | [HTTP 和 JDBC 示例](clients/http.md) |
| 哪里能查分布式配置与参数生效范围？ | [配置查找和预检](configuration/lookup.md) |
| 怎样写入表或修改数据？ | [Iceberg 写入与变更](connectors/iceberg/dml.md) · [表维护命令](connectors/iceberg/maintenance.md#-optimize) |
| 怎样查询旧版本或查看数据文件？ | [时间旅行](connectors/iceberg/time-travel.md) · [元数据表](connectors/iceberg/metadata-tables.md) |
| Catalog 怎么连，凭据放在哪里？ | [角色配置与类型选择](configuration/catalogs.md) · [Iceberg REST](connectors/iceberg/catalog.md#iceberg-rest-和独立凭据服务) · [Hive Metastore](connectors/iceberg/catalog.md#hive-metastore) · [Paimon 当前限制](connectors/paimon.md) |
| 参数在哪个文件配置，适用于哪个角色？ | [文件和 Session](configuration/README.md) · [部署矩阵](configuration/config-support.md) · [属性索引](configuration/session.md) |
| 连接和认证失败时查哪里？ | [客户端身份与主监听](security/README.md#客户端身份与主监听) · [内部通信](security/internal-communication.md) · [常见问题](administration/cluster.md#常见问题) |
