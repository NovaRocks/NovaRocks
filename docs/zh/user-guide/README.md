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

[文档首页](../../README.md) · [产品概览](overview/README.md) · [开发者手册](../developer-guide/README.md)

本机试用可以在一个进程里启动两个角色。搭建分布式集群时，协调节点（FE）和计算节点（BE）各自运行。两种方式都使用独立的角色配置目录。

## 第一次运行

以下步骤使用仓库自带的 `lake` 示例。请准备 [Rust 构建环境](../../../README.md#prerequisites)、Trino CLI 和 Docker Compose。示例中的 Iceberg 连接配置需要从本地测试环境读取服务地址和凭据。

1. 从仓库根目录[启动本地 Iceberg REST、MinIO 和 Spark](../../../docker/iceberg-rest/README.md#从新工作树准备共享环境)。完成配置生成后，确认 `docker/iceberg-rest/runtime/local/env.sh` 已生成。
2. 按[本地部署](../../guides/deployment/standalone.md#编译)编译程序。保留终端并继续执行该页的准备和启动步骤。`all-in-one` 会同时启动 FE 与 BE。
3. 在另一个终端按[连接示例](../../guides/deployment/standalone.md#启动)向 FE 发送 `SELECT 1`，预期返回一行，值为 `1`。这一步可以检查客户端连接，读表权限还需要用真实查询验证。
4. 完成试用后，按照[停止与排障](../../guides/deployment/standalone.md#停止与排障)结束本次进程。共用已有测试环境时，保留其他使用者的服务和数据。

**查不到示例 Catalog 时，先看启动命令。** 上面的命令使用仓库自带的 [FE](../../../novarocks-coordinator.example/catalog/lake.properties) 和 [BE](../../../novarocks-worker.example/catalog/lake.properties) 目录，Catalog 名为 `lake`。如果改用[本地环境生成的目录](../../guides/deployment/standalone.md#本地-iceberg-rest-环境)，其中的测试 Catalog 名为 `ice_rest`。执行 `SHOW CATALOGS` 可查看本次连接可见的名称。

## 部署集群

可以直接从源码部署，不需要先运行本地示例。

1. [编译并生成安装包](../../guides/deployment/README.md#安装和启动)。解包得到程序和启动入口，另行为每个进程准备角色目录。
2. 按[部署拓扑](../../guides/deployment/distributed.md#部署拓扑)准备 FE 和各 BE 的地址、身份、数据目录和共享密钥。接入数据湖时，为各角色安装 [Catalog 配置](../../guides/deployment/catalogs.md)。
3. 按[启停顺序](../../guides/deployment/distributed.md#启停顺序)先启动 FE，再启动各 BE。若刚刚运行过本地示例，先停止占用相同端口的进程。
4. [核实节点并验证查询](../../guides/deployment/distributed.md#验证集群)。对照预期节点清单检查每个 BE 的身份和 `eligible` 状态，再查询真实表。

想用真实数据比较执行计划，可以在本机[手动部署 1 FE 和 3 BE，运行 SSB SF1](../../guides/deployment/manual-ssb.md)。这项实验需要额外准备数据湖服务和 SSB 数据。

## 查 SQL 和配置

NovaRocks 使用 Trino SQL 语法。语句是否可执行还取决于引擎、Connector、表格式版本和具体选项。

| 要解决的问题 | 参考 |
|---|---|
| 怎样写入表或修改数据？ | [Iceberg 写入与变更](../../guides/iceberg-v3/dml.md) · [表维护命令](../../guides/iceberg-v3/maintenance.md#-optimize) |
| 怎样查询旧版本或查看数据文件？ | [时间旅行](../../guides/iceberg-v3/time-travel.md) · [元数据表](../../guides/iceberg-v3/metadata-tables.md) |
| Catalog 怎么连，凭据放在哪里？ | [Iceberg REST](../../guides/deployment/catalogs.md#iceberg-rest-和独立凭据服务) · [Hive Metastore](../../guides/deployment/catalogs.md#iceberg-hms) · [Paimon 当前限制](../../guides/connectors/paimon.md) |
| 参数在哪个文件配置，适用于哪个角色？ | [部署配置支持矩阵](../../guides/deployment/config-support.md) · [节点和 Catalog 配置](../../guides/deployment/README.md#节点和-catalog-配置) |
| 连接和认证失败时查哪里？ | [客户端身份与主监听](../../guides/deployment/distributed.md#客户端身份与主监听) · [内部通信](../../guides/deployment/internal-communication.md) · [常见问题](../../guides/deployment/distributed.md#常见问题) |
