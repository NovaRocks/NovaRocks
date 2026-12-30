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

# 选择数据源

[用户手册](../README.md) · [存储和文件访问](../storage/README.md)

Connector 决定如何理解外部表，Catalog 是这份连接定义的实例。名为 `lake.properties` 的文件对应 SQL 中的 `lake`，不论存储桶叫什么。

| 目标 | 入口 | 约束 |
|---|---|---|
| 新建表，写入和查询历史 | [第一张 Iceberg 表](../getting-started/first-iceberg-table.md) | REST Catalog 和可写仓库 |
| 查询已有 Iceberg 表 | [REST、AWS Glue 和 Hive Metastore](iceberg/catalog.md) | HMS 只读，另需数据文件访问权限 |
| 查询各版本可执行的操作 | [Iceberg 专题](iceberg/README.md) | 按格式版本和具体操作核对 |
| 查看 MySQL 元数据 | [MySQL 静态目录](mysql.md) | MySQL 8 和 9，当前开放目录、表和列信息 |
| 查看 Paimon 状态 | [当前限制](paimon.md) | 保留配置与投影，目录和读取目前返回不支持 |

从 Trino 迁移时，先按[数据源、文件和表操作](../migration/lake.md)逐层核对。

在 FE 以及所有可能执行该查询的 BE 上分别安装定义。滚动更换时先按[角色本地 Catalog 部署](../configuration/catalogs.md)核对定义、凭据与生效时机。
