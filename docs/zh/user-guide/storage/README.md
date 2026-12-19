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

# 对象存储与 FileIO

[数据源](../connectors/README.md) · [第一张 Iceberg 表](../getting-started/first-iceberg-table.md)

表的位置、元数据和实际文件可能使用不同的路径。先核对每个 URI 的协议和存储端点，再核对 FE 与参与的 BE 的身份和文件权限。下列支持范围按 NovaRocks 的 Iceberg 访问路径整理，不代表任意云存储兼容。

| 后端 | 必要条件 |
|---|---|
| 本地文件 | 每个参与节点能看到同一路径、同一内容 |
| HDFS | Hadoop 文件系统开关、客户端配置和可达的集群 |
| S3、MinIO | 正确的地域、服务地址、寻址方式和角色凭据 |
| 原生 OSS | 按部署选定协议、端点与身份，不能只看 URI 前缀 |

以下各节说明条件与不支持的功能。

## 本地文件系统

开发时可让 REST 服务与 NovaRocks 角色访问同一绝对路径，并在 REST 服务指定 `file://` warehouse。首次读写教程使用 MinIO。

## HDFS

为使用 HDFS 的角色部署 `fs.hadoop.enabled` 与 HDFS 客户端配置，REST 表位置使用对应的 `hdfs://` 地址。

## S3 和 S3 兼容存储

REST 服务使用可访问的 warehouse。NovaRocks 角色使用各自部署的 S3 端点、地域和认证材料。 [Catalog 部署配置](../../../guides/deployment/catalogs.md)

## 阿里云 OSS

NovaRocks 角色可配置原生 OSS 协议。仓库路径可使用 `oss://` 或已有的 `s3://` 位置，实际协议由角色部署文件指定。 [原生阿里云 OSS](../../../guides/deployment/catalogs.md#原生阿里云-oss)

## 当前限制

- Azure Blob、ADLS Gen2、GCS、COS 和 OBS 没有专用的受支持接入路径。第三方服务声称兼容 S3 不足以确认可用。
- 不提供逐请求配置 SSE-KMS 或 SSE-C 的 FileIO 教程。存储侧默认加密和传输层 TLS 要分别检查，不能从目录可见推断加密状态。
- 不能依赖 NovaRocks 写出或校验 v3 manifest 条目中的 `content-checksum`。
