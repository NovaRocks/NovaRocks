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

> Iceberg 的 FileIO 抽象决定 data file / manifest / Puffin / metadata.json 实际写到哪。

| 后端 | 状态 | 入口 / 备注 |
| --- | --- | --- |
| 本地文件系统 | ✅ | `src/fs/local.rs` |
| HDFS | ✅ | `src/fs/hdfs.rs` |
| S3 / S3-compatible（含 MinIO） | ✅ | `src/fs/object_store.rs`、`src/fs/opendal.rs` |
| 阿里云 OSS | ✅ | |
| Azure Blob / ADLS Gen2 | ❌ | |
| Google Cloud Storage（GCS） | ❌ | |
| 腾讯 COS | ❌ | |
| 华为云 OBS | ❌ | |
| FileIO 加密（S3 SSE-KMS / SSE-C） | ❌ | |
| FileIO checksum（v3 `content-checksum`） | ❌ | |

---

## 本地文件系统

开发时可让 REST 服务与 NovaRocks 角色访问同一绝对路径，并在 REST 服务指定 `file://` warehouse。可直接运行的本机配置见 [快速上手](quickstart.md)。

## HDFS

为使用 HDFS 的角色部署 `fs.hadoop.enabled` 与 HDFS 客户端配置，REST 表位置使用对应的 `hdfs://` 地址。

## S3 和 S3 兼容存储

REST 服务使用可访问的 warehouse。NovaRocks 角色使用各自部署的 S3 端点、地域和认证材料。 [Catalog 部署配置](../deployment/catalogs.md)

## 阿里云 OSS

NovaRocks 角色可配置原生 OSS 协议。仓库路径可使用 `oss://` 或已有的 `s3://` 位置，实际协议由角色部署文件指定。 [原生阿里云 OSS](../deployment/catalogs.md#原生阿里云-oss)

## ❌ Azure Blob / ADLS Gen2

Spec：`abfs://` / `abfss://` / `wasb://` URI scheme + `azure.account-key` / `azure.tenant-id` 等 properties。

**TODO**：未实现，FileIO factory 不识别 Azure scheme，建表会报错"unsupported scheme"。

## ❌ Google Cloud Storage（GCS）

Spec：`gs://` URI scheme + service-account / ADC 鉴权。

**TODO**：未实现。

## ❌ 腾讯云 COS / 华为云 OBS

Spec：`cosn://` / `obs://` URI scheme。

**TODO**：未实现。两者均与 S3 协议兼容，理论上配 `s3.endpoint` 走 S3 backend 可以绕过去，但 NovaRocks 没有官方 fixture 验证过。

## ❌ FileIO 加密

Spec：S3 SSE-KMS / SSE-C 透传到 putObject 调用，让对象存储层做加密。

**TODO**：未实现。当前所有 S3 / OSS 写入都是明文（依赖 bucket 级别的默认加密）。

## ❌ FileIO checksum（V3 `content-checksum`）

Spec：v3 manifest 在每个 data file / delete file 上记录 `content-checksum`（CRC32 / xxhash），读端可以二次校验防 bit rot。

**TODO**：未实现。当前写出的 manifest entry 不含 `content-checksum` 字段，读端也不校验。
