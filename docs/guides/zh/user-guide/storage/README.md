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

REST 服务使用可访问的 warehouse。NovaRocks 角色使用各自部署的 S3 端点、地域和认证材料。配置文件的位置见 [Catalog 部署配置](../configuration/catalogs.md)。

## 阿里云 OSS

在每个角色的 catalog 属性中声明 `fs.s3.enabled=true`、`s3.endpoint=https://oss-cn-beijing-internal.aliyuncs.com`、`s3.region=cn-beijing` 和 `s3.path-style-access=false`。在 REST 或 HMS 的同名 NovaRocks 扩展中显式声明 `s3.storage-protocol=oss`。AWS S3 与 MinIO 继续使用缺省协议 `s3`。`s3://` 与 `oss://` 路径均使用 catalog 声明的协议。

原生 OSS 的能力表将条件创建与预签名（presign）标为不支持。直接调用 OSS 预签名接口会返回 `Unsupported`。REST catalog 由服务端提交表元数据，受管数据文件通过普通对象写入。

FE 和 BE 的产品身份按各自获准的前缀配置对象读、写、删、中止分段上传及按前缀限制的列举权限。使用以下 RAM policy 示例时，以实际桶名和角色前缀替换样例值。

```json
{
  "Version": "1",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["oss:GetObject", "oss:PutObject", "oss:DeleteObject", "oss:AbortMultipartUpload"],
      "Resource": ["acs:oss:*:*:example-bucket/lake/role-prefix/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["oss:ListObjects"],
      "Resource": ["acs:oss:*:*:example-bucket"],
      "Condition": {"StringLike": {"oss:Prefix": ["lake/role-prefix/*"]}}
    }
  ]
}
```

开发机上的 REST 服务、Spark 和兼容客户端使用同地域的 S3 兼容端点 `https://s3.oss-cn-beijing-internal.aliyuncs.com` 及各自的凭据配置。[OSS RAM Policy](https://www.alibabacloud.com/help/en/oss/user-guide/access-control-base-on-ram-policy)

### 用部署配置检查文件

[`oss_parquet_probe`](../../../../../tools/src/bin/oss_parquet_probe.rs) 使用 `--etc-dir /path/to/be --catalog analytics` 选择已部署的静态 Iceberg catalog。BE 的 catalog 必须声明静态 S3 凭据与 `s3.endpoint`。传入本轮需要检查的 `--prefix` 和 `--access-domain`（64 位小写十六进制）。

## 当前限制

- Azure Blob、ADLS Gen2、GCS、COS 和 OBS 没有专用的受支持接入路径。第三方服务声称兼容 S3 不足以确认可用。
- 不提供逐请求配置 SSE-KMS 或 SSE-C 的 FileIO 教程。存储侧默认加密和传输层 TLS 要分别检查，不能从目录可见推断加密状态。
- 不能依赖 NovaRocks 写出或校验 v3 manifest 条目中的 `content-checksum`。
