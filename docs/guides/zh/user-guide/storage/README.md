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

[逐项查存储配置](properties.md) · [分步验证读取、发布和清理](verify.md)

[数据源](../connectors/README.md) · [第一张 Iceberg 表](../getting-started/first-iceberg-table.md)

表的位置、元数据和实际文件可能使用不同的路径。先核对每个 URI 的协议和存储端点，再核对 FE 与参与的 BE 的身份和文件权限。下列支持范围按 NovaRocks 的 Iceberg 访问路径整理，不代表任意云存储兼容。

| 后端 | 必要条件 |
|---|---|
| 本地文件 | 核对同一绝对路径和访问身份。公共 Catalog 不能打开 `fs.local.enabled` |
| HDFS | 当前角色公共配置不允许启用 `fs.hadoop.enabled`。HMS 目录可见性不能证明数据路径可读 |
| S3、MinIO | 正确的地域、服务地址、寻址方式和角色凭据 |
| 原生 OSS | 按部署选定协议、端点与身份，不能只看 URI 前缀 |

以下各节说明条件与不支持的功能。

## 本地文件系统

`file://` 路径由访问它的进程解释，容器中的同名路径也可能指向不同文件。`fs.local.enabled=true` 在角色预检时被拒绝。不要用它给其他 BE 共享 FE 上的目录。首次读写请按[本地 MinIO 实例](../getting-started/first-iceberg-table.md)验证。

## HDFS

`fs.hadoop.enabled` 允许保留关闭状态，设为 true 会在角色预检时报 `enables an unsupported capability`。迁移 Hive Metastore 中的位置时，单独列出 `hdfs://` 路径，先确认实际文件访问方式。不要仅改变 URI 前缀或只复制元数据。需要迁移到对象存储时，应使用能一并处理 Iceberg 元数据和文件引用的流程，再核对快照、行数及样本值。

## S3 和 S3 兼容存储

在 FE 和 BE 的公共 Catalog 文件中补充同一组访问设置。下面是路径式寻址的本机 MinIO 示例，变量由各自进程的环境提供。使用其他端点时按实际地域、地址和寻址方式替换。

```properties
fs.s3.enabled=true
s3.endpoint=${ENV:AWS_S3_ENDPOINT}
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${ENV:AWS_S3_ACCESS_KEY_ID}
s3.aws-secret-key=${ENV:AWS_S3_SECRET_ACCESS_KEY}
```

| 核验步骤 | 能证明什么 | 失败时先查 |
|---|---|---|
| 在每个角色执行[配置预检](../configuration/roles.md) | 配置位置、名称和值通过检查 | 环境变量来源、公共属性与同名扩展的位置 |
| `SHOW SCHEMAS FROM lake` | FE 能访问目录服务 | REST 地址、认证、warehouse 和命名空间 |
| 查询 `lake.demo_shop."sales$files"` 的 file_path | 当前引用的数据文件位置 | 桶、前缀、存储协议、主机或容器的可达性 |
| `SELECT region, sum(amount) FROM lake.demo_shop.sales GROUP BY region` | 能读取实际列并计算 | 参与节点的凭据、对象读权限和路径式寻址 |
| 在独占表追加，再读回并清理 | 新数据和元数据可以发布 | 写入与提交权限，发布状态不明时先[核对结果](../connectors/iceberg/lake-publication.md) |

使用[首次读写示例](../getting-started/first-iceberg-table.md)时，替换表名里的 Schema。不要在输出中展示密钥或带签名的完整地址。`127.0.0.1` 仅指当前主机或容器，跨主机时必须替换成每个角色都能访问的地址。

## 阿里云 OSS

在每个角色的 catalog 属性中声明 `fs.s3.enabled=true`、`s3.endpoint=${ENV:OSS_ENDPOINT}`、`s3.region=${ENV:OSS_REGION}` 和 `s3.path-style-access=false`。在 REST 或 HMS 的同名 NovaRocks 扩展中显式声明 `s3.storage-protocol=oss`。AWS S3 与 MinIO 继续使用缺省协议 `s3`。`s3://` 与 `oss://` 路径均使用 catalog 声明的协议。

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
