---
id: ADR-0302
title: "Declare native OSS protocol and authorize the actual request before signing"
domain: [provider-spi, connector, test-fixtures]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0201
    scope: "S3-only OSS object I/O in the accepted option and ruling 6; role-local credential and scope ownership remain active."
    link: "ADR-0201-role-local-node-credential-sources.md"
related: [ADR-0292, ADR-0299, ADR-0301, ADR-0303]
date: 2026-12-05
provenance:
  - "discussion: 2026-12-05 native OSS protocol and role-scoped signing"
code-anchors:
  - "novarocks/storage/fs/src/access.rs (ObjectStoreEndpointIdentity, build_object_store_operator)"
  - "novarocks/storage/fs/src/object_store_signing.rs (ObjectStoreRequestSigner)"
  - "novarocks/connector/iceberg/src/catalog_config/storage_deployment.rs (prepare_s3_deployment)"
---

## 问题

同一仓库可能通过原生 OSS、S3 或 S3 兼容端点访问，FS 怎样选择协议并确保每个请求沿角色原授权签名？

## 背景与执行事实

对象 URI 的 scheme 参与解析。角色部署定义决定服务协议、端点、地域与寻址，连接池用这些事实确定 operator 身份。原生 OSS 可使用同地域的 OSS 内网端点，使用 S3 兼容端点则依赖服务提供兼容协议。

StorageAuthority 取得、缓存和续期角色本地凭据。OpenDAL 构造实际请求，FS 核对请求目标后获取签名材料。S3 与 OSS 共用授权核心，各自使用服务协议所需的签名。

## 考虑过的选项

- 统一走 S3 兼容 I/O。设计否决。该机制使 NovaRocks 的 OSS 路径依赖兼容端点。当前角色可以直接部署原生 OSS，已有 S3 客户端仍可使用兼容端点。
- 从 URI scheme 或域名猜实际协议。设计否决。同一个表与对象 URI 可通过不同协议访问，端点也可使用部署别名。
- 声明真实协议，并复用角色的授权核心。采纳。

## 裁决

1. 同名 catalog 的 NovaRocks 扩展声明 `s3.storage-protocol`，接受 `s3` 与 `oss`，缺省为 `s3`。协议参与 catalog 一致性与 operator 池键。声明 `oss` 使用 OpenDAL OSS service 与原生 OSS V4 签名。
2. FS 在取得签名材料前核对 OpenDAL 构造的真实请求。授权范围涵盖目标主机、桶、对象键、列表前缀、批删各键、复制源与分段上传参数。认证材料沿原 StorageAuthority 续期，上传退出与错误沿原请求观察。
3. OSS operator 声明条件创建与 presign 均不可用。OpenDAL 的响应分类沿原错误通道传递，包括 Conflict、Unexpected 和 RateLimited。受管文件使用普通写入及 ETag 固定读取。 [ADR-0301](ADR-0301-iceberg-managed-files-own-exclusive-object-keys.md)
4. 开发机上的 FE 和 BE 使用原生 OSS 端点。REST 服务、Spark 和既有 S3 工具可使用同地域的 S3 兼容端点。各角色使用自己的凭据和准入范围。

## 接受的妥协

开发 fixture 为同一存储域发布两种端点。产品按每个角色的实际部署解释协议，连接池按协议保持隔离。

## 何时重新评估

需要支持 OSS presign 时，先定义实际授权范围、签名材料的剩余寿命与请求回执边界。
