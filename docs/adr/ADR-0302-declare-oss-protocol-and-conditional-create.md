---
id: ADR-0302
title: "Declare native OSS protocol and conditional create capability"
domain: [provider-spi, connector, test-fixtures]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0077
    scope: "The assumption that an object-store service name alone supplies the conditional-create capability on OSS."
    link: "ADR-0077-hadoop-catalog-create-uses-storage-conditional-publication.md"
  - id: ADR-0201
    scope: "S3-only OSS object I/O in the accepted option and ruling 6; role-local credential and scope ownership remain active."
    link: "ADR-0201-role-local-node-credential-sources.md"
related: [ADR-0196, ADR-0292, ADR-0299, ADR-0301]
date: 2026-12-05
provenance:
  - "discussion: 2026-12-05 native OSS protocol, scoped signing and deployment-declared installation capability"
code-anchors:
  - "novarocks/storage/fs/src/access.rs (ObjectStoreEndpointIdentity, build_object_store_operator)"
  - "novarocks/storage/fs/src/object_store_signing.rs (ObjectStoreRequestSigner)"
  - "novarocks/connector/iceberg/src/catalog_config/storage_deployment.rs (prepare_s3_deployment)"
---

## 问题

FS 怎样选择对象服务的真实协议并核对原授权，以及 Hadoop 测试 catalog 怎样判断某个 OSS 目标可安装固定版本槽？

## 背景与执行事实

同一对象可由多个协议访问。URL scheme 参与对象位置解析，部署声明保留实际协议、地域、端点与寻址。S3 兼容端点和原生 OSS 的条件请求头及错误解释不同。OSS 的防覆盖头要求普通命名空间，且桶从未启用版本控制。

原 StorageAuthority 继续取得、缓存和续期角色本地凭证。实际对象请求由 OpenDAL 构造，FS 在签名前检查采用的目标与该角色原有的 scope。固定版本的表级提交结果仍由 Hadoop 读取准确 UUID 和元数据摘要核定。

## 考虑过的选项

- 根据 URI、主机名或 S3 兼容服务猜协议与能力。设计否决。对象 URI 可以跨协议复用，外部主机名允许部署别名，条件请求的行为由真实后端约束。
- 在每次构造或安装前现场探测桶配置。设计否决。该机制要求产品身份访问桶配置，并在探测与写入之间留下配置变化窗口。
- 声明协议与条件能力，部署预检确认前提，FS 复用原授权核心与各协议签名。采纳。

## 裁决

1. **协议由各角色的冻结定义授权。** `s3.storage-protocol` 缺省为 `s3`，声明 `oss` 后采用 OpenDAL OSS service 和原生 OSS V4 签名。协议与 OSS 能力声明均参与 catalog 一致性与 operator 池键。初始化保持无网络 I/O。
2. **授权核心检查实际请求。** 适配器提供实际主机、桶、对象键、列表前缀、批删各键、复制源和 multipart 参数。原角色 scope 在获取签名材料前校验。每次签名继续使用原 StorageAuthority，上传退出与错误沿原请求观察。S3 保留 SigV4 及 presign，OSS presign 返回 Unsupported。
3. **条件创建能力由部署声明。** `s3.oss.conditional-create.enabled` 缺省为假。声明为真时部署须维持普通命名空间，以及从未启用版本控制的事实。开发 fixture 用部署身份一次调用 `GetBucketInfo`，普通命名空间且 Versioning 字段缺省时才为 Hadoop catalog 渲染声明。已启用或暂停版本控制时保留普通 REST I/O，Hadoop 准备返回 FeatureUnsupported。HNS 或命名空间未知时停止部署，权限或通信错误按原失败返回。
4. **固定槽条件失败保留原分类。** OSS 的 `FileAlreadyExists` 在有防覆盖条件时映射为已存在，`FileImmutable` 映射为 Conflict，其他非条件冲突保留错误。分类来自 OpenDAL。Hadoop 根据原 UUID、冻结字节及读回结果区分 Applied、他人占位和 Unknown。普通受管输出遵循 [ADR-0301](ADR-0301-iceberg-managed-files-own-exclusive-object-keys.md)。
5. **开发 fixture 使用两个端点。** NovaRocks 的 FE 和 BE 使用原生内网 OSS 端点。Spark、REST 服务与已有 S3 客户端使用兼容端点，并绑定相同地域和任务范围。预检权限属于部署身份，产品身份持有对象请求所需权限。

## 接受的妥协

产品信任部署在使用期间维持桶配置。配置变化后能力声明可能失真，影响 Hadoop 单写者测试 catalog 的固定槽。产品继续限制该 catalog 的使用范围，顺序防覆盖结果只表明对应请求生效。

## 何时重新评估

- 当 OSS 提供可核实的并发条件安装保证时，再评估 Hadoop 多写者所需的更强发布合同。
- 如需 OSS presign，先核定签名授权、对象 scope、凭证剩余寿命和回执边界，再扩展能力。
