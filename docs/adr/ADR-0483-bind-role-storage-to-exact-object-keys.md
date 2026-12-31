---
id: ADR-0483
title: "Bind role storage to exact object keys"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31 Hive role-local storage"
related: [ADR-0292, ADR-0302, ADR-0453]
code-anchors:
  - "novarocks/storage/deployment/src/lib.rs (prepare_s3_deployment, install_storage)"
  - "novarocks/storage/deployment/src/access.rs (RoleStorage, S3Material)"
  - "novarocks/storage/fs/src/access/object_keys.rs (read_view, ListObjects)"
  - "novarocks/storage/fs/src/object_store_signing.rs (ObjectStoreSigningTransport)"
  - "tests/system-test-runner/src/scenarios/hive_storage_roles.rs (HiveStorageRoles)"
---

## 问题

同一个目录中，表和分区可以指定不同的桶。FE 列出一个文件，BE 仍须以自己的身份打开该文件。若两个角色共用目录公开版本，连接池如何区分实际的签名身份？若存储库把连续斜杠合并，怎样防止成功读到另一份数据？

## 背景与执行事实

[Trino 484 的位置解析](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/lib/trino-filesystem-s3/src/main/java/io/trino/filesystem/s3/S3Location.java#L40-L48) 保留对象名。[列目录](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/lib/trino-filesystem-s3/src/main/java/io/trino/filesystem/s3/S3FileSystem.java#L396-L413) 时桶根使用空前缀，其他目录缺少尾斜杠时才补一个。

OpenDAL 0.59.5 的 normalize_path 会裁掉空白、折叠斜杠。build_rel_path 会从桶根返回项去掉首斜杠。假设 orders//new/f 的金额为 200，orders/new/f 为 100。即便 FE 内存中保留完整字符串，只要任一步按文件系统路径解释，BE 仍可能返回 100。

## 考虑过的选项

1. 由 Hive 复刻 Iceberg 的身份安装代码。两个 Connector 需要分别维护 STS、角色、续期和 OSS 的约束。
2. 直接共享 Iceberg 的文件授权。REST 返回的授权只能用于指定的读取，普通 Hive 文件没有这份证明。
3. 提取角色部署和签名来源。让普通文件和 Iceberg 各自按实际位置选择授权，文件系统统一保留对象名。采用此项。

## 裁决

角色进程安装共享部署声明。提供者、临时令牌、静态密钥和客户端都留在本地。普通读取按目录、角色用途、协议和实际桶重新绑定。静态密钥用只在进程内有效的实例标识区分，重装后同一个公开目录版本也能选到新的签名来源。AWS 提供者沿用原身份实例和续期策略。Iceberg 的表级授权、REST 签名和临时令牌继续由原调用方选择。

对象 URI 只消耗桶后一个分隔符。目录接口接受桶根，文件接口拒绝空键。列举在 OpenDAL 的重试、超时和并发层内发出 ListObjectsV2，续页沿用原前缀及服务返回的令牌。响应按服务声明的编码解码一次。取消终止等待，下一页失败也终止本次列举。调用方只在正常结束时发布完整集合。

对高层读取接口会改写的键，在原请求进入授权和签名前填入完整对象键，保留范围、版本、条件和计量。HTTP 客户端会解析的独立点段在请求前报 Unsupported。跨区域读取仅在显式启用后按桶区域重新签名一次，显式端点保持不变。权限拒绝沿原身份返回。

## 接受的妥协（诚实记录）

需要维护 ListObjectsV2 当前对象页的解码。版本列举与写入继续走 SDK。未缓存跨区域重定向，跨区域可能增加一次请求。受控对象服务能观察实际发送的路径与调用者，云端权限和续期仍须单独验证。

## 何时重新评估

当 OpenDAL 同时支持无损的请求路径和返回键，或需列举历史版本时，重新评估独立解码范围。扩大文件共享前核对授权用途和安装身份。
