---
id: ADR-0453
title: "Install AWS storage identities per role"
domain: [provider-spi, configuration]
status: active
supersedes: []
superseded-by: null
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 independent AWS authentication for S3 storage"
code-anchors:
  - "novarocks/connector/iceberg/src/catalog_config/storage_deployment.rs (IcebergS3Deployment::install_storage)"
  - "novarocks/storage/aws/src/identity.rs (AwsIdentity::credentials)"
  - "novarocks/storage/fs/src/object_store_signing.rs (ObjectStoreSigningTransport::fetch)"
---

## 问题

当多个目录都能读同一 S3 地址时，谁选择请求使用的 AWS 身份，谁负责续期？

## 背景与执行事实

[ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) 规定每个角色在本机安装目录及其授权。目录服务可能只允许 FE 访问，数据文件则由各台 BE 独立读取。相同的桶和端点可以对应不同的角色。临时令牌也会在一次扫描期间到期。

| 环节 | 责任 |
|---|---|
| 解析目录 | 校验 Trino S3 配置组合，预览不读实例元数据 |
| 安装目录 | 每个角色单独确定 S3 区域和授权来源。静态、匿名和表级委派都不需要默认链提供文件凭据 |
| 实际发送 | 文件系统先核对目标，再从本次安装的来源取得材料并签名。匿名模式不附加签名 |

## 考虑过的选项

- 让目录客户端向文件系统提供自己的身份，能少配一组密钥。设计否决。跨账号目录访问和文件操作的授权范围可以不同。
- 直接使用 Rust SDK 的默认链，维护成本低。设计否决。共享配置和 Web Identity 同时存在时，Rust 与 Trino 484 使用的 Java SDK 优先级不同，会选中不同主体。
- 复用 SDK 的单项提供方，按 Trino 的共同来源顺序组装。选择此项，既保留 SDK 对角色令牌的处理，又能在每台机器独立确定身份。

## 裁决

1. **分别安装。** S3 设置属于角色本机。沿用 [ADR-0302](ADR-0302-declare-oss-protocol-and-sign-actual-requests.md) 的协议与发送边界。目录客户端不为文件签名。临时令牌和本机配置不进入 RPC。
2. **按来源续期。** 需要默认链时依次查询环境变量、Web Identity、共享配置、容器和实例身份。首次选定后仅向该来源续期。并发读者共享正在进行的获取，单个读者取消不使其余读者丢失结果。续期失败只可使用仍有效的原材料，服务端拒绝不改用其他身份。
3. **按安装隔离。** 同一来源的轮换不改变连接池归属。新安装的提供方即使访问同一地址也不得借用旧提供方的材料。

## 接受的妥协（诚实记录）

每台机器分别加载配置，可能选中不同主体。目录放置成功不能证明每个主体拥有读写权限。独立安装可能增加 STS 请求量。没有 JVM 的系统属性来源。

## 何时重新评估

Trino 改变默认链、引入按用户选择存储身份的规则，或需要在一次安装中动态更换授权来源时，重新检查来源选择、续期和连接池隔离。
