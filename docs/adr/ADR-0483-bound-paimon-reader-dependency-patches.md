---
id: ADR-0483
title: "Bound the Paimon Rust reader dependency patches"
domain: [crate-boundary, provider-spi]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0204
    scope: "Paimon source selection and release prerequisite only"
    link: "ADR-0204-upstream-iceberg-backports-and-provider-suspension.md"
  - id: ADR-0170
    scope: "Temporary Paimon and Mosaic compatibility patches only"
    link: "ADR-0170-third-party-crates-are-bounded-by-public-configuration-not-forked.md"
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31 approved Rust-only Paimon read integration"
code-anchors:
  - "Cargo.toml (patch.crates-io)"
  - "vendor/paimon-0.6.0/PATCH.md"
  - "vendor/paimon-mosaic-core-0.3.0/PATCH.md"
  - "novarocks/connector/paimon/src/sdk.rs (read_schema)"
  - "novarocks/connector/paimon/src/role_binding.rs (suspended)"
  - "novarocks/storage/fs/src/access.rs (ObjectStoreHttpClients)"
  - "novarocks/connector/iceberg/src/rest_protocol/http.rs (build)"
---

## 问题

Paimon Rust SDK 的发布节奏与宿主 Arrow 版本不一致时，如何保持同一套数组类型、既有存储行为和可退出的依赖来源？

## 背景与执行事实

| 边界 | 必须保留的事实 |
|---|---|
| Connector | SDK 公开的 Schema 和数组直接交给宿主 Arrow。SDK 类型留在 Connector 内部。 |
| 表格式 | SDK 解释快照、文件、删除和合并语义。NovaRocks 负责授权、查询执行与资源管理。 |
| 依赖图 | 核心库直接依赖 Mosaic 和 ORC。禁用默认存储特性仍会引入这些库和 reqwest 0.12 的原生 TLS、gzip、deflate。 |
| 共享客户端 | Cargo 会合并 reqwest 特性。对象范围、长度与缓存键对应存储端的原始字节。Iceberg REST 自行控制信任、重定向与重试。 |

## 考虑过的选项

- **等待正式发行，成本否决。** 维护负担最小，但会让依赖接口的验证和授权接入都等待两个独立发行周期。
- **并行保留两代 Arrow，成本否决。** 能缩小上游差异，但每个批次的转换、嵌套元数据和额外内存都需要维护和验证。
- **自行实现表格式或接入 Java Reader，设计否决。** 两条路都超出本产品由纯 Rust SDK 提供表格式语义的边界。
- **固定两个包并按包退出，采用。** 复用工作区已有的 ORC 来源，限制差异并保留上游的测试输入。

## 裁决

1. **来源例外。** 根清单只增加 paimon 0.6.0 的 Apache RC2 源码和 paimon-mosaic-core 0.3.0 发行包。原始归档、提交、摘要、清单展开与修改清单见各包 PATCH.md。沿用 ADR-0445 的 orc-rust 0.9.0。每次升级复查 registry 公告及候选提交覆盖范围。禁止借此维护计量分支或增加其他路径副本。
2. **接口等价。** 共享 Arrow/Parquet 60、LZ4 0.14 与两包直接依赖的 zstd 0.14。兼容适配保持字段 ID、空值、页边界和缺失索引时保留候选行的行为。生产关闭 SDK 默认存储后端。授权注入需要独立论证，继续遵守 ADR-0138。
3. **宿主传输。** 对象池显式选择 Rustls，禁用透明解压。整读和范围读保留编码头、长度与原始字节。Iceberg REST 保留原有 Rustls、代理和请求策略。不得通过更改 SDK 的网络语义来调整宿主。
4. **能力独立开放。** 保留注册和配置投影。授权 I/O、读取视图、跨进程传输、资源退出与结果尚未验证时，目录查询与 BE 绑定继续返回 Unsupported。缺失的表格式语义由 SDK 演进，禁止静默少读或忽略删除。

## 接受的妥协（诚实记录）

候选版本号不能唯一标识上游代码。补丁维护者要自行核对候选与正式版的差异、原生链接和公告适用性。
即使查询暂停，Server 仍承担新增 SDK 的编译与特性合并成本。暂时无法保证兼容的表和查询会被拒绝。

## 何时重新评估

正式包发布时先对照原件与现有补丁。任一包可独立满足类型、压缩、授权和已开放查询要求时，撤销其路径选择并删除副本，
复验 Server、测试图、共享读者与实际读取结果。若仍需补丁，更新可追溯基线和剩余差异。
若 SDK 改用稳定、无额外复制的跨版本数组接口，重新评估双版本的成本。
需要第三个副本、表语义补丁或修改公共协议时另行裁决。
