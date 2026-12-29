---
id: ADR-0441
title: "Align ORC reader dependencies without changing its implementation"
domain: [crate-boundary]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0204
    scope: "ORC source selection and the release prerequisite for physical reads only"
    link: "ADR-0204-upstream-iceberg-backports-and-provider-suspension.md"
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 approved ORC native read sequence"
code-anchors:
  - "Cargo.toml (patch.crates-io)"
  - "vendor/orc-rust-0.9.0/PATCH.md (manifest differences)"
  - "novarocks/storage/fs/src/physical_reader/orc/mod.rs (read_orc_footer_async)"
---

## 问题

上游已适配部分依赖但还没有兼容的发行包，怎样让 ORC 读者复用现有 Arrow 数组和授权文件访问？

## 背景与执行事实

orc-rust 0.9.0 依赖 Arrow 59、lz4_flex 0.11 和 zstd 0.13。引擎使用 Arrow 60。
ORC 类型属性可能包含外部表的字段身份，转换成 Arrow 字段后无法完整恢复。
FS 已有绑定文件的范围读取、取消、小文件缓冲与计数。调用方需要根据文件事实绑定投影。

## 考虑过的选项

- 等待正式版本可以免维护本地清单，但读取交付随发版推迟。
- 同时保留两套 Arrow 需要转换数组，且压缩依赖仍然重复。
- 采用已发布源码，仅调整依赖声明。上游已提供 Arrow 与 LZ4 两项改动，zstd 特性由本仓维护。

## 裁决

仅在根补丁表选择一个 orc-rust 来源，FS 开启 async。允许的清单差异及复原方法见
[来源记录](../../vendor/orc-rust-0.9.0/PATCH.md)。不改第三方源码，不引入额外存储客户端。
ADR-0204 的 Paimon 暂停和其他依赖规则继续生效。

FS 用同一授权读者提供文件尾字节，保留物理类型号、属性序列、条带起点和原始行号。
外部表规则留给 Connector。只检查文件尾不意味着可以读行。开放行读取前必须核实实际解码精度和失败边界。

## 接受的妥协（诚实记录）

压缩尾可能需要在内存中再解压一次才能拿到原始属性。解码器可能在返回前丢失 Decimal 余数或把字典索引当作二进制值。
无法区分精度损失的组合不得交付，已知冲突的编码在消费流之前拒绝。路径包需要另按发行身份核查公告。

## 何时重新评估

正式发行包兼容工作区 Arrow、LZ4 和 zstd 特性时，FS 维护者重新验证两套依赖图及届时已交付的
授权、类型、位置、取消、查询和裁剪行为。通过后同一变更删除本地副本与根补丁。
缺失能力仍按各自的解码证据决定是否开放。
