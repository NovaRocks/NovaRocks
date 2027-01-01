---
id: ADR-0485
title: "Carry complete Paimon SDK splits with frozen read recipes"
domain: [provider-spi, storage]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: approved PAI2-04 read-only split portability"
code-anchors:
  - "novarocks/connector/paimon/src/recipe.rs (PaimonReadView)"
  - "novarocks/connector/paimon/src/wire/read.rs (PORTABLE)"
  - "novarocks/connector/paimon/src/split_source.rs (Source)"
  - "novarocks/connector/paimon/src/restore.rs (open)"
  - "novarocks/server/process/src/deployment_config/catalog_batch/tests/paimon_split.rs (paimon_split_roundtrip)"
---

## 问题

FE 规划所见的逻辑 Schema 与数据快照的 Schema 可以不同。单个 DataSplit 又可能包含共同决定可见行的多个文件、索引选择与删除向量。任务传输需要保持这两种关系。

## 背景与执行事实

paimon-rust 0.6.0 RC2 的普通批读可以保留当前 Schema 并显式固定快照或空状态。Plan 公开所有权转移方法。DataSplit 的 serde 实现不保留运行中的授权。角色访问及资源约束见 ADR-0484。

## 考虑过的选项

旧逐文件 DTO 要求宿主理解每个新增的 SDK 字段，无法独立保证分组语义。在 BE 重做规划会重新观察远端状态。两者都会扩大宿主承担的表格式责任。

## 裁决

- FE 一次捕获、按扫描冻结。传输目录版本、身份、位置、分支、未经注入选择器的逻辑定义、完整快照或空状态和投影顺序。以初次编码的字节计算配方摘要，转发时保留同一份字节。
- 私有 protobuf 第 2 版区分配方与完整分片。1 至 12 号字段保留。表示标识记录 SDK 来源、特性、Arrow 代次、补丁和 serde 版本。拒绝旧协议、活动授权、非有限分数及错误绑定。解码先检查结构预算，再还原 SDK 对象。
- FE 首次轮询启动一次 SDK 规划，按请求条数派发完整分片。RPC 按实际公共封装长度定价，单个单元超限时拒绝。关闭丢弃尚未交付的计划。只有自然结束才能证明已消费。
- BE 先校验角色目录、配方、字段、快照和位置，才用本地 I/O 与内存授权创建读取流。原目标重发使用同一批字节。无写权限、跨节点接管或运行时授权转发。

## 接受的妥协（诚实记录）

JSON 增加了二进制字段体积。首批前 SDK 已生成完整计划。持有量按分片结构和编码估算，不含 SDK 规划临时分配，不能视为进程内存峰值。小样本与多分片的真实回放属于显式重项，默认 CI 不能代替它。生产页流接入由后续阶段完成。

## 何时重新评估

SDK 来源、特性、补丁、serde 形状或宿主预算变化时，复查表示标识、敏感字段与分片等价性，复跑同一输入跨进程恢复、容量边界与退出测试。滚动混用不提供旧协议回退。
