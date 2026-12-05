---
id: ADR-0301
title: "Iceberg managed files own exclusive object keys"
domain: [provider-spi, connector, iceberg]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0228
    scope: "Conditional writes and creation marker attribution for managed object output; actual upload exit and position-effect rules remain active."
    link: "ADR-0228-iceberg-position-delete-materialization.md"
related: [ADR-0171, ADR-0196, ADR-0234, ADR-0262]
date: 2026-12-05
provenance:
  - "discussion: 2026-12-05 exclusive managed output and exact object recovery"
code-anchors:
  - "novarocks/connector/iceberg/src/commit/data_writer/staged_paths.rs (StagedPathJournal)"
  - "novarocks/connector/iceberg/src/fs_io/managed_create.rs (ManagedFileWrite)"
  - "novarocks/connector/iceberg/src/commit/write_stack/receiving/validation.rs (FragmentAdmission)"
---

## 问题

Iceberg 的多个写者如何在同一 warehouse 分配不可变文件，在上传结果不明时核定归属，并把准确的清理责任交给发布方？

## 背景与执行事实

Parquet 和 Puffin 的物理键可由实际 writer 自行选择。一个 writer 的滚动文件各有独立的分配记录，多个 DV 可以共享一个 Puffin 与同一份物理回执。Hadoop 的 `vN.metadata.json` 固定版本槽由目录协议决定，沿 [ADR-0196](ADR-0196-hadoop-test-catalog-complete-version-installation.md) 安装。

受管文件已经写成时，客户端仍可能丢失单次 PUT 或 multipart Complete 应答。Complete 重试可能得到 `NoSuchUpload`。原上传退出只回答该上传是否已收束，完整对象内容仍须单独确认。

## 考虑过的选项

- 受管输出使用条件写及创建标记。设计否决。受管文件的唯一性可以在写入者分配时完成，依赖各对象服务的条件分段语义与用户元数据保留会把能力要求带进每次写入。
- 独占键、普通写和精确读回。采纳。普通重试沿用原键与字节，结果未明时根据同一分配记录和当前对象内容结算。
- 精确读优先按历史版本 ID。设计否决。支持的物理键在整个生命周期内保持不可变，恢复读取当前可见对象即可。历史版本读取需要额外权限，并会引入不同的逻辑删除语义。

## 裁决

1. **每个物理文件单独分配。** writer 实例取得独立命名空间，文件序号参与最终键。原 journal 在打开前记下最终物理键与从原写入上下文、路径和格式派生的身份。同一键只允许原写者重发相同字节。替换 attempt 或重开 writer 分配新键。
2. **只认可完整写与实际退出。** 对象使用普通 PUT 或 multipart。正常关闭通过实际退出核对后封存回执。不明结果在原分配有效且上传退出获证后，以 HEAD 返回的 ETag 发起 `If-Match` GET，流式核对全部字节的长度与 SHA-256。缺少 ETag、对象缺失、精确读失败及失去恢复权限时保留未证实状态。内容不符返回数据错误并保留对象。
3. **回执随物理键核对。** 回执保留实际 writer、派生身份、长度和内容摘要。FE 重算身份并要求同一路径的回执一致。多个 Puffin 引用共用同一份事实。`create_id` 与创建标记退役，原 wire 字段保留编号。
4. **原操作控制清理。** 只清理原责任链中确认属于自己且允许删除的键。上传退出未证实、归属未证实或发布未知时保留对象。LocalFS 继续私有临时文件和 inode 原子安装，固定版本槽继续走目录条件安装。

## 接受的妥协

warehouse 允许其他引擎选择新键追加。已分配键从打开到合法回收须保持不可变，外部原位替换超出归属恢复合同。版本桶删除只影响当前路径可见性，历史版本和 delete marker 由桶生命周期管理。

## 何时重新评估

- 若业务要求原位替换受管键，应重新定义可证明的 writer 身份和读取代际，再评估恢复与删除权限。
- 若需要由产品负责历史对象物理清理，先建立版本身份到写入及发布责任的准确关联。
