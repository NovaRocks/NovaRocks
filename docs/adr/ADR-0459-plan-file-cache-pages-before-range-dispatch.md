---
id: ADR-0459
title: "Plan file cache pages before range dispatch"
domain: [provider-spi, connector]
status: active
supersedes: []
superseded-by: null
related: [ADR-0453, ADR-0454]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 filesystem page caching"
  - "reference: Trino 484 AlluxioBlob and AlluxioConfigurationFactory"
code-anchors:
  - "novarocks/storage/fs/src/file_system_cache/disk/request.rs (DiskScope)"
  - "novarocks/storage/fs/src/file_system_cache/disk/read.rs (PageRead)"
  - "novarocks/storage/fs/src/range_service.rs (plan_pages)"
  - "novarocks/storage/fs/src/file_system_cache/disk/entry.rs (Writing)"
  - "novarocks/storage/fs/src/file_system_cache/disk/store.rs (Directory)"
  - "novarocks/storage/fs/src/file_system_cache/disk/directories.rs (DiskStore)"
---

## 问题

一个读者只预留 16 MiB 目标，本地缓存按 15 MiB 页保存，原存储按 8 MiB 段执行。如何让它取得同一代的正确字节，避免分段造成重复回源，并在缓存不可用时继续读取？

## 背景与执行事实

[读者计量](ADR-0453-count-physical-input-at-reader-delivery.md)在接收时计新取得的字节。扩读属于回源。若从文件起点先切两段再各自对齐，第一段要读第一页，第二段要读前两页，总计 45 MiB。先合并到页界再切段只读 30 MiB。两种情况下，读者都只取得 16 MiB。

## 考虑过的选项

Trino 484 在本地连续前缀结束后补齐缺口。整块分配对齐缓冲再复制容易实现，但需要在已预留的目标之外保留另一份大块数据。让同键读者共用一次在途下载又会耦合不同查询的授权、撤销和失败。这里选择按一次原请求合并，独立请求可以重复下载。

## 裁决

1. **资格由绑定决定。** Connector 在查页前取得当前授权。目录代次、非秘密来源身份、访问域、实际位置、可信长度、文件代次、条件和页大小共同确定文件，再按页号取键。私有预取也核对实际位置。缺少代次证据时保留原始读取。回源沿原版本或强条件执行，条件失败直接返回。只在安装期可证明等价的页随该次安装使用。跨启动复用要求新绑定重新证明身份和代次，索引不能授予权限。
2. **先扣除私有输入。** 每个缺口只消费已核验的连续前缀。剩余区间在权限和目录容量允许时扩至页界，截到真实文件尾。合并后按现有来源和进程窗口派发。查页在窗口内、调度锁外运行，归还该槽后才调度后续源段。按流位置直接写入独占目标和可选临时页，段间可乱序完成。
3. **交付等待所有已选源段。** 包括只为补页的尾段。成功的源段独立计量。源错误、短读和取消不交付部分目标，也不冲销已经完成的回源。预取输入只在原读者首次消费时计入扫描和缓存交付，切片与别名不再累计。局部写入失败只放弃副本。源段退出时只把页写者与确认范围交给服务，服务可拒绝。发布和清理不持有读者缓冲。
4. **目录独立记账。** 每个配置目录只独占其下的 `.novarocks-pages-v1`。按可容纳该页的各目录容量分配归属。先预留正文长度，先逐出过期页，再按近期使用顺序回收。删除失败保留占用。放弃的临时文件与预留一并交还目录，下一次预留或盘点清理。长期索引由角色服务观测。压力下撤销填充并释放索引，恢复时逐目录盘点，停用后不重启。
5. **只识别自己的格式。** 文件名使用 `nr-page-` 加 16 个随机字母数字和 `.tmp` 或 `.page`。正文后附 69 字节尾部，含格式标志、键摘要、复用资格、正文长度、原写入时间及校验码。所有片段确认后才在同一目录原子发布，禁止覆盖其他写者。盘点读尾部，读取时校验完整正文。候选失效就按原绑定补读。重启和命中都不续期。目录不接管旧缓存、Alluxio 文件或无关文件。

## 接受的妥协（诚实记录）

按整页校验时，小切片也可能读完整个本地页。首个缺页后即使后面有热页也可能重复回源。目录顺序或容量变化后，未盘清的目录与已就绪的目录可能暂时各有一份副本，各按实际占用计费。查找只用一份已校验的结果。TTL 按秒舍入，有效期为零时跳过复用。这里交付文件层能力，角色注册和磁盘配置启用另行切换。

## 何时重新评估

若短文件索引、逐页文件数量、校验或同步分片写入在实测中限制吞吐，按实际目录负载评估合并存储、分块校验及可丢弃的异步填充。
