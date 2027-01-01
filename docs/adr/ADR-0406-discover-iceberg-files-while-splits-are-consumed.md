---
id: ADR-0406
title: "Discover Iceberg files while their splits are consumed"
domain: [connector, iceberg]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0423
    scope: "The last ruling on complete discovery at open no longer applies to prepared refresh Delta. Ordinary scans and full file inventories keep their own rules."
    link: "ADR-0423-compare-iceberg-endpoints-once-and-recheck-frozen-descriptors.md"
  - id: ADR-0481
    scope: "What the first dynamic filter does after it has chosen the manifests. It also tests the partition of each file."
    link: "ADR-0481-wait-for-runtime-filters-once-before-the-first-split.md"
partially-supersedes:
  - id: ADR-0298
    scope: "The premise that an ordinary table scan reads every kept manifest before its first split exists, and that only static predicates may skip a manifest."
    link: "ADR-0298-iceberg-scans-prune-manifests-from-pinned-summaries.md"
related:
  - "ADR-0400-read-iceberg-manifests-in-parallel-per-catalog-generation.md"
  - "ADR-0399-let-the-execution-writer-own-split-assignment.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-25 lazy discovery, read-ahead window and dynamic manifest pruning"
  - "reference: Iceberg Java ParallelIterable and Trino 484 IcebergSplitSource"
code-anchors:
  - "novarocks/connector/iceberg/src/typed_read/manifest_split_source.rs (ManifestSplitSource, READY_FILE_LIMIT)"
  - "novarocks/connector/iceberg/src/read_snapshot/manifest_scan.rs (PinnedScan, ManifestReader)"
  - "novarocks/connector/iceberg/src/typed_boundary.rs (open_runtime_splits)"
---

## 问题

一次 Iceberg 扫描要读很多份清单时，FE 何时能交出第一批 split，后面的清单由谁推进、最多提前读多少？

## 背景与执行事实

| 事实 | 说明 |
|---|---|
| 删除要先读全 | 任何一份删除清单都可能作用于任何数据文件。交出一个文件之前，必须已经读完全部删除清单并建好索引。 |
| 数据清单互不依赖 | 继承起点写在清单列表里，一份数据清单读完就能独立产出文件。 |
| 取批是同步作业 | FE 对每个源同时最多有一个取批作业。源返回未就绪后，由它登记的唤醒触发下一次取批（ADR-0399）。 |
| 首次取批带着动态过滤 | FE 按等待期限决定何时发起首次取批，此时 Join 构建端的结果可能已经到达。 |
| 清单额度共用 | 同一 catalog 代次的扫描共用 `iceberg.split-manager-threads` 个槽位（ADR-0400）。 |

## 考虑过的选项

- **打开时读完全部清单（成本否决）。** 结构最简单，失败也最早。首批要等最后一份清单，时间随清单数增长，动态过滤到达时对象请求已经发完。逐文件核对完整清单的调用者继续使用它。
- **取一批读一份，不预读（设计否决）。** 内存最少。每次取批都要等一次对象存储往返，BE 会反复空等。
- **后台读到底，不设窗口（设计否决）。** 实现比有窗口的少一个判断。BE 消费慢时，FE 会积压整张表的文件元数据，与懒发现的目的相反。
- **按字节限制积压（待评估）。** 比文件数准确。Iceberg Java 按文件数限制，元数据记账已经如实反映实际字节，目前没有证据说明文件数不够用。

## 裁决

- **首次取批才开始读清单。** 打开扫描只核对列声明和固定快照。选清单、读删除、建索引、读数据清单依次推进，前三步没有完成时不交出任何文件。
- **数据清单边读边交。** 读完一份就能切出 split，文件次序因此取决于清单读完的先后。查询结果本来就不承诺次序，需要次序的调用者使用完整观察。
- **预读由槽位和积压共同限制。** 拿到槽位，且已读未切的文件少于 `READY_FILE_LIMIT`（30,000）时，才启动下一份。这个数取自 Iceberg Java 的 `ParallelIterable`，按它每个文件 500 字节的估计约 15 MB。到达界限后已启动的作业照常结束，所以实际积压可以多出这些作业的文件。
- **不占着槽位等消费者。** 源只在等槽位时保留排队位置。取批返回结果后放弃尚未到手的槽位，其他语句不必等一个没人来取的源。
- **动态过滤只裁一次清单。** 首次取批时，用当时的动态过滤与静态谓词一起按摘要裁剪。之后收窄的过滤继续作用于文件和 split，不回头重选清单。数据谓词从不跳过删除清单。
- **晚到的失败让语句失败。** 清单损坏或丢失可能在 BE 已经读过前面的 split 之后才发现。源返回错误后不再交出 split，写语句在提交之前失败，不产生快照。
- **关源等作业退出。** 关闭或失败时先通知所有在途作业停止，全部退出后关闭才算完成。
- **完整观察另走一条路径。** 物化视图的刷新输入和指定文件集合需要一次拿到全部文件，仍在打开时读完。

## 接受的妥协（诚实记录）

- 清单错误可能在 SELECT 已经返回部分行之后才出现。Trino 有同样的行为。
- 规划统计仍会读取全部清单，懒发现只缩短打开扫描到首批 split 的时间，不缩短规划。
- 删除清单很多的表，首批仍要等全部删除清单。
- 首次取批之后到达的动态过滤不能减少清单读取。
- 诊断中的清单计数在首次取批后才出现，提前结束的扫描可能看不到未读清单。

## 何时重新评估

- 单个文件的元数据明显大于估计，使积压占用成为 FE 内存的主要部分时，改为按字节限制。
- 测到动态过滤常在首次取批之后到达、且能排除大量清单时，评估对尚未启动的清单再裁一次。
- 规划统计改为按需读取后，重新测量首批 split 的时间由哪一步决定。
- Iceberg 提供按数据文件定位删除的索引时，评估不再等待全部删除清单。
