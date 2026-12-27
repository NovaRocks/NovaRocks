---
id: ADR-0336
title: "Reserve a worker file cache budget and allocate exact ranges in the owning service"
domain: [memory-governance, provider-spi]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0213, ADR-0247]
date: 2026-12-16
provenance:
  - "discussion: 2026-12-16 worker memory layout, range reuse and service attribution"
code-anchors:
  - "novarocks/resource/memory/src/protection.rs (WorkerMemoryLayout)"
  - "novarocks-server/library/src/composition/file_cache.rs (WorkerFileCache)"
  - "novarocks/storage/fs/src/cache/file_cache.rs (FileCache)"
  - "novarocks/storage/fs/src/physical_reader/chunk_reader.rs (BoundChunkReader)"
  - "novarocks/native-adapter/src/worker_metrics.rs (FileCacheSnapshot)"
---

## 问题

Worker 如何在查询之间复用文件内容，同时保证查询池容量可解释，逐出后仍被读者持有的字节也有明确归属？

## 背景与执行事实

[ADR-0318](ADR-0318-account-worker-memory-by-trino-query-hierarchy.md) 按节点、查询和 Task 计量。查询结束时，其他查询仍可能持有同一文件范围。索引只能决定下次能否找到这一范围，无法决定最后一个读者何时释放。区分以下三个量才能判断查询结束或缓存逐出能释放多少内存。

| 量 | 来源 | 含义 |
|---|---|---|
| C | WorkerMemoryLayout | 每个 BE 从池外独立预留的字节预算 |
| W | FileCache::indexed_bytes | 在索引内的键和副本保留容量之和，受 C 限制 |
| L | WorkerFileCache 的服务观察 | 原分配归属的有符号标记字节，覆盖在构造、已发布及逐出后仍持有的标记分配 |

## 考虑过的选项

- **沿用首个查询的存储（设计否决）**。省掉一次复制，但一个切片能长期保留整次合并读取的存储。首个查询无法独自释放这笔数据，错误归属也会影响查询压力判断。
- **给定默认比例（设计否决）**。省去部署选择，但头部预留和单查询上限之和已可达到进程上界。Trino 的低延迟元数据缓存默认值也无法说明 BE 的数据复用需求。
- **跨查询保存解码对象（成本否决）**。可省去重新解释 footer 的工作，但需长期持有整个对象图，并按解释政策和表示隔离。扫描内已有同源复用。Trino 的序列化 footer 缓存提供另一种选择，可节约读取并在每个读者内解码，此处待评估。
- **固定块（待评估）**。可以复用相邻范围，但扩大存储读取，并改变原有范围限额和合并决策。

## 裁决

1. **容量统一**。BE 的 `novarocks.runtime.cache.page-cache-capacity` 为非负整数字节，默认零。预检和启动复用同一布局。以进程上界 P 计算 headroom H 和单查询上限 Q，池容量为 P − H − C，要求 0 < Q ≤ P − H − C。Q 只作为上限。正容量启动须取得独立服务观察的完整覆盖，失败则拒绝启动。零容量和 FE 不创建服务。
2. **读者优先**。先验授权、绑定、活动状态和几何，再用完整预备范围或已有整文件缓冲。共享查找和填充分别取服务存在、原路径和会话三方许可的交集。会话两项默认允许。只有实际查找才记命中或未命中。禁止共享时沿用原小文件探测和直读。
3. **精确复用**。完整键含访问域、路径、文件大小、可选修改时间、起点与长度。只填单个精确读取，合并读取不拆填。命中移动至 LRU 尾端并返回别名。只填时不提升旧项。已发布键和在填键共用一把锁，同键只有登记者可在锁外复制，竞争者直接使用私有结果。取消、超时、拒绝和放弃均释放本次登记。超大项及可恢复的副本申请失败跳过填充，原读者的错误继续返回。
4. **由持有者分配**。私有读取和冷读交付留在原 Task。长期键、索引与独立副本在服务作用域内构造。入索引前按实际保留容量复核权重，拒绝项不逐出旧项。接纳时按 LRU 逐出至可容纳，离锁释放载荷。逐出立即扣 W，最后别名释放才归还原分配。禁止把服务作用域或锁带过存储等待。
5. **解释限于扫描**。部分替代 [ADR-0213](ADR-0213-iceberg-read-interpretation-and-current-write-authority.md) 与 [ADR-0247](ADR-0247-footer-derived-parquet-reader-representation.md) 的共享缓存条款。footer 及页索引读取绕过共享范围缓存，原扫描仍可复用检查结果。保留解释政策、身份核对、历史读取和当前写入权限，以及从验证后的 footer 推导表示的要求。
6. **直接采样**。服务关闭时 C 和 W 为零，L 和超额缺席。启用时超额取 max(L − C, 0)。物理校正使用同一布局和服务直接采样，抵扣 min(C, max(0, L))，超出部分仍计入池外用量。沿用 [ADR-0167](ADR-0167-size-banded-allocation-attribution.md) 的 512 B 标记边界，允许跨线程释放造成暂时负数。W 与 L 不能相加，也不能推断 RSS。

## 接受的妥协（诚实记录）

即使缓存为空，查询池也无法借用预留。冷读在复制时短暂保留两份数据，构造者和仍存活的别名可能使 L 超过 C。权重限制不能保证物理峰值。相邻范围不能互相命中，新的扫描可能重新读取并解释 footer。修改时间缺席时仍依赖访问域内原有的文件身份约定。

## 何时重新评估

当跨扫描 footer 的重复 I/O 或解码成本有测量依据时，比较序列化字节和按解释隔离的对象缓存。若相邻范围的复用收益足以抵消读放大，再按真实限额与合并策略评估固定块。若服务观察显示别名长期占用主导压力，需另行评估限制持有期限或回收的机制。
