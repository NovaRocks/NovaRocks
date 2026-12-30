---
id: ADR-0460
title: "Select Iceberg file caches per catalog"
domain: [connector, provider-spi]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0336
    scope: "Replace exact ranges and the dedicated Worker reservation. Preserve interpretation boundaries."
    link: "ADR-0336-worker-file-cache-budget-and-ownership.md"
related: [ADR-0453, ADR-0459]
date: 2026-12-30
provenance:
  - "discussion: Iceberg file system caching and physical scan quotas"
  - "reference: Trino 484 AlluxioFileSystemCache, IcebergConfig, IcebergPageSource"
code-anchors:
  - "novarocks/server/process/src/deployment_config/cache_managers/disk.rs (prepare)"
  - "novarocks/connector/iceberg/src/catalog_config.rs (IcebergCacheConfig::select)"
  - "novarocks/connector/iceberg/src/access_binding.rs (IcebergReadBinding::with_cache_policy)"
  - "novarocks/server/process/src/composition.rs (install_cache_managers)"
  - "novarocks/resource/memory/src/protection.rs (WorkerMemoryLayout)"
  - "novarocks/storage/fs/src/file_system_cache/disk/directories.rs (DiskStore::set_pressure)"
---

## 问题

用户按 Iceberg 目录启用 Trino 文件缓存时，哪些节点缓存哪些字节，怎样维持访问隔离并计算查询可用内存？

## 背景与执行事实

[ADR-0336](ADR-0336-worker-file-cache-budget-and-ownership.md) 让 Worker 共享精确范围，BE 在内存池外预留副本。相邻列、合并范围和不同读者请求同一页时，精确范围的边界往往不同。按页保存到节点磁盘后，磁盘容量与常驻内存之间没有固定比例。

## 考虑过的选项

同时在内存和磁盘层保存同一目录的元数据会给容量、失效和冷热诊断引入两份状态。沿用按查询下发的缓存开关会在本机目录策略之外再引入一套覆盖规则。采用 Trino 484 的目录选择，供给能力由各角色分别核实。

## 裁决

1. **先选目录，再选本机服务。** FE 和 BE 各自装配管理器。`fs.cache.enabled=true` 要求本机有 `alluxio` 管理器，包括有效 TTL 为零的情形。否则仅 FE 按 `iceberg.metadata-cache.enabled` 选择[元数据内存缓存](ADR-0454-share-immutable-iceberg-metadata-per-role.md)，默认开启。开发目录和静态目录使用相同的选择函数。会话和任务不再下发查询级缓存策略。
2. **授权在查页之前。** 当前角色持有凭据。临时材料获取失败沿原路径结束。只有非秘密身份和文件代次都可重新证明时才允许跨启动使用。凭据绑定的安装每次取得独立身份，页键不含凭据及其摘要。当前表观察决定可读的元数据，REST 内联结果没有文件读取。数据、删除容器和清单各取自身的事实，缺少原存活事实的删除事件直读。
3. **共享原始字节。** 按 [ADR-0459](ADR-0459-plan-file-cache-pages-before-range-dispatch.md) 从同一来源读取页，保留私有预取的优先权。Parquet、ORC 解释和删除适用性继续归原读者。源错误原样失败。本地副本异常只使所需缺口重新访问该代来源。按 [ADR-0453](ADR-0453-count-physical-input-at-reader-delivery.md) 计读者物理输入，缓存交付和回源另计。
4. **配额与内存。** 每个 BE 的基准池等于进程上界减 headroom，单查询上限必须为正且能放入池。进程压力校正只从活跃量扣除估算的查询实占。BE 在原回收条件命中时收缩索引，正常采样后可恢复。两端申请可选索引容量失败时释放该目录索引，后续读取可以发起重新盘点。排空停止填充与盘点，已开始的读取沿原期限退出。

## 接受的妥协（诚实记录）

同一文件的多个读者可以重复回源。跨启动只能识别部分访问身份。进程实际用量包括索引和暂存，部署仍须考虑池外压力。磁盘额度按各目录独立配置，同一文件系统上的多个目录可能合计超出剩余空间。缓存选择不保证下次查询落在同一进程。

## 何时重新评估

若观察到条件读取的请求成本、索引恢复时间或回源放大持续主导查询延迟，以实际端点请求和逐节点命中数据重新评估。扩展跨启动身份前先明确凭据提供者能够证明的访问范围。
