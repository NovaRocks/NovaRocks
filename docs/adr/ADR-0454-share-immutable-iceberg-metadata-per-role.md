---
id: ADR-0454
title: "Share immutable Iceberg metadata per role"
domain: [catalog, connector, configuration]
status: active
supersedes: []
superseded-by: null
related: [ADR-0292, ADR-0453]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Iceberg metadata caching"
  - "reference: Trino 484 CacheManagerRegistry, FileSystemModule and MemoryBlobCacheConfig"
code-anchors:
  - "novarocks/server/process/src/deployment_config/cache_managers.rs (PreparedCacheManagers)"
  - "novarocks/storage/fs/src/file_system_cache/source.rs (MemoryScope)"
  - "novarocks/connector/iceberg/src/fs_io/metadata_input.rs (PreparedRead)"
---

## 问题

连续规划同一张 Iceberg 表时，多次读取相同的清单列表、清单和统计文件。服务端若只检查管理器文件能否打开，用户无法判断配置是否生效。按目录分别保留副本还会放大节点的内存预算。

## 决定

角色准备时按 Trino 484 的顺序加载所选配置。每个角色启动时拥有一份内存服务，未显式指定时自动安装。容量缺省按该角色进程内存上界的百分之二向下取整。目录定义只声明选择，管理器自身的配置和凭据留在本机。BE 的扫描仍沿用原有策略。

每次规划仍观察表的当前或历史快照。FE 只对本次元数据图中的不可变文件复用完整内容。REST 内联响应、存在性检查和发布核实仍走原路径。只读 HMS 沿用目录级存储授权和原有的请求边界。

物化目录时创建独立的共享范围。它随原目录绑定克隆，重新装载时即使公开版本相同，也不能继承另一次端点和权限选择。索引再区分访问域和完整位置。解析和临时授权成功后才能查找。原 SDK 每次创建输入时保留自己的准备状态，读者在长度观察、预留与正文交付间只持有这一份已授权副本。缺失时沿用同一原读源，整份成功后方可填充。写入及删除收尾尽力使相应条目失效。

## 结果

共享服务按键及保留内容计量，按最近使用顺序逐出，命中不推迟到期。逐出无法回收仍在使用的读者引用。不同请求各自承担取消与超时，允许冷读并发回源。FE 规划的命中和实际回源独立观察，不消耗 BE 的语句物理扫描额度。目录可共享容量，也会互相逐出。重启后内存冷读。
