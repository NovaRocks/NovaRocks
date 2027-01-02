---
id: ADR-0499
title: "Cache complete Hive listings and flush by scope"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive file status and explicit cache invalidation"
  - "reference: Trino 484 CachingDirectoryLister, TransactionScopeCachingDirectoryLister, FlushMetadataCacheProcedure and Partitions"
related: [ADR-0484, ADR-0489, ADR-0498]
code-anchors:
  - "novarocks/connector/hive/src/read/splits/cache.rs (DirectoryCache)"
  - "novarocks/connector/hive/src/read/splits/listing.rs (files)"
  - "novarocks/query/statements/src/sql/catalog_call.rs (bind_connector_procedure)"
  - "novarocks/connector/hive/src/cache/flush.rs (Catalog::flush)"
  - "tests/system-test-runner/src/scenarios/hive_cache_flush.rs (HiveCacheFlush)"
---

## 问题

分区可能存放在表根之外。两个整数分区 `p=007` 和 `p=7` 也可能分别位于 `run//17` 和 `run/17`。如何让新增文件在刷新后可见，同时保持流式枚举、访问权限和在途查询的独立性？

## 裁决

每次列举先通过本次请求的 `RoleStorage` 解析位置和权限。缓存由 FE 的安装实例持有，按表、原始前缀和递归方式区分。先查请求内的缓存，共享层只对显式启用且没有被排除的表生效。两层分别按保留字节估算容量。文件内容和访问凭据由原有读取路径处理。

未命中时边枚举边交付文件。只在最后一页正常结束后发布完整清单。取消、丢弃、出错和超出容量的枚举都不会发布部分结果。加载者只能替换自己取得且仍在缓存中的条目。清除条目后，即使原请求最后返回，也只能供原请求使用。Symlink 每次读取清单内容，若缓存的目标目录缺少清单中引用的路径，移除两层中的该目录，完整重列一次。

## 显式刷新

语句按绑定目录选择签名。Hive 要求命名参数，MySQL 的同名过程保持无参。检查调用者的过程执行权限后，按 SQL 书写顺序求值。没有元数据共享时，安装在 FE 的服务仍能执行刷新。

| 范围 | 对当前安装共享缓存的影响 |
|---|---|
| 无参 | 清除 HMS 与文件清单的全部条目 |
| 库和表 | 确认表存在，按 ADR-0498 移除相关元数据。分区表清除该表所有位置，非分区表只清除表位置 |
| 库、表和非空分区数组 | 按传入的列和值生成 HMS 名称，清除分区、统计和该表的分区过滤结果。用有序原值查分区，取得位置后只清该表对应目录 |

分区键名转为小写后转义，值保留原始拼写。首次失效前沿用语句发布授权，完成 HMS 失效后记录效果。定位没有结果时跳过目录，服务失败时保留原错误和已发生的效果。其他安装和已经取到结果的请求不强制重绑。

## 验证

`connector/hive-cache-flush` 在 1 FE 和 3 BE 上分别核对 HMS 调用、对象存储 LIST 和查询结果。暂停旧 LIST 的响应，在新清单发布后恢复，先后检查原查询及后续语句可见的行。
