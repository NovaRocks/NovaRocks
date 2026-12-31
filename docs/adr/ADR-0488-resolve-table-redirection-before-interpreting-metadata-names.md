---
id: ADR-0488
title: "Resolve table redirection before interpreting metadata names"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive and Iceberg catalog redirection"
  - "reference: Trino 484 MetadataManager, HiveMetadata and TrinoHiveCatalog"
related: [ADR-0292, ADR-0412, ADR-0484, ADR-0487]
code-anchors:
  - "novarocks/catalog/service/src/query_materializer/redirection.rs (resolve, Path)"
  - "novarocks/sql/planner/src/compiler/completion.rs (CatalogRelationNeed, CatalogRelationFact)"
  - "novarocks/connector/hive/src/discovery.rs (redirect_table)"
  - "novarocks/connector/iceberg/src/metadata.rs (redirect_table)"
---

## 问题

一个 HMS 库里有普通订单表和 Iceberg 退款表。如果用户通过 Hive 目录读取 `"refunds$snapshots"`，谁解释后缀、选择快照并检查权限？如何保证一次查询中的普通读取和元数据读取各自绑定正确的对象？

## 背景与执行事实

[Trino 484](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/metadata/MetadataManager.java#L2035-L2104) 逐个向连接器询问去向，把完整名称和版本交给最终目录。NovaRocks 在分析前收集关系请求，按请求身份接收答复。物理表、策略和 Worker 则依赖实际访问的目录代次。两个目录可以使用同一个 HMS 和不同的服务身份。

## 考虑过的选项

按来源提前把 `$partitions` 改写成 Iceberg 文件扫描，会让 Hive 失去解释自己系统表的机会。只把目标句柄交给原目录会混用会话、权限和文件凭据。按 SQL 文本替换目录则会错误处理别名、视图和同名关系。

## 裁决

- 两个方向独立配置，默认都关闭。每个连接器只决定下一跳。判断表型时可检查基表，转发仍带原库名和完整表名。系统库、视图和缺表不引发转发。来源的对象列表按来源目录的规则生成。
- FE 在原语句的请求控制下逐跳取得目录绑定，按该代次取会话覆盖。保留检查身份，按完整来源名和身份复用本语句已完成的解析。每跳只有目录变化，故同一路径重复目录即为环。遵循 484 的十轮上限，最后一轮必须取得终点。环、轮次耗尽及已指定的目标不存在报 `TABLE_REDIRECTION_ERROR`。服务失败和拒绝保留自身原因。
- 对可能转发的目录，编译器先保存完整 SQL 查找请求。最终目录解释元数据后缀与原版本请求。答复以来源请求归位，实际关系和扫描按目标身份核对。列权限、行过滤、掩码、统计、文件访问和 Worker 放置使用目标。直接查询和 EXPLAIN 沿用同一次绑定。SHOW COLUMNS 与 SHOW STATS 在各自原语句内调用同一解析入口。写入目标不经过这条路径。

## 接受的妥协（诚实记录）

开启转发后，查询可能多做一次查表。不同目录的观察之间没有原子快照。目录指错时，即使存在同名对象，也可能读到其他库的数据。部署方须核对两端的 HMS 目录名、表指针和实际快照。对已经选择的目标，加载失败直接返回，不再回到来源读取。

## 何时重新评估

新连接器需要更改库名或表名时，改用完整目标身份检查环路。新增跨语句缓存时，重新审核授权身份、目录代次与生效期限。
