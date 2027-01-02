---
id: ADR-0498
title: "Cache Hive observations per request and installation"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive metadata, column coverage and invalidation"
  - "reference: Trino 484 CachingHiveMetastore, CachingHiveMetastoreConfig and HivePartitionName"
related: [ADR-0414, ADR-0481, ADR-0482, ADR-0484, ADR-0490]
code-anchors:
  - "novarocks/connector/hive/src/role.rs (Factory)"
  - "novarocks/connector/hive/src/cache.rs (Metastore)"
  - "novarocks/connector/hive/src/cache/entry.rs (Slot)"
  - "novarocks/connector/hive/src/cache/statistics.rs (Coverage)"
  - "tests/system-test-runner/src/scenarios/hive_hms_cache.rs"
---

## 问题

两个目录可以使用同一个 HMS 和同一个表名。外部程序更新分区后，新语句什么时候能够看到变更？一个旧的批量读取在失效后返回，能否影响后来读取的分区？

## 裁决

每次 FE 安装一个 Hive 目录就创建一个 `Metastore`。请求内的原始观察由 `ConnectorRequestScope` 按本次安装身份区分。跨请求的缓存只由当前安装持有。显式要求在外部效果后重新取证的请求直接读 HMS。Iceberg 继续独立使用原始客户端。各次访问重新应用用户权限、过滤、投影和类型解释。

同一请求可以复用每类最多 1000 项的结果，包括明确的缺失。跨请求的容量默认每类 20000 项，普通元数据有效期默认零。统计有效期默认取普通有效期与五分钟中的较大值。统计只覆盖已经取得或按设置记录为缺失的列。表统计补取尚未覆盖的列，分区统计只向 HMS 批取覆盖不足的分区。分区缓存开关同时作用于分区名、详情和统计。失败和取消不产生缺失记录。

有效期从写入时开始，访问只改变淘汰顺序。刷新间隔短于有效期时，单键命中可以触发后台刷新。表统计刷新只取已覆盖的列。批取的分区详情和分区统计到期后按需装载。安装实例持有刷新作业集，在提交时收取已完成作业，卸载时中止剩余作业。刷新沿用请求的停止、截止时间和 HMS 准入。并发已满时让后续访问再试，失败不会延长有效期。

## 失效与在途读取

| 范围 | 当前安装移除的条目 |
| --- | --- |
| 目录 | 全部共享条目 |
| 表 | 单表描述和统计、该表的分区过滤结果、详情和统计、所属库的表名清单，以及按参数检索的名称清单 |
| 分区 | 当前表全部分区过滤结果，以及原名匹配的分区详情和统计 |

过滤键保留有序列名、压缩条件和实际 HMS 请求。分区详情键按表与有序原始值判等，按名取得的条目另存原名。按值取得的条目没有原名。`p=007` 与 `p=7` 在 SQL 中可能相等，在这里是两个分区。

发起读取前先取得每个键对应的条目。失效或驱逐会断开条目与缓存的联系。迟到的装载只填入原条目，原请求可以取得旧值。同批未失效的分区仍正常填入。后台刷新只有在缓存仍持有原条目且未过期时才能替换它。已取得的查询内观察不随共享失效撤销。不同对象之间没有一致快照，不同协调器之间也不广播失效。

## 依据与验证

参照 Trino 484 的[事务内与共享缓存](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/lib/trino-metastore/src/main/java/io/trino/metastore/cache/CachingHiveMetastore.java#L135-L216)和[分区身份](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/lib/trino-metastore/src/main/java/io/trino/metastore/cache/HivePartitionName.java#L85-L104)。模块测试用可控时钟和被阻塞的装载区分过期、更新和失效。分布式场景在同一 HMS 上交叉使用多个目录，记录实际方法调用、查询结果和拒绝后的存储访问。
