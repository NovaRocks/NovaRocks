---
id: ADR-0484
title: "Bind Hive discovery to the installed catalog"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive catalog discovery and session binding"
related: [ADR-0292, ADR-0351, ADR-0481, ADR-0482]
code-anchors:
  - "novarocks/server/process/src/deployment_config/catalog_batch.rs (freeze_hive, prepare_hive)"
  - "novarocks/server/process/src/connector_manifest.rs (hive_factory, HiveSessionProperties)"
  - "novarocks/connector/hive/src/role.rs (Factory, Catalog)"
  - "novarocks/connector/hive/src/discovery.rs (ordinary, Catalog)"
  - "novarocks/connector/hive/src/columns.rs (bind)"
---

## 问题

一个 HMS 的两个目录都有 `sales.orders`。两个 SQL 用户通过同一固定 HMS 身份访问其中一个目录，允许看到的表和列不同。如何保证 BE 装载的目录与 FE 一致，并且每次展示的名称与列都服从原语句的授权和类型选择？

## 背景与执行事实

HMS 的 `get_table_meta` 能返回名称和种类，无须打开表位置。普通表、Iceberg 表和视图可以同时出现在同一个库中。另一种冲突出现在物理表本身就叫 `orders$properties` 时。若按基表授权，再打开这个对象，可能把访问 orders 的权限用到另一张表上。

[Trino 484 的普通表判断](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/HiveMetadata.java#L535-L559)先区分视图和其他表格式，然后排除占用系统表名的物理对象，再判断在线状态。[列构造](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/util/HiveUtil.java#L544-L575)分别处理数据列与分区键。

## 考虑过的选项

1. 每次列举都先绑定所有表。这样会为未获授权的对象取定义，损坏的定义还可能影响整个库。
2. 用固定 HMS 用户缓存最终可见列。相同 HMS 身份下的两个 SQL 用户可能有不同的可见范围，同一用户的两次请求也可能要求不同的时间精度。
3. 目录安装持有连接和缺省值，原语句按已绑定的目录取事实，再做权限与类型投影。采用此项。

## 裁决

根据 `connector.name` 选择声明。Hive 旧超时键同时设置连接和读取超时，展开后按正式名检查重复。两角色比较解析后的公开属性，包括 HMS 地址和命名空间。只有 FE 解析本机固定用户名、证书和私钥。它们不进入公开代次或 BE 请求。连接的 `set_ugi` 不改变系统授权所用的 SQL 身份。

按名列举只取概要。授权后的列请求才加载表。普通表判断排除其他格式、保留名称冲突、离线表和不能按普通文件处理的事务表。真实表占用非空基名加 `$partitions` 或 `$properties` 时返回 `HIVE_INVALID_METADATA`。未发起扫描时不提前解释 `object_not_readable`。表级定义错误可以在列清单中隔离，直接绑定保留原因。服务失败和目录权限错误沿原错误路径返回。

目录会话默认值来自本次安装。按语句的绑定代次解析 `timestamp_precision`。数据列保留文件顺序，分区键排在最后，时间戳分区键按毫秒解释。发现、读取和写入能力由各自的注册项决定。

## 接受的妥协（诚实记录）

列清单需要对通过权限检查的表逐个取定义，期间 HMS 可以发生变化。一次列举不提供跨表快照。两角色使用不同写法表达同义公开值时可能无法匹配，任务放置要求一致的公开定义。

## 何时重新评估

引入具名转发、普通视图或元数据表时复核最终对象的判型和授权。引入缓存或批量元数据时复核哪些原始事实可共享，以及观察期间的表删除与重建。
