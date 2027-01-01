---
id: ADR-0489
title: "Authorize Hive columns at the resolved table"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive read policies and visibility"
  - "reference: Trino 484 MetadataListing, AccessControlManager and SystemTableAwareAccessControl"
related: [ADR-0362, ADR-0420, ADR-0484, ADR-0488]
code-anchors:
  - "novarocks/connector/hive/src/properties.rs (Config)"
  - "novarocks/security/access-control-rules/src/manager.rs (AccessControlManager)"
  - "novarocks/query/statements/src/system_tables/metadata_provider.rs (emit_observed, ColumnBatch)"
  - "novarocks/connector/hive/src/metadata_table.rs (MetadataTable)"
---

## 问题

用户从 Iceberg 目录列举订单表。表实际由 Hive 提供，用户只获准读取日期。列清单、查询、统计和过程分别按哪个对象检查？一个普通表能否用元数据表的名字取得基表权限？

## 背景与执行事实

FE 已按目录句柄安装规则。系统先检查操作，目录可进一步限制。每一层可提供行过滤和列掩码。目录发现既有按名称查找的路径，也有按库列举的路径。来源的 HMS 摘要可以证明表名存在，不能说明目标的列及可见性。

## 考虑过的选项

- 只按来源筛列会把来源规则的权限移到目标上。
- 把列清单中的目录改为目标会使按来源限定的 JDBC 请求丢失结果。
- 按后缀直接替换全部检查对象会改变系统规则、过滤和掩码的匹配，还可能把普通表认成元数据表。

## 裁决

1. Hive 文件规则由协调端按原有目录策略装配、加载和刷新。Worker 校验模式与键的组合，无需解析私有规则来源。系统委派模式在系统判定之后不加目录限制。只读模式不允许调用刷新过程。所有模式均保留系统检查。
2. 先按来源过滤表名。列清单按实际目录分批过滤列，再以原目录名输出并对可见列从一编号。清单可省略无法完成重定向的条目，直接请求保留错误。SHOW COLUMNS 检查来源库存在性，按实际表检查显示权限。
3. 直接和重定向的读操作共用实际表、查询身份与策略表达式。各层行过滤先作用于原始关系，然后应用列掩码，同列重复掩码报错。过程权限独立于读表和展示定义的权限，在实参求值前检查。
4. 只有在连接器已绑定元数据关系时才能携带列权限来源。目录层的 SELECT、显示列和过滤列可以据此检查基表，传入的列仍来自当前关系。系统检查、筛表、过滤表达式和掩码保留实际名称。普通表路径拒绝占用保留名称的物理表。

## 接受的妥协（诚实记录）

相邻表若指向不同目录，列过滤批次会变小。按当前目录处理能保留输出顺序和原有批大小边界。元数据关系与缓存刷新先用受控授权请求验证，实际读者和缓存仍由各自模块接入。

## 何时重新评估

接入 Hive 元数据关系、缓存刷新、统计优化或新增跨目录对象时，重验显示、读取和过程的授权对象及拒绝后的外部请求。
