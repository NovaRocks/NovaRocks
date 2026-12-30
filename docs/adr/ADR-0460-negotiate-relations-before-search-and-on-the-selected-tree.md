---
id: ADR-0460
title: "Negotiate relations before search and on the selected tree"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 MYSQL-4 relational pushdown"
related: [ADR-0374, ADR-0420, ADR-0425, ADR-0459]
code-anchors:
  - "novarocks/connector/types/src/relation.rs (RelationOperation, RelationGuarantee)"
  - "novarocks/sql/planner/src/compiler/completion_driver/relations.rs (Batch, Pending)"
  - "novarocks/sql/planner/src/optimizer/extract.rs (split_origin)"
  - "novarocks/query/statements/src/connector_read_facts/negotiation/relations.rs (Planned)"
---

## 问题

两次订单扫描做左连接，再按客户计算平均值。协调节点何时可以请 Connector 执行整段操作？被保留的本地操作怎样拿到原来的列、顺序和分布？

## 背景与执行事实

访问检查、行过滤和掩码按引用生效。列名相同的两个输入可能并非同一值。列裁剪之后才能确认需要哪些值，成本搜索又可能将平均值拆成局部状态和全局合并。等到冻结扫描时只剩底层输入和物理中间列，已无法仅凭函数名确认整个计算。

## 考虑过的选项

- 让搜索逐个询问 Connector。这样会把外部调用引入纯计算，还要处理大量未选中的私有候选。
- 在选择连接顺序前合并所有可执行的表。这样会提前排除本地重排的候选。

## 裁决

1. 仅对声明能力的普通读取，在逻辑改写完成后提交单输入操作。每批按后序引用输入。合取项逐项答复，析取整体处理。只对精确执行的条件撤掉本地判断。余项会阻止上层操作跨越它。普通读取及最终绑定仍遵守必要投影。
2. 按绑定合并成本需求。只有可能比较收益的同目录连接新增远端统计理由。本句实时估计不进入版本统计缓存。第一轮得到的估计按实际位置参与本地搜索。未提供的估计可以保持未知。
3. 第二轮沿已选连接树处理相邻的连接和新暴露的单输入操作。拆分后的算子须能对应到同一获选输入的完整操作。属性补件在被替换的子树内消失，按留下的父要求补回分布与顺序，最终拓扑再放置运行时过滤。
4. 编译器只保存引用、位置、类型和保证。FE 持有同一语句的目录代次、会话和私有关系。仅最终读取进入原冻结入口。未选中的关系不打开页源。协议最多增加两轮固定补全。
5. 语句级 `allow_pushdown_into_connectors` 默认开启。关闭时保留必要列、内部计数列和本地过滤，不向 Connector 提交可选条件，也不为分批读取等待动态过滤。

## 接受的妥协（诚实记录）

本地成本比较不会为增加远端合并机会另选连接顺序。即便远端已经选出前 N 行，最终顺序仍由引擎保证。MySQL 方言按实际类型转换逐项决定能否执行。字符等值只作候选裁剪，舍入改变等值类、零日期改变空值时，保留原本地计算。对会在本地按步检查溢出的有符号整数求和，只有行数上限可证明中间状态能表示时才允许远端执行。

MySQL 对已授权基表按需读取当前统计。可用基数修正行数，索引首列和直方图提供列估计。展示和成本计算均不把零行估计作为跳过读取的依据。自动连接要求结果估计小于双方输入之和的指定倍数，缺估计时保留本地连接。首批等待允许来源指定默认上限，MySQL 使用自身请求的时长。显式 FE 上限对所有来源生效。取批时才冻结可用约束，后续反馈不重开扫描。

## 何时重新评估

实际 Connector 能报告原生物理属性、派生列成本或跨查询可复用的版本事实时，按可核实的事实调整属性或估计传递。
