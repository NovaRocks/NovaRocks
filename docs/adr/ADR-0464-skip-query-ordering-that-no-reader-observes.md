---
id: ADR-0464
title: "Skip query ordering that no reader observes"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 redundant query ordering, aligned with Trino 484 skip-redundant-sort"
related: [ADR-0241, ADR-0298, ADR-0407, ADR-0431]
code-anchors:
  - "novarocks/sql/planner/src/analysis/mod.rs (ResolvedQuery::redundant_order_by)"
  - "novarocks/sql/planner/src/compiler/mod.rs (SqlQueryRootUse)"
  - "novarocks/sql/planner/src/planner/logical/build/query.rs (apply_query_modifiers)"
  - "novarocks/query/table-write/src/execution/planning_cpu.rs (WriteSourceCompilation)"
---

## 问题

查询里写了 `ORDER BY`，什么时候必须真的排序，由谁决定可以不排？

## 背景与执行事实

- SQL 中关系没有顺序。子查询、视图和表的读者不能依赖里层写过的 `ORDER BY`。
- 同一查询层的 `LIMIT`、`OFFSET`、`FETCH` 依靠该层的排序选行，这时排序会改变结果集合。
- 全局排序要把输入汇总到一个实例，代价远高于它外面的过滤或聚合。
- 语句结果的最外层排序由客户端观察。`INSERT` 和 `CTAS` 的源查询也处在最外层，但行写进表后没有顺序。
- `ORDER BY count(*)` 会让没有分组的查询成为全局聚合。排序键仍要分析，否则行数会变。
- Trino 484 在分析时记录冗余排序，由 `optimizer.skip-redundant-sort` 和会话属性 `skip_redundant_sort` 控制，默认开启。

## 考虑过的选项

- **在优化器中删除上层不需要顺序的 Sort，设计否决。** 到了计划树上，已经分不清排序是用户写的、`LIMIT` 要的还是窗口要的，每条规则都要重新证明。
- **在解析后删掉 `ORDER BY` 语法，设计否决。** 排序键中的列、权限和错误会一起消失，全局聚合也会变成逐行查询。
- **根据写入编译意图或有无赋值推断根是不是写入源，设计否决。** `MERGE`、`UPDATE` 与 `INSERT` 共用写入编译，物化视图刷新也写表，推断会随调用方式变化。
- **分析时逐层标记，逻辑规划时按已冻结的开关决定，采用。** 与 Trino 的分工相同。

## 裁决

1. **冗余按查询层判断。** 一层有 `ORDER BY`，没有写 `LIMIT`、`OFFSET` 或 `FETCH`，又不是可观察的根，它的排序就是冗余的。只看语法，`LIMIT ALL` 和 `OFFSET 0` 也算写了。
2. **根的用途由调用者说明。** 默认是结果。只有 `INSERT` 和 `CTAS` 的源声明为写入源，包括对它们的 `EXPLAIN`。`MERGE`、`UPDATE`、`DELETE`、物化视图刷新和展开视图时的定义查询使用默认值，与 Trino 一致。
3. **标记不影响分析。** 排序键照常绑定、检查权限和报告分析错误，开关不改变这些结果。
4. **只在逻辑规划的一处消除。** 建立查询修饰时同时看标记和本句冻结的开关。跳过排序后，只供排序键使用的列由普通的列裁剪去掉。后面的规则、统计和执行都不需要知道这件事。
5. **参数沿用 Trino。** 部署键、会话属性、默认值和语句级覆盖都用 Trino 的名字和含义。

## 接受的妥协（诚实记录）

- 依赖子查询输出次序的旧 SQL 会看到不同的次序，例如 `array_agg(id)` 套在有序子查询外面。应把顺序写在使用它的地方，如 `array_agg(id ORDER BY id)`，或临时关闭开关。
- 写入源的排序不再顺带把输入汇总到一个写者。文件数量由写入并发和表的分区决定。
- 被跳过的排序键不再求值，只在求值时出现的错误不会报告。Trino 相同。
- Trino 会给出 `REDUNDANT_ORDER_BY` 警告。语句协议目前没有分析警告的通道，这里不单独为它建立。
- 视图和物化视图定义最外层的排序仍会执行，虽然读者不能依赖这个顺序。

## 何时重新评估

- 语句协议支持分析警告时，补上 `REDUNDANT_ORDER_BY`。
- 写入开始利用源查询的顺序时，例如按它排列文件，重新判断写入源的规则。
- Trino 改变根的判断范围时，对照后再调整。
