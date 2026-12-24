---
id: ADR-0390
title: "Guard deep expressions by stack growth and a planning time limit"
domain: [sql-compiler, sql-language]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0153
    scope: "Only the limits of 262,144 expression nodes and 256 levels of expression depth in the M1 structural limits. Keep the single static completion and every other rule."
    link: "ADR-0153-completed-physical-plan-is-the-static-execution-authority.md"
related:
  - "ADR-0238-self-contained-expression-units-and-explicit-environments.md"
  - "ADR-0261-trino-sql-without-syntax-extensions.md"
  - "ADR-0298-bind-trino-session-properties-to-role-and-query-owners.md"
date: 2026-12-24
provenance:
  - "discussion: 2026-12-18 to 2026-12-24 deep expressions, name binding and planning time"
  - "reference: Trino 2162c006a717 and 484, Databend 38d782fa1357, DataFusion recursive_protection"
code-anchors:
  - "novarocks/sql/planner/src/analysis/walk.rs (walk_expression, walk_expression_observed)"
  - "novarocks/sql/planner/src/optimizer/scalar/walk.rs (walk_scalar)"
  - "novarocks/scalar/expression/src/evaluator/guarded.rs (drive_with_lexical)"
  - "novarocks/scalar/expression-types/src/control.rs (invocation)"
  - "novarocks/query/statements/src/cancellation/planning.rs (within_planning_limit)"
  - "novarocks/server/coordinator/src/connector/application.rs (until_stopped)"
  - "novarocks/sql/planner/src/analyzer/order_by.rs"
  - "novarocks/sql/planner/src/planner/logical/build/relation.rs"
---

## 问题

用户写出很深或很宽的表达式时，靠什么保证进程不崩溃、规划能停下来，而不误拒正常查询？

## 背景与执行事实

一条表达式从分析走到求值，要经过两类代码。

| 代码 | 调用深度由谁决定 | 怎样防止栈溢出 |
|---|---|---|
| FE 的分析、改写、降级和 EXPLAIN | 用户表达式的层数 | 递归环上有一个函数带 `#[recursive::recursive]`，栈快用完时换到新栈段 |
| 自动派生的复制、比较、格式化和析构 | 同上 | 由 `AstBox`、`AstVec` 等载体保护，深字段不能绕过它们 |
| BE 的编译和普通子表达式求值 | 不随层数增长 | 使用堆上的工作列表 |
| BE 的 lambda、正则后续实参、SQL/JSON 重入 | 嵌套的调用数 | 都经过 `drive_with_lexical`，在这一处保护 |

表达式的大小有两种来源。用户直接写出的部分与 SQL 长度成正比，已经由 `query.max-length` 约束。另一种来自引擎自己：把一个被引用多次的表达式复制到每个引用处。连续几层这样做，短 SQL 就能按指数增长。NovaRocks 曾在输出别名和 `FULL JOIN USING` 的公共列上这样做。

类型的嵌套深度是另一回事。它限制的是值的形状，见类型层各自的检查，本条不涉及。

## 考虑过的选项

- **保留层数和数量上限。设计否决。** 64、96、256、384 层和 65,536、262,144 项这些数字没有协议、格式或测量依据，会拒绝 Trino 能执行的查询。它们也没有防住崩溃，因为在检查之前的分析阶段就可能溢出。
- **把上限做成配置项。设计否决。** 用户无从判断该设多少，防崩溃仍要另外解决。
- **把 BE 的重入改写成可挂起、可恢复的状态机。设计否决。** 可以完全不换栈，但要重写三类函数的调用协议，并重新证明短路和首错顺序不变。查过的同类系统都没有这样做，Databend 的求值器就是递归加栈保护。
- **按需增长栈，用规划时间约束大计划，并在源头避免复制。采纳。** DataFusion、RisingWave 和 Databend 使用同一类栈保护，Trino 用规划时间限制兜底。

## 裁决

1. **深度不是拒绝理由。** 沿用户表达式的递归，要么带栈保护，要么改用工作列表，不得因为层数拒绝。只读遍历使用公用函数 `walk_expression` 和 `walk_scalar`，栈保护、检查点和提前停止都由它们提供。
2. **不把表达式复制到引用处。** 分析、规划和改写遇到被多次引用的表达式，要给它一个列或 `Let`，各处引用同一个定义。直接的列引用和常量除外。编译结果也不逐层保存完整的外层信息，否则大小按层数的平方增长。
3. **单元不设定义数和展开量上限。** 编号是受检的 `u32`，装不下时报资源错误。引用、作用域、无环和形状检查照旧，它们保证的是正确性。
4. **每一段规划都有时间限制。** `query.max-planning-time` 默认 10 分钟，从名字绑定和权限检查完成算起，到计划包冻结为止，包括等待统计和元数据的时间。由推进这段规划的流程负责开始和结束。新增一条规划流程时必须接入同一个计时函数，新增的长遍历必须有检查点。等待 Connector 的只读调用时要同时监听停止（`until_stopped`），到期后丢弃这次调用，不依赖每个 Connector 自己响应。会话属性按 ADR-0298 从启动配置继承。

名字解析按第 2 条确定，并与 Trino 一致。

5. **输出别名只在 `ORDER BY` 中可见。** `SELECT` 的其他项、`GROUP BY` 和 `HAVING` 读取 `FROM` 的列。
6. **排序键先绑定，再判断能否复用。** 每个名字先找输出列，再找 `FROM`。只有绑定到同一作用域的同一字段，并且表达式是确定性的，才复用已有的 `SELECT` 项。文本相同不算。聚合和 `grouping()` 在排序之前已经算完，参数里不能引用输出列。窗口函数在 `SELECT` 列之后计算，可以引用。
7. **`FULL JOIN USING` 的公共列只算一次。** 连接上方的投影产出这一列，后续连接和各子句都引用它。

## 接受的妥协（诚实记录）

- FE 没有单条查询的规划内存上限。某处违反第 2 条时，只能靠规划时间限制或取消停下，期间内存可能很高。
- 栈段由操作系统映射，不计入查询内存。映射失败时底层库直接 panic，不能变成查询错误。
- 规划超时是协作式的，何时停下取决于检查点有多密。
- 很深的重入如果逐行求值，每行都可能换栈，会比较慢。
- 有些写法不再可用，这会影响已有 SQL。`SELECT` 的后续列、`GROUP BY` 和 `HAVING` 不能引用别名。输出 `sum(v) AS v` 时不能再写 `ORDER BY sum(v)`，输出 `k` 时不能再写 `ORDER BY grouping(k)`。可以改用输出列名、输出位置或带表名的列。

## 何时重新评估

- 出现规划期间占用大量 FE 内存的真实查询，而且不是第 2 条被违反造成的，考虑单条查询的规划内存限制。
- 采样显示换栈占用了明显的执行时间时，为对应的重入单独设计批量求值。
- `recursive` 能把栈映射失败报告成错误时，改为让这条查询失败。
