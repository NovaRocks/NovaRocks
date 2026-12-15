---
id: ADR-0328
title: "Resolve numeric and temporal arithmetic together and retire internal binary wide arithmetic"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0250
    scope: "Decision 4 on keeping binary arithmetic for internal wide integers. The numeric, comparison and wire contracts remain in force."
date: 2026-12-14
provenance:
  - "discussion: 2026-12-14 arithmetic selection, source admission and internal integer consumers"
code-anchors:
  - "novarocks/scalar/builtin-functions/src/lib.rs (contribute_builtin_functions)"
  - "novarocks/scalar/numeric-functions/src/arithmetic.rs (register_binary)"
  - "novarocks/scalar/temporal-functions/src/arithmetic.rs (contribute)"
  - "novarocks/sql/planner/src/analyzer/resolve_from.rs (register_retired_fields)"
  - "novarocks/sql/planner/src/analyzer/scope.rs (check_read_column)"
  - "novarocks/sql/planner/src/planner/imv_rewrite/aggregate_rewrite.rs (merged_state_expr)"
---

## 问题

同一个算术符号既能计算数字又能移动日期或时间时，怎样选择重载？内部仍须识别的宽整数在哪些位置可以参与运算？

## 背景与执行事实

`NULL` 不能单独决定运算所属的类型族。例如 `DATE '2025-01-01' + NULL` 需要考虑区间候选。先按一个操作数选择目录会漏掉候选，也可能让两个本应竞争的重载各自胜出。Trino 484 对 `-NULL` 报歧义，对 `NULL % NULL` 给出 TINYINT 的空值。

| 输入来源 | 可以得到的身份与用途 |
|---|---|
| SQL 字面量与参数 | 整数字面量按值产生 INTEGER 或 BIGINT。参数按原表达式分析。SQL 类型声明不接受 LARGEINT。 |
| Iceberg 字段 | Provider 记录退役字段的原 ID 和路径。普通表和增量表函数都从同一份声明建立作用域，引用路径决定是否拒绝。 |
| 私有聚合与增量维护 | 聚合终结函数可用具有原输入类型的零值传递类型。撤回计数的已有值和增量以非空 BIGINT 相加。两者均不需要 LARGEINT 二元算术。 |
| 已冻结的调用 | 编译器核对原函数、重载、形参及结果。旧调用不能让已退役的重载重新进入安装目录。 |

## 考虑过的选项

- **按操作数预选数值或时间目录。设计否决。** 分支局部可以独立演进，但 UNKNOWN、时间精度和区间限定符需要在同一组候选中决定。手写补充歧义会使 SQL 与表达式入口产生不同选择。
- **按固定宽度恢复内部整数。设计否决。** 16 字节也能表示 UUID 和普通定长二进制。按物理布局推断逻辑身份会让本不属于整数的值进入算术。
- **继续维护仅供内部宽整数的二元重载。成本否决。** 这能让人工构造的内部调用继续使用原键。现有生产入口没有相应需求，却要单独维护整数、浮点和混合十进制的结果推导、执行及重放。
- **按运算符合并重载，分别保留有调用方的内部能力。采用。** 安装按符号提供完整候选，来源准入和各类运算独立判断。

## 裁决

1. **同一符号共用一次选择。** 数值包先于时间包贡献。两个包向相同的加、减、乘、除、取负身份登记各自的签名和效应。取余与公开的 `mod` 保留各自身份。SQL 与表达式文本都按原实参进入共享选择，限定日期差保留显式转换。冻结后只校验原选择。
2. **按字段路径拒绝。** 普通表和 `__nr_ivm_delta` 把退役路径登记在对应的原 ColumnId 上。引用该字段、其父结构或后代时，在运算符选择前报告 `NOT_SUPPORTED`。允许使用同表的正常兄弟字段。
3. **按运算保留内部身份。** 移除加、减、乘、除、取余的五个隐藏宽整数重载。逻辑 LARGEINT 的一元取负、比较、转换和聚合仍按各自声明判断。保留存储和 wire 类型。普通裸 NULL 不引入内部整数候选。
4. **按实际值域使用证明。** 消除整数溢出风险需要表达式、形参、结果和参与求界的常量与转换均具有相应的有符号整数语义。区间即使共用物理载体也不满足该条件。连接提键的错误时机继续遵循 [ADR-0327](ADR-0327-separate-predicate-movement-from-scan-constraints.md)。

## 接受的妥协（诚实记录）

函数包的相对顺序影响互相适用的重载。调整顺序要核对实际选择和歧义候选。旧冻结身份不提供别名，依赖失效键的聚合物化视图按 [ADR-0322](ADR-0322-author-scalar-functions-through-one-registration.md) 的规则处理。内部构造器即使已经持有逻辑 LARGEINT，也不能再请求上述五种二元运算。

## 何时重新评估

出现需要内部宽整数二元运算的可达生产调用，或 SQL 重新开放该类型时，先确认值的实际来源、结果精度、溢出和转换要求，再评估对应重载与重放成本。新增算术族或改变候选顺序时，复核 UNKNOWN、两侧方向、日期时间精度与区间限定符。新增表函数读取路径时，检查它是否延续原字段的退役信息。
