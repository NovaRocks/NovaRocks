---
id: ADR-0422
title: "Select regexp programs by bound operation"
domain: [sql-language, sql-compiler, expression-evaluation]
status: active
supersedes: []
superseded-by: null
related: [ADR-0257]
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 Trino 484 pattern domains, cancellation and split output"
code-anchors:
  - "novarocks/scalar/string-functions/src/regexp/f10.rs (PatternDomain)"
  - "novarocks/scalar/string-functions/src/regexp/f10/batch.rs (RegexpOperation::domain)"
  - "novarocks/scalar/string-functions/src/regexp/f10/search/joni.rs (JoniRegexpSearch)"
  - "novarocks/scalar/functions/src/kernel_control.rs (RegexpPhase)"
---

## 问题

多个已绑定操作共用正则求值和缓存时，如何为各自允许的语法选择执行程序，保留首选匹配、错误顺序与原语句的停止能力？

## 背景与执行事实

[ADR-0257](ADR-0257-ordered-regexp-evaluation-and-resource-ownership.md) 确立按需转换模式、按原选中行报告错误和按原宿主计量。相同的模式文本在不同操作下可能有不同结果。对 `aaab` 使用 `a{2,4}` 时，谓词得到 true，拆分得到空串和 b，计数仍报能力拒绝。

| 归属 | 不变量 |
|---|---|
| `RegexpOperation::domain` | 谓词与拆分使用 Trino 484 的 Airlift Joni 2.1.5.3 语义。计数、定位、提取、全部提取与替换保留原有语法子集 |
| `PatternPrograms` | 每批固定操作域和 CHAR 补位宽度，只有在这两个条件固定后，才可按文本复用编译结果与诊断 |
| `SpanSearch` | 首个匹配按原串字节定位。拆分共享零宽推进和原行事务，捕获不进入输出数组 |

## 考虑过的选项

- 设计否决。把同一程序点和输入位置的路径全部去重，会丢失后续反向引用需要的捕获及可空循环的进展。
- 设计否决。只在外部库的整次匹配前后检查取消，无法中止正在进行的长回溯，或准确归还其临时内存。
- 采用分域编译。普通模式在证明词法与匹配次序等价时保留有序图。其余模式由独立的指令程序解释，代价是需要持续核对两个执行器的交集。

## 裁决

1. 由字符串族消费已选重载。表达式层维持按需实参顺序。任何缓存命中都不能扩大操作接受的语法。宿主失败必须直接传播。
2. 只有无捕获依赖且循环每次成功均消费输入等条件成立时，才可用线性状态去重。扩展程序显式保存备选、捕获撤销记录、断言和重复进度。与 JSON 路径只共享固定的 JCodings 字符表和查表方法。
3. 编译、比较、恢复备选和扩容复制均使用原宿主的工作检查与容量计量。编译节点、线性搜索的源字节位置、单次搜索恢复备选的次数分开观察。验证中断应定位至同一 Task，核对原失败、实际退出及许可结算。
4. 原始字节转义可匹配一个码点的一部分。只有完整的 UTF-8 字段才能借用为 Arrow 字符串。遇到不可表示的字段时撤回当前行，按可由 TRY 捕获的行数据错误报告。

## 接受的妥协

复杂分支的回溯成本可能随输入长度呈指数增长，执行受原查询的资源、取消与期限约束。Trino 的 Slice 可携带无效 UTF-8，NovaRocks 的 VARCHAR 不能表示该值。对这种拆分返回 INVALID_FUNCTION_ARGUMENT，布尔匹配仍按实际命中判断。

## 何时重新评估

新增操作域、升级参考版本或引入新匹配实现时，重新核对公开语法、首选跨度、缓存双向隔离及中断清理。若 SQL 类型系统能保留原始字节字符串，重新审视拆分输出的表示边界。
