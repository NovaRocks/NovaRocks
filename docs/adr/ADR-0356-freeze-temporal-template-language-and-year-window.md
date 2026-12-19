---
id: ADR-0356
title: "Freeze the language and year window for temporal templates"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
date: 2026-12-19
provenance:
  - "discussion: 2026-12-19 statement-scoped temporal templates and Trino 484 compatibility"
code-anchors:
  - "novarocks/query/statements/src/sql/session.rs (temporal_locale)"
  - "novarocks/scalar/types/src/semantics.rs (TemporalLocale)"
  - "novarocks/scalar/temporal-functions/src/pattern.rs (contribute)"
  - "novarocks/scalar/temporal-functions/src/pattern/parse.rs (Context::new)"
  - "novarocks/scalar/temporal-functions/temporal-labels/ExportPatternLabels.java (ExportPatternLabels)"
---

## 问题

同一条 SQL 的日期模板可能在 FE 折叠，也可能在不同 BE 上逐行求值。语言、两位年份窗口与地区名称各由谁决定，哪些结果能跨会话复用？

## 背景与执行事实

时间戳可以自带时区，语言来自会话，两位年份还依赖创建解析器时的年份。这三个输入可以彼此独立。Trino 484 的日期模板使用 Joda-Time。新建于 2026 年的 `yy-MM-dd` 把 46 解释为 1946，跨到 2027 年后同一 JVM 可以沿用缓存里的 1946，新建的等价模板则得到 2046。不同节点不会共享首次创建时间。

| 调用 | 原语句提供 | 其他依据 |
| --- | --- | --- |
| `parse_datetime` | 起始时刻、时区、语言 | 模板中的偏移或地区优先于默认时区 |
| `format_datetime` | 语言 | 带区值使用自身的地区和舍入后的瞬间，无区值禁止未转义的时区字段 |
| 两种 ISO 时间戳解析、纳秒 epoch | 时区 | 毫秒入口按 Joda 拒绝本地空档，纳秒 ISO 入口按 JDK 推过空档 |
| ISO 日期解析和 ISO 输出 | 无 | 按选中的类型、精度和原值呈现 |
| 原有百分号日期模板 | 延续既有约定 | 月份等文本使用英语 |

## 考虑过的选项

- **使用进程默认语言与本地时钟（设计否决）**。实现简单，但 FE 和 BE 的宿主配置、执行时间及缓存预热顺序都会改变同一语句的结果。
- **在各节点复现 Joda 的跨语句缓存（设计否决）**。可重现单 JVM 热缓存的行为，各自首次建表的时间仍会引入跨节点差异。
- **让运行时提供所有 Java 地区语言（成本否决）**。覆盖面更广，也需要随每个角色安装并同步额外的运行时和语言数据。当前优先英语与简体中文，另保留法语对照。
- **按原语句冻结环境并随实现交付词表（采纳）**。既有表达式环境可传递选定重载的全部依赖。词表升级需要重新生成和核对。

## 裁决

1. **按重载绑定环境。** 沿 ADR-0332 保存实际引用。解析器接收三项，格式化器只接收语言。包解码不得截断引用。未提供语言头采用英语，识别标签时忽略 ASCII 大小写。支持 en、en-US、zh、zh-CN、zh-Hans、zh-Hans-CN、fr 和 fr-FR。其他标签保留未支持状态，只有实际需要模板语言的行才报告 NOT_SUPPORTED。
2. **使用语句年份。** 解析器从原语句 UTC 起始时刻取得日历年或 ISO 周年 Y，两位年采用闭区间 [Y−80, Y+19]。排队、折叠和分布式执行共用同一时间锚。任何模板复用都必须保留其实际语义输入。
3. **按值取地区名称。** 固定镜像生成的词表随 Rust 实现交付，按地区键、瞬间与语言选择标签。偏移计算沿用相应时间规则。ISO 输出遇到含秒偏移保留 INVALID_ARGUMENTS，TRY 不捕获该错误。
4. **依赖随定义传递。** 物化视图准入检查原表达式的调用者会话依赖，避免把某个会话的折叠值提供给其他会话。无此依赖的调用保留原资格。

## 接受的妥协

跨年时，语句时间锚可能与 Trino 484 首次缓存的窗口不同。JDK 的部分历史别名受生成时刻和地区数据影响，各节点统一使用仓库快照，不模拟 JVM 首次取名的顺序。快照不提供任意地区的数字字形或语言变体。新增语言需要同时核对解析、格式化、错误和两端编码。

## 何时重新评估

升级 Trino、Joda-Time、JDK 或时区数据库时，按词表说明重跑生成器，对比历史、夏冬和舍入跨转换点的名称。新增地区需求、引入可共享模板缓存或支持带会话依赖的物化视图时，重新检查语言范围、缓存键和跨会话复用条件。
