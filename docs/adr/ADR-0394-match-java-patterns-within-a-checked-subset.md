---
id: ADR-0394
title: "Match Java patterns within a checked subset"
domain: [configuration]
status: active
supersedes: []
superseded-by: null
related: [ADR-0257, ADR-0282, ADR-0362]
date: 2026-12-25
provenance:
  - "discussion: 2026-12-25, Java patterns in Trino configuration files"
  - "PR: https://github.com/NovaRocks/NovaRocks/pull/1601"
code-anchors:
  - "novarocks/config/java-pattern/src/compiler.rs (translate)"
  - "novarocks/config/java-pattern/src/lib.rs (JavaPattern::check_capture)"
  - "novarocks/config/java-pattern/src/replacement.rs (Template, Replacer)"
  - "novarocks/server/http-security/src/mapping.rs (UserMapping)"
  - "novarocks/security/access-control-rules/src/parse.rs (before_substitution)"
---

## 问题

Trino 配置文件里的 Java 正则，怎样在 Rust 中保持匹配和捕获一致？

## 背景与执行事实

用户映射、授权规则和资源组选择器都接受 `java.util.regex` 表达式，结果分别决定用户名、权限和运行位置。三处使用同一个编译器 `novarocks-java-pattern`，底层是 `regex` 库的有限自动机。[SQL 正则](ADR-0257-ordered-regexp-evaluation-and-resource-ownership.md)的语法、资源和取消契约不同，不经过这里。

| 方面 | Java | Rust `regex` | 编译器的处理 |
|---|---|---|---|
| 预定义类 | 默认只含 ASCII | 默认按 Unicode | 展开成明确的字符集合 |
| `(?i)` | 默认只折叠 ASCII | 按 Unicode 折叠，`k` 会匹配开尔文符号 | 逐个字符和范围展开大小写，字符类先折叠再取反 |
| 点号 | 排除五种行终止符 | 只排除 `\n` | 写成明确的取反集合 |
| `$` | 还能匹配末尾行终止符之前 | 只匹配末尾 | 只匹配末尾，其后不允许再有消费字符的内容 |
| 分支捕获 | 取第一条成功的分支 | `regex-syntax` 0.8.12 之前合并公共前缀时会改变取值 | 依赖不低于 `regex` 1.13.1 |
| 重复内的捕获 | 回溯过程留下的值。`{1}` 也按重复执行，分支失败后内层分组仍保留旧值 | 自动机最后一次进入的值 | 可以匹配，不能取值 |
| 可空重复 | 遇到空迭代时停止 | 起止和捕获可能不同 | 拒绝 |

Trino 在三种位置使用替换文本。用户映射和 `principal_to_user` 先核对全串匹配，再从头逐处替换。模拟规则的 `new_user` 只填充一次，结果再作为正则使用，而且 Trino 加载规则时会先把填充前的原文编译一遍，所以原文也必须是合法的正则，`${name}` 在这里不可用。

## 考虑过的选项

- **受检子集，采用。** 解析一次表达式，生成语义明确的 Rust 表达式，其余写法在加载时拒绝。匹配时间与输入长度成线性关系，规则不能靠回溯拖住登录或选组。代价是不支持前后查找和反向引用等写法。
- **使用回溯引擎，成本否决。** 可以接受更多写法。Rust 的回溯引擎不是 Java 实现，折叠、可空重复和捕获仍须逐项核对，还会带来灾难性回溯和相应的限制。
- **翻译后直接交给 `regex`，设计否决。** 改动最小，但上表各行会产生没有提示的不同结果。用户名和权限不能接受这种差异。
- **各使用方自带翻译，设计否决。** 同一份 Trino 配置会在不同位置被不同地接受或解释。

## 裁决

1. **单向一致。** 加载成功的表达式与 Java 的匹配结论相同，可使用的捕获也相同。无法保证时在加载期拒绝。Java 判为非法的表达式不能被接受。
2. **捕获按两条规则放行。** 重复的内容不能匹配空串。被替换文本或资源组目标引用的分组不能位于重复之内。`{1}` 算重复，`?` 与 `{0,1}` 不算，因为 Java 对后两者会在失败时恢复内层分组。`check_capture` 是唯一判据，使用方在加载时对每个引用调用它。
3. **使用方不改子集。** 三处共用同一编译器，不为某个使用方放宽或收紧，也不再直接依赖 `regex`。
4. **替换在加载时检查。** 不存在的分组、不完整的写法和不能取值的分组都在加载期报错。
5. **错误不含原文。** 表达式可能来自敏感引用，错误只给出原因和字符位置。

与 Trino 484 的已知差异：

| 输入 | Trino 484 | 本实现 |
|---|---|---|
| 子集之外的写法、可空重复、使用重复之内的捕获 | 正常执行 | 拒绝 |
| 嵌套很深或编译后很大的表达式 | 正常执行 | 拒绝，沿用 `regex` 的默认容量 |
| 替换文本引用不存在的分组 | 使用时失败 | 加载时拒绝 |
| 输入以行终止符结尾且表达式以 `$` 结尾 | 能匹配行终止符之前 | 不匹配 |
| 逐处替换时空匹配落在增补平面字符之前 | 可能拆开一个字符 | 按完整字符前进 |

## 接受的妥协（诚实记录）

部分合法的 Trino 配置须改写后才能加载。`$` 遇到末尾行终止符是唯一常见而没有报错的差异，拒绝所有以 `$` 结尾的写法会挡住大量正常规则。用户名和对象名不含行终止符，受影响的是匹配 SQL 原文的规则。一致性靠手写测试和一次性的随机对照取得，随机样本不能证明任意输入等价。日常 CI 不运行 JDK。

## 何时重新评估

- 实际部署反复需要子集外的写法，且无法改写。
- 升级 `regex` 系列依赖后，公共前缀分支的捕获测试失败。
- Trino 改用其他正则实现或改变默认标志。
