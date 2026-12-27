---
id: ADR-0418
title: "Keep resource group paths and template bindings together"
domain: [configuration]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0421
    scope: "Enable the file manager. Preserve selection and template bindings."
    link: "ADR-0421-admit-statements-through-hierarchical-resource-groups.md"
related: [ADR-0394, ADR-0395, ADR-0410, ADR-0414]
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27, file selectors and dynamic resource group paths"
code-anchors:
  - "novarocks/resource/file-resource-groups/src/selectors.rs (read)"
  - "novarocks/resource/file-resource-groups/src/selection.rs (FileConfiguration::select)"
  - "novarocks/resource/file-resource-groups/src/selection.rs (FileSelection::parent_context, FileSelection::configure)"
---

## 问题

动态资源组如何确定实际路径，又如何在创建每一级时取得原规则指定的配置？

## 背景与执行事实

[文件加载](ADR-0395-interpret-resource-group-files-as-trino-does.md)把选择器的每段目标绑定到一个模板。
[原请求](ADR-0410-select-statement-groups-before-applying-session-overrides.md)提供身份、组、来源、标签、估计、完整正文和准备后的类别。
同一个模板能生成多条路径，反向查找也有歧义。

| 模板与输入 | 实际分段 | 父路径 |
|---|---|---|
| `global.${SOURCE}`，来源为 `a.b` | `["global", "a.b"]` | `["global"]` |
| `global.a.b` | `["global", "a", "b"]` | `["global", "a"]` |
| `global.${USER}`，用户为 `alice` | `["global", "alice"]` | `["global"]` |
| `global.alice` | `["global", "alice"]` | `["global"]` |

前两行展示相同，层级不同。后两行路径相同，各自的硬并发却可以不同。

## 考虑过的选项

- **分段与选择上下文一起传递，采用。** 沿用 Trino 484 的选择和父级派生方式。实际分段标识组，原规则给出配置来源。
- **按展示文本建组，设计否决。** 拼接便于打印，但会合并表中前两行的名额。
- **按实际路径反查模板，设计否决。** 可以省下选择上下文，但无法恢复后两行中命中的规则。用模板作为组键又会把同一组的名额分开。

## 裁决

1. **按文件顺序选一次。** `FileConfiguration::select` 借用原请求，逐条检查全串匹配、用户组、类别、估计和标签。类别先以整串大写校验，再保留原拼写能否逐字符匹配的结论。只对目标引用的字段取捕获，用户组只判断是否有成员匹配。
2. **命中后按段求值。** 捕获值和内置变量原样追加。可选分组未参与且被引用时返回 `MissingCapture`，参与但值为空时允许追加。最终空段返回 `EmptySegment`。两类错误都终止选择，所有条件均未命中的结果单独表示。
3. **同一绑定逐级读取。** `FileSelection` 保留不可变文件、实际分段、规则序号和深度。`parent_context` 缩短路径前缀并保留原选择。`configure` 直接按绑定读取本级字段和两个文件周期，保留省略值及比例，不重新匹配。
4. **选择和提交分开。** 文件管理器不建组或排队。接入准入器时，只有原语句完成属性处理与授权、取消未先胜，才正式提交并发布路径。按实际分段复用已有组，仅首次创建取配置。当前 Server 仍拒绝启用文件模式。

## 接受的妥协（诚实记录）

每次请求按顺序检查规则，长正文可能被多个正则扫描。每个选择保留原文件引用直到上下文释放，以便按需取父级配置。两条规则指向同一实际路径时，首次创建决定该组的参数，后续命中另一模板也沿用它。

## 何时重新评估

若测量显示选组显著拖慢原请求处理，评估保序的预筛选。若支持在线更换配置，先定义在途选择与已建组的版本和更新时点。若变更 Trino 基准版本，复核类别比较、捕获和父级派生语义。
