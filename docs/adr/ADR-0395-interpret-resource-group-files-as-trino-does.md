---
id: ADR-0395
title: "Interpret resource group files as Trino does"
domain: [configuration]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0422
    scope: "Enable executable file configurations. Preserve parsing, validation and diagnostic origins."
    link: "ADR-0422-admit-statements-through-hierarchical-resource-groups.md"
related: [ADR-0282, ADR-0335, ADR-0394]
date: 2026-12-25
provenance:
  - "discussion: 2026-12-25, file resource group configuration"
  - "PR: https://github.com/NovaRocks/NovaRocks/pull/1601"
code-anchors:
  - "novarocks/resource/file-resource-groups/src/lib.rs (FileConfiguration::parse)"
  - "novarocks-server/library/src/deployment_config/resource_groups.rs (inspect)"
  - "novarocks-server/library/src/deployment_config/report.rs (ContentOrigin)"
---

## 问题

资源组文件由谁解释，按什么判断有效值，与 Trino 484 的兼容边界在哪里？

## 背景与执行事实

| 层次 | 负责的事实 | 不负责 |
|---|---|---|
| Server 配置准备 | 选中 `resource-groups.properties`、核对管理器名和键、确定路径、读取文件、标明来源 | JSON 字段的含义 |
| `novarocks-file-resource-groups` | JSON 字段、缺省和有效值、组树、选择器、变量与目标 | 文件路径、排队和运行 |
| 准入服务 | [语句排队与归还](ADR-0335-admit-statements-once-and-release-on-consumption.md) | 解析文件 |

解释结果是不可变的组模板和有序选择器。组名里的变量在选组时才展开，因此模板里没有运行中的组。选择器的正则使用[共用编译器](ADR-0394-match-java-patterns-within-a-checked-subset.md)，它的命名分组是目标可以引用的变量。

文件目前只检查、不执行。内容正确时 coordinator 仍以不支持的插件为由拒绝启动。

## 考虑过的选项

- **独立的解释模块，采用。** 以 Trino 484 的管理器为准，输出类型化的有效值。Server 与准入服务都不需要知道 JSON 格式，解释规则可以脱离启动流程单独测试。
- **由准入服务直接读文件，设计否决。** 资源治理会依赖 Trino 的文件格式和路径规则，数据库管理器等其他来源也会受其约束。
- **完整复刻 Jackson 的类型转换，成本否决。** Trino 会把字符串 `"5"` 读成整数、把数字读成文本。484 仓库的规则文件没有这样写的，逐条复刻的维护成本没有对应收益。
- **未支持前跳过内容检查，设计否决。** 部署者只能看到插件不受支持，改好后才会发现文件本身有错。

## 裁决

1. **单向兼容。** 484 能加载的文件，在这里要么得到相同的有效值、变量和目标，要么在加载时明确拒绝。484 拒绝的文件也拒绝，例外只有下表最后一行。
2. **有效值以 484 为准。** 时长和字节保留原精度比较，软限制不得高于硬限制时按原值比较。`maxRunning` 只在缺少 `hardConcurrencyLimit` 时生效。重复字段取最后一个。
3. **只接受字段的原生 JSON 类型。** 整数、布尔和文本不互相转换。`null` 等同省略。
4. **目标在加载时检查。** 每个目标须命中一个模板，引用的变量须由同一规则声明，或是内置的 `USER` 与 `SOURCE`。
5. **两级来源。** 外层指出选中文件的属性和行，内层 `content` 指出 JSON 字段或行列。敏感引用给出的路径不出现在错误里。

与 Trino 484 的已知差异：

| 输入 | Trino 484 | 本实现 |
|---|---|---|
| 整数、布尔或文本字段写了其他类型，或整数和布尔写 `""` | 转换，空串等同省略 | 拒绝 |
| `clientTags` 含 `null`，或目标变量只在表达式文本里像命名分组 | 加载成功，命中规则的查询失败 | 加载时拒绝 |
| UTF-16、UTF-32 或带 BOM 的文件 | 自动识别 | 要求不带 BOM 的 UTF-8 |
| 孤立的 Unicode 代理项 | 接受 | 语法错误 |
| 嵌套超过约 60 级的组 | 接受 | 拒绝，沿用 JSON 库的递归保护 |
| 重复字段中被覆盖的旧值类型或格式无效 | 拒绝 | 不检查旧值 |

## 接受的妥协（诚实记录）

少数能在 Trino 中加载的文件需要改成原生类型或 UTF-8。解释规则固定在 484，Trino 以后增加字段时须重新核对。官方样本随测试保存，日常 CI 不与 Java 实现比较。

## 何时重新评估

- 准入服务开始按文件运行资源组时，移除拒绝启动的规则，并核对解释结果能否直接使用。
- 支持的 Trino 版本变化时，重新核对字段、缺省和差异表。
- 实际部署中出现依赖类型转换的文件。
