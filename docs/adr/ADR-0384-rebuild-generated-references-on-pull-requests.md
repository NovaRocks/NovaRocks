---
id: ADR-0384
title: "Rebuild generated references on pull requests"
domain: [test-capabilities]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0368
    scope: "Decision 2 on limiting PR documentation checks to committed files"
    link: "ADR-0368-separate-pr-checks-and-manual-regression.md"
date: 2026-12-24
provenance:
  - "discussion: 2026-12-24, checking generated references against product declarations on pull requests"
code-anchors:
  - ".github/workflows/docs-links.yml (docs-links, docs-reference)"
  - "tools/ci/docs-reference.sh"
  - "novarocks-server/library/examples/documentation.rs (functions, session, table_properties)"
---

## 问题

由产品声明生成的参考资料怎样与代码保持一致，应当在哪个环节检查？

## 背景与执行事实

配置、会话、函数和普通表属性四份参考资料由编译后的程序输出，再与手写正文合成。每个公开对象都要有一节正文，缺少时重建也会失败。

| 检查 | 输入 | 能发现什么 |
|---|---|---|
| `npm run check` | 已提交的 Markdown | 断链、孤立页面、已提交索引与正文不匹配 |
| `docs-reference.sh check` | 同一提交编译出的声明，加上 Markdown | 另外发现声明已变而索引或正文没有跟上 |

函数目录由多个 crate 组合，会话和表属性来自 Connector。任何 crate 都可能改变公开声明，从文件路径无法可靠判断。Clippy 只产生检查元数据，运行生成程序还需要完整编译和链接。

## 考虑过的选项

- **只在本地或手动回归时检查，设计否决**。不增加 PR 成本，但遗漏在合入后才出现，补写正文的人往往不是增加声明的人。
- **按路径过滤后再编译，成本否决**。可省去无关 PR 的编译，但名单要随 crate 组织维护，漏列时会静默跳过。
- **放进 Clippy 作业，设计否决**。两者的编译产物不能共用，串行执行只会推迟两边的结果。
- **每个 PR 用独立作业编译并比对，采用**。与现有工程检查并行，直接调用本地使用的同一条命令。

## 裁决

1. **声明与资料同一 PR 更新**。改变公开声明的 PR 同时提交重建后的页面和正文，PR 检查从该提交的声明重新生成并比较。
2. **一个入口**。CI 和本地都调用 `tools/ci/docs-reference.sh check`。CI 只比较，不改写或提交页面。
3. **不按路径跳过**。静态检查保留为独立的快速作业，编译比对对每个 PR 执行。
4. **只为输出声明而编译**。作业关闭调试信息、增量状态和 Workspace 优化。它不运行测试或教程示例，通过不代表产品行为已验证。

ADR-0368 对工程检查、手动默认和全量的划分继续有效。

## 接受的妥协（诚实记录）

每个 PR 多一次完整编译，纯文档改动也要承担。检查只比较名称、类型、状态和正文是否存在，无法判断正文说得是否正确。

## 何时重新评估

该作业成为 PR 反馈中最慢的一项并影响合入节奏时，评估共享编译缓存或可靠的影响判断。若声明能在不链接完整产品时读出，改用更小的程序。
