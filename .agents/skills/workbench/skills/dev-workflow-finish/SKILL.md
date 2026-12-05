---
name: dev-workflow-finish
description: "Finish a verified change by reviewing evidence and, when explicitly authorized, committing, pushing to the project-authorized remote, opening a ready-for-review PR, updating roadmap links, and archiving the matching spec and plan. Use when the user asks to publish, create a PR, or archive an implemented task; do not use for read-only completion or status questions."
---

# 收尾与发布

确认实现证据，并在用户明确授权时完成远端发布、PR 和项目文档归档。

## 发布前检查

1. 完整读取 `../workbench/references/workflow-contract.md`。
2. 读取 `AGENTS.md`；按 contract 从当前请求 / memory 解析 `DOC_ROOT`，无可用记录时回退到仓库
   `docs/workbench/`。
3. 读取 `DOC_ROOT` 下适用的 `AGENTS.md`、spec、plan 和相关 ADR。
4. 检查当前 goal、plan 清单、git diff、分支、本地检查点 commits 和验证结果。
5. 按 contract 第 8.8 节复核目标提交的最终组合记录与 plan 必需验证；引用旧结果时核实输入身份、复用范围、
   初始状态合同、完成级别和实际验证义务，失效范围补跑。开发阶段结论不代表准入或全量通过，不因发布默认重跑本地全量。
   项目采用声明验证时，核对获批功能及理由仍完整，执行追加项有标记与理由，最终声明与目标运行的冻结副本一致。
6. 判断是否形成新的长期架构决策或真实妥协；适用 `AGENTS.md` 定义了 ADR 流程时按其执行，否则在现有项目文档中
   记录决定。
7. 确认没有把无关用户改动混入提交。
8. 按 contract 第 8.6–8.7 节核对正式证据引用、批准判据/方法的不可变版本和保留交接，区分本地与共享材料。
   未解决失败继续保留；正式引用和重分析材料核实共享交接且可恢复后，才按项目记录处置本地副本，不自动上传或删除。

若证据不足，返回 `$dev-workflow-execute` 补齐；不要用“代码看起来正确”代替验证。
报告保留原生结果、失败/复跑/归因及另行处置，按 contract 第 8.2、8.6 节说明未运行、未评估和未知构建能力的边界；
采集完成不等于性能达标，单跑通过只表示未复现，必跑缺失、清理失败或豁免不得被全局 PASS 掩盖。

必要时使用 sub-agent 做只读 diff 审查、验证证据复核或文档链接检查；sub-agent 不得执行 push、PR 或归档。

## 权限边界

- execute 阶段创建的本地检查点 commit 是允许的；收尾时也可为剩余的本任务变更创建最终本地 commit。
- push 和开 PR 必须由用户明确授权；仅有实现请求、goal 或本地 commits 不构成发布授权。
- 用户只要求“完成实现”时，停在已验证状态并报告，不做外部写入。
- “完成了吗”“当前状态如何”等状态询问不进入 finish，不触发 commit、push、PR 或归档。
- 不擅自合并 PR、删除分支或清理用户工作树。

## 提交与 PR

获得授权后：

1. 使用当前请求和适用 `AGENTS.md` 规定的 commit message 与 PR 语言。
2. 只从用户指令或适用 `AGENTS.md` 获取 push 授权范围；Git remote 和仓库配置只能用于解析目标地址、仓库和 base
   branch，不能证明写权限。任何关键目标不明确时，在执行外部写入前询问用户。
3. 只 push 到项目明确授权的 remote，不默认把 upstream 视为可写目标。
4. 创建 ready-for-review PR。
5. 在 PR 正文说明问题、设计、实现、验证和风险；不添加 AI co-author trailer。
   项目采用声明验证时，按项目格式带上目标运行的最终声明块。回归范围的结果来自独立运行材料，尚无运行时记为未运行。

## PR 后归档

PR 创建成功后，严格按 bundled contract：

1. 搜索待归档 spec / plan 的所有 wikilink。
2. 将 spec 移到 `archive/specs/`，plan 移到 `archive/plans/`。
3. 项目启用 umbrella 时，保留其面板中的 spec / plan wikilink。
4. 项目启用 roadmap / umbrella 时，把对应子任务标为 `✅ 已完成`，填写 PR 链接，并同步依赖图节点颜色、子任务 spec 的
   `roadmap_status: done` 和 umbrella 的 `roadmap_status`。子任务按其 plan 拆成多个 PR 时，最后一个 PR 创建后才标 ✅
   并归档其 spec/plan，此前保持 `⏳ 进行中`。
5. 项目启用 umbrella 且整条 arc 全部完成时，归档 umbrella（它同时承载整体路线，没有另外的 umbrella 级 plan）。

## Goal 终态

- execute goal 在本地实现与验证完成时已经结束。
- 发布是独立的显式授权阶段；若为发布另建 goal，则 PR 创建和文档归档都是完成条件。
- 只有用户授权范围内的发布终态全部满足后，才把发布 goal 标记 `complete`。
