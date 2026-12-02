---
id: ADR-0292
title: "Validate original plan structure and resume expression evaluation on its Work"
domain: [sql-compiler, pipeline-execution, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
date: 2026-12-01
provenance:
  - "discussion: 2026-12-01 plan validation bounds, TopN path proofs and synchronous expression continuations"
related:
  - "ADR-0185-compiled-packages-are-the-sole-static-plan-path.md"
  - "ADR-0238-self-contained-expression-units-and-explicit-environments.md"
  - "ADR-0239-expression-evaluation-and-host-admission.md"
  - "ADR-0243-set-operation-shared-stages-and-exactly-once-placement.md"
  - "ADR-0272-collection-lambdas-use-bound-body-requests.md"
  - "ADR-0282-be-query-memory-is-decided-by-the-original-work.md"
  - "ADR-0289-scalar-sql-json-path-is-a-checked-call-request.md"
code-anchors:
  - "novarocks/physical-plan/src/validation/aggregate.rs (validate_topn_reductions_in)"
  - "novarocks/physical-plan/src/validation/package.rs (validate_package_core)"
  - "novarocks/expression/src/evaluator/guarded.rs (TreeDriver)"
  - "novarocks/functions/src/higher_order_kernel/steps/resumable.rs (OwnedLambdaBodyRequestObligation)"
  - "novarocks/execution/src/exec/operators/compiled_expression.rs (RuntimeKernelControl)"
  - "idl/novarocks/filter.proto (RuntimeFilterCoverage)"
  - "novarocks/worker/src/runtime_filter/domain/coverage.rs (BackendCoverageState)"
---

## 问题

FE 与 BE 如何接收更深、更宽的合法计划，保留原求值、资源和退出合同？

## 背景与执行事实

| 事实 | 宿主与用途 |
| --- | --- |
| 定义、出现位置与端口 | `BoundExprSet` 区分共享定义和原 use。PhysicalPlan 根据原输入 ordinal 校验值如何越过 Project、UNION ALL 和 exchange。 |
| 原 Work | BE driver 使用已接受查询尝试的 Work。原对象引用、可花费预算、实际 backing 与最后释放各有独立事实。 |
| 旧深度数值 | 96 计表达式源位置或语义依赖，384 计展开后的物理出现或帧，256 曾用于表达式语义深度校验。原控制定义、使用引用、表达式物理展开与逻辑类型深度有各自独立作者。 |
| 旧实参数字 | 调用实参计位置和绑定。4,096 个语义参数计语句的独立环境引用，仍沿原语义参数作者校验。 |
| RF coverage 与兼容 | package 的 coverage 是两个平坦、有序的单根关系。Native 初装和域增量各持完整原封套。`PLAN_CONTRACT_REVISION` 与生成的 Native descriptor 各自进入同岛材料。 |

## 考虑过的选项

- 整批预分配一个替代线程栈。设计否决。编译得到的嵌套高度无法导出发布构件的帧字节。锁定 `stacker` 的 `mmap` 失败发生在业务回调入口之前，以 panic 结束，原 Work 无法得到准确的分配拒绝。
- 保持普通行级 TopN 匹配后的所有原始路径重汇检查。设计否决。普通 TopN 对输入行排名，`UNION ALL` 的多份相同行有独立名次。继续证明已结清路径会拒绝合法行袋。要求枚举多级同一共享裁剪点的任意有序置换会使路径验证出现组合增长。
- 用平坦结构一次展开所有路径。设计否决。原图共享节点、输入端口和每个来源都是独立身份。按路径展开会放大原计划规模，也会模糊每条路径真实的映射结果。
- 退掉分组 TopN 旧步数门。待评估。完整分组键、唯一性和重复聚合贡献仍按原合同证明。合法的共享下游可以让分组路径搜索出现组合增长。

## 裁决

1. 校验沿原图关系、顺序和完整身份访问，受检索引和临时 backing 沿原作者请求。证明完成前保留实际 `Cancelled`、`DeadlineExceeded`、来源及资源原因。结构检查持续独立运行。整图和 FE 发布拓扑按实际片段、边和顺序请求可失败预留，沿 ADR-0276 使用 FE 规划内存。
2. 一个 TopN 序列恰有一个 `Final`，每个声明的 `Partial` 都须完成匹配。先核对同序列、零 offset、受检 `Final.limit + Final.offset` 和全部有序键。普通 `Rows Partial` 结清路径义务后，只继续与下层同序列成员相关的输入边。每条相关边按实际输入 ordinal 映射完整键。同一证明段中的同键重汇可复用已完成证明，键冲突或映射缺失拒绝。各支唯一仍须证明合并后的分组唯一性。映射后的排序键必须覆盖每个原分组键才可结清义务。两个别名映到同一分组键时，另一分组键仍待证明。分组及混合义务保留 1,048,576 步保护。
3. BE 在同一 driver 和 Work 上同步执行原批次各根。Expression 持有显式帧、原选行、恢复位置与部分复用。Functions 持有正则逐行状态、预准入 pattern 与高阶调用的一次待答义务。SQL/JSON 的路径输入和被选 `DEFAULT` 由同一循环需求。已完成行按原位置回填。失败保留首个原原因，挂起请求关闭一次，深层结果 backing 沿原 Work 的最后一次引用迭代释放。
4. RF 的 availability 和 terminal 分别使用有序节点表与根，经 Establish 和 AdvanceDomain 共同消费。原单根的覆盖、引用顺序和见证唯一性各自检查。Native 按实际角色和放置生成路由，实际完整消息、绑定、贡献和原身份沿各自作者准入。平坦 coverage 自身的逻辑深度与 Protobuf 的语法递归深度独立。
5. v58 package 接受集合与新的 RF descriptor 一起切换。相邻的 v57 package 先收到类型化 revision 拒绝。不同 descriptor 的 Native 角色进入不同同岛范围。每个封套继续按原身份和实际内容核对重放。

## 接受的妥协（诚实记录）

- 多级普通 Rows 收紧共享裁剪点的接受集合。需要两把键的构造方应分别在两个分支建立原裁剪成员。
- 本期继续保留分组 TopN 步数门。解除还需要对原分组语义下的证明给出原输入规模的时间、临时空间及实际控制上界。
- C6 的最后深度门随验收切换。发布构件必须计数验证深普通链、选行复用、逐行 Regexp、SQL/JSON 和高阶 body 的多根批次。首次分配、请求挂起后的拒绝、取消、最后释放各自实际验证。结构上限也须看到原 Work 资源、实际载体等各自的替代证据后退役。

## 何时重新评估

- 分组证明原作者获得无需展开的等价状态，并给出合法、非法和中断时的完整上界后，再评估分组步数门。
- 生产 planner 开始需要多级普通 Rows 的冲突键共享裁剪点时，重新检查构造方是否可明确拆分两条原裁剪路径。
- 新控制流作者增加同步 reentry、改变 Arrow 最后释放的实际保管或修改部署 coverage 语法时，重新运行发布角色的路径、失败和退出验收。
