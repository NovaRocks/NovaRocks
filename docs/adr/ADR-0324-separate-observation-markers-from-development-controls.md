---
id: ADR-0324
title: "Separate observation markers from development controls"
domain: [test-capabilities]
status: active
supersedes: []
superseded-by: null
date: 2026-12-12
provenance:
  - "discussion: 2026-12-12 observation vocabulary, event delivery and role authorization"
code-anchors:
  - "novarocks/observation/markers/src/lib.rs (ObservationMarker, markers, lookup)"
  - "novarocks/observation/dev-controls/Cargo.toml (typed)"
  - "novarocks/observation/dev-controls/src/target_binding.rs (ParticipationObservationRecord)"
  - "tests/sql/runner/library/src/control_plan.rs (MarkerActivation)"
---

## 问题

执行内核和测试程序如何共享事件名、字段及激活条件，同时让只写日志的模块独立于角色授权和会话传输？

## 背景与执行事实

SQL runner 按注册表检查名称和可匹配字段，再把观测请求按动作合并。System 场景也可以直接指定动作。
角色根据本次启动的会话和实际工作身份决定能否执行请求。事件由原领域产生，读取位置取决于交付方式。
例如 Task 创建写入 BE 日志，MV 发布阶段写入 FE 日志，Participation 到期和终止通过独立私有记录交付。
只检查 BE 日志无法判断后两类事件是否发生。

## 考虑过的选项

- **同包按 feature 分隔（设计否决）**。调用者只需声明一个包，但联合构建会合并同一包的普通依赖特性。
  角色启用控制后，单纯引用事件名的路径也会引入身份和传输依赖。开发 cfg 只能控制源码编译，无法消除这些 Cargo 依赖。
- **分别声明事件与控制（采用）**。名称和字段只有一份定义，控制协议可以依赖事件词汇。兼用两者的模块显式依赖两个包。

## 裁决

1. **单一注册源**。生产方和 Rust 读取方直接使用 `novarocks-observation-markers`。该包只定义静态词汇与检索，
   没有外部普通依赖、控制开关或能力自报。
2. **按用途依赖控制**。`novarocks-dev-controls` 管理故障词汇、声明和会话机制。需要执行身份、私有目标绑定
   或 Unix 存活连接的工作区调用者显式启用 `typed`。仅使用通用声明的调用者可以单独构建而省去这些直接依赖。
3. **授权与交付分别核对**。激活类别用于确定请求。编入能力和逐次授权遵循 ADR-0181 与测试控制 ADR-0175。
   领域决定何时发出事件以及如何交付。读取方按实际渠道检查原事件，按 ADR-0291 独立核对清理结果。

## 接受的妥协（诚实记录）

两个包增加了双用途调用者的依赖声明。联合构建还可能掩盖调用者漏开的特性，需用单包构建核对。
注册表没有交付路由信息，场景作者仍需查看领域输出，但这样可以让清理流程独立于观测写入。

## 何时重新评估

若跨渠道订阅成为产品接口，重新评估交付渠道的声明和所有权。若事件本身需要执行身份，
先区分静态字段声明与实际载荷，再判断是否需要独立的载荷契约。
