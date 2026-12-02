---
id: ADR-0297
title: "Name engine concepts by responsibility"
domain: [architecture-vocabulary, rpc, runtime-role]
status: active
supersedes: []
superseded-by: null
date: 2026-12-02
provenance:
  - "discussion: 2026-12-02, engine vocabulary and internal RPC boundaries"
code-anchors:
  - "novarocks/proto-codec/src/rpc.rs (RpcMethod)"
  - "novarocks/coordination/logical-execution/src/input.rs (BackendFact)"
  - "novarocks/result/types/src/render_schema.rs (RenderType)"
  - "idl/novarocks/result.proto (RenderTypeKind)"
---

## 问题

FE、BE、执行契约和部署文档各自如何命名，才能让读者从名称看出协议边界、交互对象和语义归属？

## 背景与执行事实

FE 与 BE 通过 gRPC 交换消息。适配器维护 RPC 方法、端点、连接与协议投影，逻辑执行核心维护与 BE 交互的事实和效果。结果呈现和 JSON 值的语义由各自的类型作者定义，同一语义可经不同载体传递。部署使用普通的 FE/BE 角色配置，测试可以启动 1FE+3BE。

历史代码曾用 `native` 区分 NovaRocks 自有路径与 StarRocks 兼容路径。单个前缀后来同时指称多个边界。历史 ADR 保留当时的名称，阅读时按下表和原上下文识别当前对象。

## 考虑过的选项

1. **按边界与职责命名，采用。** 线路层用 RPC，交互事实用交互对象名，执行语义用自身名称，运维说明用“内部通信”。
2. **把旧前缀统一换成 Internal，设计否决。** Internal 已标识 SQL 语句执行域。共享前缀会把语句准入、进程间调用和部署成员准入混为一谈。
3. **保留旧前缀或为同一概念保留旧新别名，设计否决。** 这一做法继续让名称承担多种含义，并为同一个所有者建立两套可用词汇。长期术语按单一职责归位。

## 裁决

| 含义 | 命名规则与对照 |
|---|---|
| 进程间线路 | 方法、端点、通道、传输、信任、入站及发送准入用 RPC。已有 RPC 时省略旧前缀。`NativeRpcMethod` 成为 `RpcMethod`，`NativeTrust` 成为 `RpcTrust`；运维与用户文档使用“内部通信”。 |
| 逻辑执行与 BE 交互 | 和 Relay、Consumer、Governance 并列的家族用 Backend，如 `NativeFact` 成为 `BackendFact`、`NativeEffect` 成为 `BackendEffect`。已经表示 attempt 的名字省去旧前缀，枚举里的分支沿用枚举明确的交互对象，如 `BackendFact::RunFailed`。 |
| 成员准入 | 使用发布版本 NodeVersion，沿 [ADR-0295](ADR-0295-admit-native-backends-by-release-version.md) 的完整版本比较。 |
| 引擎值与算法 | 使用语义本身的名称，如 `RenderType`、`ResultSupportGeometry`、`ExchangeV1`。行值的术语为 JSON value 或 Variant value。IDL 使用 `JSON_VALUE`、`SCALAR_JSON_VALUE`，保留既有退役名称以及字段号、枚举值、消息所属包和 RPC 路径。 |
| 部署与验证形态 | 直接写 FE/BE、分布式部署、角色进程或 1FE+3BE，并按实际拓扑取证。 |

`native` 在通用语境仍有明确含义，例如 Arrow 的原生标量、机器字节序、Provider 自己的提交或值表示、lake-native，以及第三方名称与工具自带术语。此类名称沿各自的定义使用。

## 接受的妥协（诚实记录）

`novarocks-native-adapter` 包和目录在按角色拆分适配器时归位。`[native_trust]`、`[runtime.native_ingress]` 及配置样例所用环境变量是已部署入口，由配置契约维护者明确迁移。文档采用新术语，示例仍用当前可执行的配置拼写。新增文档引用历史 ADR 时使用它们的实际文件名。

IDL 的描述符名称、日志诊断和指标名称随术语更新。调用方通过新名字定位指标。诊断改名由现有生产方和消费方一起采用。

## 何时重新评估

新增一种进程边界、交互对象或值语义时，先在其所有者确定专有名，再补充规则。角色适配器拆分时复核包名例外。配置所有者交付相应部署契约时复核配置例外与运维样例。
