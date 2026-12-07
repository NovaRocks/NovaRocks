---
id: ADR-0308
title: "Scope native execution formats to the release"
domain: [provider-spi, distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0137
    scope: "Private codec revisions, descriptor digests and static provider contract declarations"
    link: "ADR-0137-provider-owned-private-connector-wire.md"
  - id: ADR-0139
    scope: "Provider contract declarations and compatibility material derived from the sealed manifest"
    link: "ADR-0139-sealed-active-provider-manifest.md"
  - id: ADR-0295
    scope: "Retention of the execution codec revision and physical package contract revision"
    link: "ADR-0295-admit-native-backends-by-release-version.md"
date: 2026-12-07
provenance:
  - "discussion: 2026-12-07 execution format lifecycle and sealed provider registration"
code-anchors:
  - "idl/novarocks/connector_common.proto (ConnectorEnvelopeHeader)"
  - "idl/novarocks/physical_package_v2.proto (FragmentPackage)"
  - "novarocks-server/library/src/provider_manifest.rs (PROVIDER_BUILDERS)"
  - "novarocks/connector-contract/src/pure_catalogue.rs (PureProviderProgramCatalog)"
  - "novarocks/proto-codec/src/connector_common.rs (decode_connector_payload)"
---

## 问题

同一发布内的原生执行载荷和跨发布重读的持久数据，分别由谁定义可读范围与格式演进规则？

## 背景与执行事实

| 边界 | 实际读取范围 |
| --- | --- |
| 节点与放置 | FE 按完整发布版本排除异版 BE，再核对进程身份与 catalog。升级以整组重启或外部蓝绿完成。 |
| 计划与任务 | FE 签发 PlanVersionId 并保管冻结计划。同一逻辑执行的后续 attempt 可以沿用这份计划。split 重传由原投递身份、内容指纹和接收方序号水位判定。 |
| Connector 读写 | 公共头保留 Provider、catalog 代次和载荷类别。Provider 解释私有字节并校验实际结构。commit fragment 在原写入 Session 内消费。 |
| 持久恢复 | 表属性、快照、MV 文档和 StateStore 记录有各自的读取者。需要跨版本比对的摘要也属于相应持久契约。 |
| 角色注册 | Server 封闭清单登记 Provider 身份、两个角色 builder 和纯端口预期 facet。纯程序目录核对实际安装的端口。 |

## 考虑过的选项

- **保留执行包和 Connector 的人工计数器。设计否决。** 计数器提供单独的版本错误，却要求每次局部格式变化协调公共数字。生产节点的准入已经由发布版本决定。
- **按 Provider 或读写方向再分计数器。设计否决。** 分组可减少相互占号，但每组仍要维护没有独立跨发布读者的修订规则。
- **按发布界定执行格式。采用。** Trino 484 在节点准入比较发布版本，插件 handle 和计划结构由发布程序解释。封闭装配的 NovaRocks Provider 可沿同一边界使用现有 protobuf。

## 裁决

1. **执行格式随发布。** 计划包和 Connector 执行头各自省去人工修订号。保留原字段号和名称。原始字节入口继续按具体消息识别退役字段。已生成的 DTO 校验可见字段及其语义。
2. **身份和校验各归原作者。** PlanVersionId 继续关联已签发计划与 profile。公共头继续核对 Provider、catalog 和类别。Provider 私有 decoder、静态编译、重放和资源预算继续按实际输入判断。
3. **清单登记实际能力。** 封存核对身份唯一和两个角色 builder 齐全，角色投影核对 factory 身份，纯程序目录核对实际端口。类别的读写实现由 codec trait 表达，私有描述符只在有实际消费者时生成。
4. **持久格式拥有跨发布读取规则。** 对下一部署需要重读的输入，格式所有者负责版本、schema、字段演进和失败处理。追踪原字节的同时，要查清参与持久摘要的输入以及恢复端对摘要的用法。

## 接受的妥协（诚实记录）

本机若把同一发布字符串用于不同的开发构建，失败定位取决于实际遇到的结构、身份或语义检查。开发运行器以同一 Server 产物启动各角色。生产标签由发布方负责保持唯一。升级仍以部署为单位切换。

## 何时重新评估

若产品要在同一部署混跑不同发布版本，先定义可判定的节点组合和任务放置规则。若新增跨重启的执行恢复，先明确实际持久化载体、读者、生命周期与迁移范围。

以下常量由各自所有者另行核对。

| 类别 | 需要复核的对象与读者 |
| --- | --- |
| 持久格式 | 数据变更的 `CONNECTOR_DATA_MUTATION_CONTRACT_VERSION`、`CONNECTOR_DATA_MUTATION_DURABLE_WIRE_VERSION` 和 metadata maintenance 的带版本规范 JSON 参与请求或计划摘要。核对旧发布标记认领外部提交时如何使用摘要，以及是否存在读取原始 plan 的路径。 |
| 同一构建内自比较或没有读者 | `RESOURCE_LAYOUT_REVISION`、`RESOURCE_DECODE_MODEL_REVISION` 和 `CONNECTOR_ROW_MUTATION_CONTRACT_VERSION`。复核生成器约束与读者后再确定处置。 |
| 待追踪 | `EXCHANGE_PAYLOAD_VERSION` 沿发送、缓冲和重试追踪。Writer multiplex 和 root write result 的 schema revision 沿实际结果读取路径核对。沿 CTAS 预检后的使用点追踪 `CONNECTOR_STAGED_CREATE_CONTRACT_VERSION` 是否进入持久记录。 |
