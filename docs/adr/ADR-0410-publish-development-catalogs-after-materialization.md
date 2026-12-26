---
id: ADR-0410
title: "Publish development catalogs after materialization"
domain: [catalog-attachment, provider-spi, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0343
    scope: "Replace the development publication order in rule 2. Keep process-local lifetime and lake recovery."
    link: "ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md"
  - id: ADR-0130
    scope: "Remove the scheduler ticket for development CREATE. Preserve complete per-role generations."
    link: "ADR-0130-connector-role-binding-generation-ownership.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26 MV2-10 development catalog DDL"
  - "reference: Trino 484 CoordinatorDynamicCatalogManager and CreateCatalogTask"
code-anchors:
  - "novarocks/catalog/service/src/service/development.rs (create_development_catalog, drop_development_catalog, DevelopmentMutation::apply_change)"
  - "novarocks/catalog/service/src/control_host.rs (ConnectorControlHost::register_role_binding, ConnectorControlHost::retire_current)"
  - "novarocks/server/coordinator/src/catalog_application/query_bindings.rs (QueryTableBindingStore)"
  - "novarocks/query/statements/src/session_control/statement_action.rs (StatementActionReady::transfer_protocol_in)"
  - "novarocks/query/trino-http/src/error_mapping.rs (project_message)"
---

## 问题

开发目录何时能让新查询看到，删除和同名重建对已经开始的语句有什么影响？

## 背景与执行事实

静态文件已经声明了部署期望的目录，装载失败要能区分“已声明但不可用”和“未声明”。开发目录的定义由用户提交，若先登记再尝试装载，第一次 CREATE 失败后，改正参数再次创建就会遇到重名。此时查询和后台发现也可能对同一个名字得出不同结论。

| 事实 | 持有者与有效期 |
|---|---|
| 尚未公开的定义和实例 | 目录服务为本次 CREATE 准备，取消或失败后失去发布资格 |
| 已发布的名字、来源、版本、配置、绑定和策略 | FE 控制代当前表中的同一条记录，按规范化的目录名查找 |
| 查询正在使用的实例 | 语句记录首次准入的身份，已绑定的读者持有准确代次 |
| 一次变更的效果 | 原语句的决定记录授权与观察，协议终页和重放使用同一结论 |

## 考虑过的选项

- **先登记，装载失败时删除（设计否决）。** 读者可能已见到目录或取得准入，事后删除无法撤回这些观察。
- **逐名预留并发装载（成本否决）。** 可以缩短其他名字的等待，但还要决定预留期间的重名、删除和迟到结果。开发目录没有这样的并发需求。
- **串行变更，实例就绪后公开（采用）。** 参照 Trino 484 的目录变更顺序，读者直接从当前表取得已发布的完整实例。

## 裁决

1. **先检查语句，再决定是否新建。** 检查权限、求值属性、校验 `USING` 名字格式，再检查模式。静态模式拒绝目录 DDL。开发模式下 `system` 和 `default_catalog` 已存在且不可删除。已有名字按 IF 子句处理，跳过工厂选择和候选配置校验。
2. **持有开发 DDL 锁完成一次物化。** 取得锁后复核停止条件并按名查重。缺名才准备候选，等待容量和物化共用本次期限。失败保留原因，无后台重试。已启动的阻塞作业自己保留资源到实际退出。读者不取 DDL 锁，控制代的锁不跨 I/O。静态装载沿用调度器和重试。
3. **一次切换决定可见性。** 名单、配置、策略和准入从同一条控制代记录读取。目录服务在切换前才打开原语句的发布操作并请求授权。控制层加锁登记或撤下记录，释放控制锁后由目录服务立即报告实际结果。只有明确未改变时才报告未提交。授权后尚无观察时沿用 ADR-0340 的未知效果规则。
4. **先观察提交，再通知或释放。** 实际新建后释放 DDL 锁，通知 ADR-0344 的对账任务一次。通知不等待扫描，后续删除不改变 CREATE 结果。DROP 选取获得 DDL 锁时该名字指向的代次，撤销后新读者立即失去准入。服务持有旧代到提交观察和活动记录交接完成，释放 DDL 锁后放手。最后一份持有释放时只退役一次。
5. **同一语句的绑定不跨代。** 例如视图解析已经使用 A，下一轮解析基表时同名目录换成 B，就让本次绑定失败。已经完成绑定的读者继续读 A，新语句可绑定 B。
6. **保留原语句的效果。** 成功移交时，Action 未收集效果才从原决定补取。已冻结的事实不随后来的观察改变。协议消息在原 JSON 预算内优先保留完整的禁止重试说明，详见 ADR-0203。

## 接受的妥协（诚实记录）

一个目录物化缓慢会延后其他目录的 DDL。普通读取仍可继续。CREATE 只确认 FE 在本地物化并发布成功，远端 REST 会话、BE 匹配和湖上数据读取仍可能失败。DROP 按名执行，重发可能删除刚刚重建的目录。

## 何时重新评估

- 若实测开发 DDL 等锁显著影响并发使用，再评估按名排队。
- 若需要跨 FE 重启保存定义，或支持按指定代次删除，先重新定义持久来源、竞争与恢复规则。
