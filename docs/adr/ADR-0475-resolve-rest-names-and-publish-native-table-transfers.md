---
id: ADR-0475
title: "Resolve REST names and publish native table transfers"
domain: [provider-spi, frontend-dml]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0175
    scope: "Permit bounded retransmission within a single publication with renewed authority. Retain prior uncertainty and delegate ordinary purge to REST."
    link: "ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md"
  - id: ADR-0176
    scope: "Add native REST rename and register requests and use hierarchical namespaces."
    link: "ADR-0176-iceberg-rest-request-vocabulary-and-supported-server-floor.md"
related: [ADR-0179, ADR-0292, ADR-0468]
date: 2026-12-31
provenance:
  - "discussion: 2026-12-29 Trino 484 Iceberg REST table transfer and deletion"
code-anchors:
  - "novarocks/connector/iceberg/src/catalog/rest/names.rs (resolve_table)"
  - "novarocks/connector/iceberg/src/catalog_control/catalog_mutation/rest_handoff.rs (prepare)"
  - "novarocks/connector/iceberg/src/catalog/catalog_request.rs (CatalogPublicationRequest)"
  - "novarocks/connector/iceberg/src/rest_protocol/http/retry.rs (send_operation)"
---

## 问题

SQL 中的名字、目录实际标识和存储文件的所有权可能不同。如何让一次改名、登记或注销在重试、失答和同名重建时仍有可解释的结果？

## 背景与执行事实

SQL 先检查执行过程及对象权限。REST 目录决定调用者能看到哪些对象、是否接受变更。存储访问沿用各角色自己的身份。登记现有表不会生成新 UUID 或新快照，因此看到相同的 UUID 和元数据文件不能证明本次请求成功。

## 考虑过的选项

分两次创建和删除条目会暴露中间状态，也无法保留目录对改名的原子性。客户端在删除后自行清理文件会与服务或接收方争夺删除权。跨身份共享映射会把一方能看见的名称带入另一方的解析。

## 裁决

1. 目录代次内按实际身份、受托状态、父命名空间和对象类别解析名称。显式语句凭据绕过共享名称缓存。仅匹配唯一拼写。分页读完再决定，缓存列表未命中时重新列一次。失效时更换缓存代次，禁止在途的旧列举回填。已绑定的访问保留实际标识，原语句继续使用 SQL 名称核对来源。
2. 原生改名在一次 POST 中提交源和目标。注册读取选定文件，提交完整路径，按响应中的 UUID 和路径核对。普通注销发不带清理参数的 DELETE，普通删表请求服务端清理。禁止把注销前的指针当作注销回执。受管存储仍需验证原对象。
3. 每次发送单独取得授权，保留原目标、请求正文、操作号和有效期内的幂等键。中途收到明确拒绝不能抵消先前未决的效果。无重放保证的按名删除失答后停止发送。只凭后续目录状态不能把未知改为成功。
4. 新表显式位置优先。交给服务分配位置时，普通建表可能在加载前已可见。缺表替换仍请求暂存，已有表替换保留原址。

## 接受的妥协

跨目录没有单一事务。普通注销要求操作者停写，排空清理并另行保存最终指针。服务端删除完成不保证所有文件已立即回收。名称缓存可能短时看不到外部变更，本地目录变更则让该代次内所有身份重新解析。

## 何时重新评估

当目录提供带最终指针的专用注销回执、条件删除或可验证的跨目录提交协议时，重新评估停写窗口和核对流程。
