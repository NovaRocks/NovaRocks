---
id: ADR-0292
title: "Install catalog definitions and credentials per native role"
domain: [catalog, connector, configuration, query-placement]
status: active
supersedes: [ADR-0115]
partially-supersedes:
  - id: ADR-0125
    scope: "Backend installation and reconstruction are bound to role-local deployment, while the original runtime pin, provider proof and retirement remain active"
    link: "ADR-0125-query-leased-catalog-runtime-and-provider-binding-evidence.md"
  - id: ADR-0151
    scope: "Locally installed catalog authority replaces purpose/name/generation credential references, while original consumers still drive renewal"
    link: "ADR-0151-credential-renewal-is-driven-by-the-consumer.md"
  - id: ADR-0175
    scope: "Rulings 7 and 10 use role-local OAuth2 deployment; ruling 13 retains frozen routes while the deployment must authorize every credential origin. Mutation evidence remains active"
    link: "ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md"
  - id: ADR-0201
    scope: "Role-local deployment replaces the credential registry as the ECS configuration source, while IMDSv2 and immutable scoped signing remain active"
    link: "ADR-0201-role-local-node-credential-sources.md"
  - id: ADR-0283
    scope: "Role-local properties replace the v3 snapshot renderer; the equivalent static listing scenario takes over the original evidence. Schema ownership and actual FE identity remain active"
    link: "ADR-0283-bind-test-catalogs-before-fe-startup.md"
superseded-by: null
partially-superseded-by:
  - id: ADR-0469
    scope: "角色沿原表委派重建 USER 上下文。独立端点只使用本角色可以取得的等价授权。"
    link: "ADR-0469-bind-iceberg-storage-credentials-to-the-table-access.md"
  - id: ADR-0343
    scope: "References to other StateStore families in rule 6 and upgrade notes only."
    link: "ADR-0343-keep-catalog-publication-local-and-recover-mvs-from-iceberg.md"
date: 2026-12-01
provenance:
  - "discussion: 2026-11-30, catalog installation and private authority per native role"
code-anchors:
  - "novarocks-server/library/src/deployment_config/catalog_batch.rs (prepare_role_catalogs)"
  - "novarocks-server/library/src/deployment_config/catalog_declaration.rs (PreparedIcebergDeclaration)"
  - "novarocks/server/coordinator/src/topology/catalog_manifest.rs"
  - "novarocks/worker/src/catalog_manager.rs"
  - "novarocks/connector/iceberg/src/execution_authority.rs"
---

## 问题

同一集群的 FE 与 BE 如何从各自的部署输入安装 catalog，并让每个 fragment 只在具备实际定义和访问授权的 BE 上运行？

## 背景与执行事实

FE 负责目录物化和查询计划，BE 负责执行 fragment 和访问对象存储。生产角色独立启动，因此 FE 无法替 BE 安装本地身份。HTTP 目录的授权客户端另有自己的 token 生命周期。`CatalogHandle` 在 FE/BE 之间提供比较依据，角色本地定义负责将 handle 变成实际能力。

## 考虑过的选项

1. **延续 StateStore 动态定义与 FE 投影，设计否决。** 角色本地 secret 与作用域不由 StateStore 或 FE 代表，且 BE 必须用实际安装的配置校验请求。
2. **将完整定义随每项 Task 发送，设计否决。** FE 传入的定义不能建立 BE 本机信任，体积也随引用规模重复增加。
3. **生产角色本地文件、开发模式使用 FE 内存，采用。** 角色在启动前独立校验，调度和执行以实际 catalog handle 求交集。

## 裁决

1. 静态生产部署在每个正常角色进程中预检一批 Trino 属性文件和同名 NovaRocks 扩展。Provider 验证当下角色真正消费的属性和材料，校验整批后才进入启动副作用。FE 可独立承受某个已预检 catalog 的运行期不可用，试探性失败仍沿原物化状态。
2. 公开 `CatalogHandle` 按准确名称与角色筛选前的规范声明派生。摘要包含公共字面、引用形状、经过校验的范围集合和可信 origin。秘密字面留存在本角色的输入，摘要记录其存在及形状。原 generation pin 和退役控制保留实际租户、版本和运行事实。
3. BE 宣告不可变清单承诺，FE 只对完成认证和精确心跳的同岛进程分页读取。原 BE、游标、负载上限和根的全量校验共同发布新放置投影。读取在串行心跳之外等待。就绪和完整清单各自取证，迟到结果仍要求原进程身份。
4. FE 从实际编译 scan、writer 与布局阶段冻结每个 fragment 的 catalog 需求，并与活拓扑交集求放置。BE 在准备 Task 时从实际编译的扫描、写入和写入布局取得目录子集，逐项核对原 NodeExecution 授权与本机安装的定义，再进入 Provider I/O。无候选报告 `NO_NODES_AVAILABLE`。已派发的引用缺失或版本不符报告 `CATALOG_NOT_AVAILABLE`。替换 attempt 使用同查询的冻结目录与新的合法拓扑。
5. REST 的 FE 与 BE 各自持有本角色认证和签名材料。FE 沿实际表观察冻结准确的 endpoint 或 load-table 路由、表 UUID 和 scope。BE 使用这条冻结路由取得、续期并签署自身 S3 请求。部署 URI 的 origin 是本角色默认的信任根，额外 origin 由角色文件列出。FE 派发前审查公开来源，BE 发送认证前复核本机接收范围，重试保留原路由。OAuth 获取和刷新由各角色的 REST owner 分别结算。已派发变更继续按原派发证据、真实退出和独立 publication budget 判定。
6. 开发构建可选择无认证内存动态模式。FE 显式使用 `store = "memory"` 并持有临时定义，BE 使用同一模式省略 store。每次重建分配新版本，已 pin 的旧版本由原作用域退役。发布构建使用静态角色文件。MV 引用检查和其他 StateStore 家族保留各自的所有权。

## 既有约定

- [ADR-0115](ADR-0115-catalog-desired-state-source-modes.md) 的期望态来源由角色静态目录与开发内存模式接管。整批来源校验与单个运行期物化的失败边界延续。
- [ADR-0125](ADR-0125-query-leased-catalog-runtime-and-provider-binding-evidence.md) 的运行态 pin、准确 Provider 与真实退出仍由原 owner 保管。执行阶段的安装来源改为 BE 角色本机确定的能力。
- [ADR-0145](ADR-0145-freeze-query-semantics-before-attempt-access.md) 的原查询语义冻结延续，替换时按实际 fragment 重新求符合原要求的节点。
- [ADR-0151](ADR-0151-credential-renewal-is-driven-by-the-consumer.md) 延续消费方负责续期、原表路由和 scope 的约定。本机部署提供 REST 与存储能力。
- [ADR-0175](ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md) 第 7 条改用角色本地认证配置，第 10 条改用经配置授权的 token 刷新与交换。第 13 条的冻结 BE 路由、无二次会话、原表 UUID 校验延续。额外认证接收端受两角色各自的明确 origin 授权。变更派发与证据判据延续。
- [ADR-0201](ADR-0201-role-local-node-credential-sources.md) 的 ECS IMDSv2 和文件 scope 仍由本机存储 owner 保管。角色文件提供已冻结的 metadata 和 data 范围。
- [ADR-0283](ADR-0283-bind-test-catalogs-before-fe-startup.md) 的 fixture 启动前绑定、schema 归属和实际 FE receipt 延续，公共 renderer 为每个角色封存独立目录。

## 接受的妥协（诚实记录）

滚动换代期间，一台 BE 的定义更新会临时减少使用原版本的 fragment 的可选节点。准确清单使其余合法工作继续调度。外部 rollout 应为两个岛及其 catalog 版本预留容量，部署回退以同版本的二进制、角色配置与授权范围成套执行。

原 v3 快照和凭据 registry 的输入须在切换前转换。旧动态 StateStore 中的 catalog attachment 不再作为启动输入，真实湖对象和其它 StateStore 家族继续由各自的 owner 保管。静态目录可通过配置重建，开发目录随 FE 代际消失。

以下扩展允许 `https://catalog.example` 的 catalog 身份访问指定的独立凭据端点。FE 与需要该路径的 BE 各自在同名扩展中声明。

```properties
iceberg.rest.allowed-credential-origins=https://credentials.example
```

## 何时重新评估

需要生产动态 catalog、用户身份透传、跨身份凭据委派、静态文件热加载或新的存储 authority 时，应先明确来源、版本、scope 及真实退出合同。

## Iceberg REST 文件委派

[ADR-0469](ADR-0469-bind-iceberg-storage-credentials-to-the-table-access.md) 调整本决策中的表授权范围。角色沿原表委派重建 USER 上下文。独立端点只使用本角色可以取得的等价授权。
