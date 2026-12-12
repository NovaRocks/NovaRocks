---
id: ADR-0321
title: "Consume documented SQL fixture inputs"
domain: [test-fixtures]
status: active
supersedes: [ADR-0191, ADR-0199]
superseded-by: null
partially-supersedes:
  - id: ADR-0155
    scope: "The callers that provision shared fixture and reference inputs."
    link: "ADR-0155-fixture-provisioning-and-offline-verification.md"
  - id: ADR-0173
    scope: "Private REST binding, consumer deep validation, and ETag pairing."
    link: "ADR-0173-prepared-dataset-consumption-is-check-only.md"
  - id: ADR-0202
    scope: "Consumer check-only invocation in rule 5."
    link: "ADR-0202-benchmark-ready-after-complete-data.md"
  - id: ADR-0306
    scope: "Fixture selection in rule 3."
    link: "ADR-0306-resolve-sql-execution-conditions-per-case.md"
date: 2026-12-12
provenance:
  - "discussion: 2026-12-12 documented SQL fixture inputs and ownership"
code-anchors:
  - "docker/iceberg-rest/generate-config.py (generate)"
  - "tests/sql/runner/library/src/lib.rs (check_selected_run_inputs)"
  - "tests/sql/runner/library/src/dataset_fixture.rs (bind_prepared_dataset)"
  - "tests/sql/runner/library/src/fixture_context.rs (cleanup_shared_namespaces)"
  - "tests/cluster-harness/src/isolated_iceberg_rest.rs (IsolatedIcebergRestFixture)"
  - "tools/ci/lib/sql_suites.sh (ci_maybe_reset_exclusive_fixture)"
---

## 问题

SQL 测试怎样消费已经准备好的 catalog、对象存储与参照输入，同时明确哪些运行可以改动环境、哪些对象可以在退出时清理？

本裁决替代[机器共享 fixture 与 scratch](ADR-0191-machine-shared-fixture-and-bounded-scratch.md)
和[只读观察与变更结算](ADR-0199-readonly-observation-and-mutation-settlement.md)。

## 背景与执行事实

| 输入或资源 | 所有者与消费方式 |
|---|---|
| 共享 MinIO、stock REST、MV REST、Spark | 开发者以 Compose 管理长驻项目。工作树生成各自的角色目录、环境和 SQL TOML。OSS 形态沿用同地域对象存储与角色本地凭证。 |
| 独占 REST 和对象存储 | 需要 MV hook、文档图或明确独占条件的 SQL 成员消费第二个 Compose 项目。项目有独立网络、卷与端口。 |
| READY 发布 | producer 深检 staging 中的表和对象，再写完成标记。消费者读取标记指定的 warehouse 和 manifest，向共享 stock REST 注册准确的表引用。 |
| 参照输入与 HMS | 所选成员消费声明的镜像引用或准备回执。手工准备 HMS 的人员保管唯一 schema 对与实际快照。 |
| System 资源 | 场景在原期限内启动自身的私有 fixture 和角色，记录实际退出和清理。 |

## 考虑过的选项

- **沿用机器级运行协议（设计否决）**。机器锁、scratch 授权、日志和全局期限能统一裁定自动清理，但把普通 SQL 的接入和 DDL 取证绑到机器服务的内部状态。领域断言由实际客户端和 catalog 的观测给出。
- **所有 SQL 都启动独立 Compose 项目（成本否决）**。项目隔离可以直接覆盖服务级变更，默认套件将反复创建相同的对象存储、catalog、Spark 和连接。现有用例可通过唯一 schema 和工作树 warehouse 隔离普通数据，需控制服务的成员才承担这类开销。
- **共享长驻项目、显式独占项目与准备回执（采用）**。Compose 生命周期和原生运行者分别保有各自证据。调用者明确提供端点和所选构件。

## 裁决

1. **共享启动保留长驻容器。** 常规启动用 `docker compose up -d --wait --no-recreate`。维护者在升级窗口安排重建，卷按操作目的保留。runner 从 TOML 读取共享及独占端点并按实际成员预检。启动脚本、独占重置和供给属于调用方。
2. **独占窗口由调用方持有。** 普通运行绑定配置给出的独占项目。专用 CI 只在显式启用并且同组选集含独占成员时，在一次正式调用之前重置本项目一次。System 的私有拓扑继续由该场景负责。
3. **READY 一次读取，专用 schema 解除登记。** 每次实际调用对所选的每个数据集和比例读取一次 READY，以该响应指定的 warehouse 与 manifest 注册。在 FE 停止前，REST 解除登记省略 purge。全部解除后对空 schema 执行 RESTRICT。普通 CASCADE 跳过本次所有 READY 名称，含解除失败后留下的 schema。
4. **普通 schema 尽力清理。** 按本次唯一运行前缀与实际安装的可写 REST catalog 找出普通 schema，并保留实际 list 和 drop 诊断。HMS 用例按准确准备输入执行原有显式清理。角色实际退出、用例清理和 namespace 诊断各自取证。
5. **输入供给显式。** 镜像别名源自实际供给结果。参照镜像按声明从本机消费，非镜像参照读取准备回执。producer 保持深检及完整后写 READY。运行者持有自己的语句、客户端或场景期限。

## 接受的妥协（诚实记录）

共享服务的升级需要维护窗口。服务异常可能导致普通 schema 遗留。准备者为 OSS 临时前缀配置生命周期，标准数据使用独立的保留范围。独占工作树间通过外部窗口避免冲突。READY 并发发布后，已绑定的消费者继续依赖原发布数据仍在保留期内。

## 何时重新评估

当独占负载需要并行执行多个服务变更场景，或共享服务的故障频繁导致多套默认测试同时失效时，重新评估按调用生成独立项目的成本。若普通遗留对象跨越维护周期并持续干扰后续运行，以实际库存和失败诊断评估独立维护操作。若对象存储无法保留旧 READY 发布至现有读取结束，重新评估 producer 的保留契约。
