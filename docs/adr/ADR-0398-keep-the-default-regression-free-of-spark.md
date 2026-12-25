---
id: ADR-0398
title: "Keep the default regression free of Spark"
domain: [test-capabilities]
status: active
supersedes: []
superseded-by: null
date: 2026-12-25
provenance:
  - "discussion: 2026-12-25, default regression without Spark"
code-anchors:
  - "tests/sql/runner/library/src/case_conditions.rs (validate_declarations)"
  - "tests/sql/fixtures/iceberg_table.py"
  - "tests/sql/fixtures/object_store.py"
  - "tools/ci/local-full-ci.sh (prepare_local_fixture)"
  - "docker/fixture-inputs/provision.py (--without-spark)"
---

## 问题

默认回归要不要依赖 Spark？哪些性质必须由 Spark 验证？

## 背景与执行事实

许多用例只用 Spark 准备输入，例如没有快照的空表、缺少 field ID 的 Parquet、NovaRocks 自己不会建的列类型，或者只用它查看提交后的元数据。被测对象是 NovaRocks 的行为，与写入方是谁无关。每次启动 Spark 都要付出进程启动时间，Spark 镜像或其元数据库损坏时，这些用例会成片失败，掩盖真正的产品问题。

另一类用例验证 NovaRocks 与 Spark 或 Iceberg Java 互相读写。写出或读回的一方就是被测条件，换掉便不再是同一个测试。

## 考虑过的选项

- **默认范围保留 Spark，成本否决**。每次回归都覆盖互操作，但外部引擎的启动和故障会影响大量与它无关的用例。
- **把 Spark 写好的表作为固定文件提交，只用于少数文件**。可重放，但表元数据含绝对路径和目录状态，整表维护成本高。单个 Parquet 文件没有这个问题。
- **默认范围用 REST 请求、已提交文件和 NovaRocks 自身构造输入，Spark 用例显式运行，采用**。

## 裁决

1. 默认的 SQL 用例和 System 场景不调用 Spark。原生声明中 `spark = true` 必须同时是显式成员，runner 在读取声明时拒绝其他组合。System 场景遵守同一规则。
2. 输入按最低充分来源选择。先用 NovaRocks SQL，再用 REST catalog 请求改表元数据，最后用已提交的数据文件。核对提交结果时读取 REST 元数据或元数据表。
3. 由 Spark 或 Iceberg Java 写出、读回本身就是被测性质时，用例声明为显式成员，随全量运行。
4. 默认回归不准备 Spark 镜像，也不启动 Spark 容器。其他范围照常准备。

## 接受的妥协（诚实记录）

默认回归不再发现与 Spark、Iceberg Java 互操作的退化，要到全量或显式运行时才暴露。用 NovaRocks 写入再读回的用例，无法发现读写两侧犯同样错误的情况，REST 元数据核对只能补上其中一部分。

## 何时重新评估

当互操作退化多次漏过默认回归，或出现启动快、无需外部服务的独立 Iceberg 读写实现时，复核默认范围的互操作覆盖。
