---
id: ADR-0441
title: "Install scan drivers independently of computation"
domain: [pipeline-execution, provider-spi, runtime-filter, sql-test-oracles]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0158
    link: "ADR-0158-bounded-parquet-range-preparation.md"
    scope: "Scan-group ownership of successor preparation and independent request concurrency."
  - id: ADR-0159
    link: "ADR-0159-driver-polled-connector-scan-streams.md"
    scope: "Single-stream fanout and the placement of filters at the handoff."
  - id: ADR-0210
    link: "ADR-0210-sql-golden-is-canonical-rendering-of-typed-trino-results.md"
    scope: "Rule 8, the initial width in SQL suite manifests."
date: 2026-12-29
provenance:
  - "discussion: 2026-12-28 through 2026-12-29 independent scan and compute parallelism"
code-anchors:
  - "novarocks/query/statements/src/preparation/artifact/submission.rs"
  - "novarocks/execution/worker/src/worker_task_execution/compiled_package.rs"
  - "novarocks/execution/worker/src/compiled_scan_binding.rs"
  - "novarocks/execution/worker/src/connector_scan_source/stream/group.rs"
  - "novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs"
  - "novarocks/storage/fs/src/physical_reader/chunk_reader.rs"
  - "tests/sql/runner/library/src/session.rs"
---

# ADR-0441 让普通扫描与下游计算分别选择并行度

## 问题

一个 Worker 拿到三份可读的 Split 时，单条扫描流仍会顺序解码和计算运行时过滤器。即使下游能同时处理多块数据，也分担不了交接前的工作。怎样允许扫描重叠，同时保留少量 Split 驱动多路 Probe 的能力？

## 背景与执行事实

SSB Q4 的早期对照观察到打开动态过滤后总 CPU 时间下降、端到端耗时上升。开关同时改变了下游输入量，后续版本还改变了校验成本。该观察只能提示检查并发。实际并发还取决于 Split 供给、物理读取、CPU 和下游接纳能力。

FE 构造跨节点契约。窗口等计划可能依赖单路或多路，位置分片的接收端还要知道每个发送端的准确路数。[ADR-0361](ADR-0361-assemble-local-pipelines-and-transfer-prepared-drivers.md) 在安装时确定各流水线的完成参与者。

## 考虑过的选项

- **沿用一条流。** 实现简单，额外的 Split 无法贡献解码和过滤并行，设计否决。
- **按 Split 贯穿扫描和计算。** Trino 484 的叶子 Driver 可以直接推进下游。少量大文件会同时限制后续计算。本引擎保留整块交接，让下游独立取块。Databend 在宽度不同时也使用重分发。由于本引擎要保留少量 Split 下的计算并行，设计否决贯穿方式。
- **安装固定扫描组。** 采用 Velox 的 Driver 循环取 Split 思路。空闲算子有安装成本，取得输入才打开 Reader。根据远端输出水位动态创建 Driver 无法判断本地交接已经受阻，还要改变安装和失败收尾，成本否决。

## 裁决

1. FE 按显式会话、FE 部署和自动值确定必要的计划类别。通常由 Worker 按显式会话、本机部署和自动值依次选择计划允许的计算宽度。两端自动请求均取本机 CPU 数与 2 的较大者，保证单核也能满足多路窗口的下界。位置分片发送端由 FE 按会话、FE 配置或目标 Worker 报告的核数选准宽度，路由名册和执行使用同一数值。
2. 普通、无顺序要求且支持并行的扫描，在安装时按 Driver 线程数和 Task 扫描上限的较小者建好各路。线程默认取 Worker CPU 数。上限取 Worker 配置与显式会话请求的较小者，限制同一 Task 各组在途 Split 总和。没有单独的 Worker 扫描准入。保序等受限输入继续遵守原契约。
3. 每组共享一个队列、一份首次 RF 等待决定和一份预取预算。每路在允许接纳时领取，独立读页并在交接前求值 RF，SQL 剩余谓词保留原有的交接后语义。只有两侧均单路才省去交接。关闭当前 Split 后归还名额，最后一路收尾共享状态。预取提升沿用原 Split，不重复扣除供给。
4. 保留每组默认 4 个候选、64 MiB 的推测预算。单次解码请求并发独立设置，默认 4。正式读取和预取共用来源和进程的物理窗口，默认分别为 4 和 16。沿用原有内存与请求压力基线，增加 Reader 不扩大这些窗口。
5. 部署和会话使用 Trino 的键名与显式值域。计算宽度的显式请求须为正的 2 的幂。扫描驱动数的上限仅约束扫描。未采用的最小驱动数、初始 Split 数和调整间隔设置只做兼容校验。SQL 套件不再注入初始宽度，有布局要求的 SQL 显式写会话设置。保留 [ADR-0210](ADR-0210-sql-golden-is-canonical-rendering-of-typed-trino-results.md) 的值格式及 [ADR-0433](ADR-0433-record-sql-expectations-from-the-engine-that-owns-each-step.md) 的答案来源。

## 接受的妥协（诚实记录）

固定安装增加空闲算子和唤醒存储。同宽多路仍经队列交接。Task 间可能争用执行线程，单来源也可能先触及物理窗口。默认组合尚未在真实 OSS 上验证。计算宽度还影响无分区写入的写者数、文件布局与缓冲内存。

## 何时重新评估

若安装或交接成为可复现的主要开销，重新评估创建时机和同宽融合。若并发查询持续饥饿或积压 Reader，分别检查调度公平性与 Worker 准入。用受控 OSS 实验判断来源窗口是否需要借用机制。若写入产生显著的小文件或内存压力，单独评估写者宽度。
