---
id: ADR-0400
title: "Read Iceberg manifests in parallel under slots owned by the catalog generation"
domain: [connector, iceberg, configuration]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0298
    scope: "The resource ruling that one manifest body is charged and released before the next one is opened."
    link: "ADR-0298-iceberg-scans-prune-manifests-from-pinned-summaries.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-25 parallel manifest reads and lazy discovery"
code-anchors:
  - "novarocks/connector/iceberg/src/read_snapshot.rs (select_manifests, ObservationSource)"
  - "novarocks/connector/iceberg/src/read_snapshot/manifest_jobs.rs (ManifestJobs, MIN_PARALLEL_MANIFESTS)"
  - "novarocks/connector/iceberg/src/catalog_config.rs (IcebergCatalogManifestReadConfig)"
  - "novarocks/connector/iceberg/src/metadata_context.rs (planning_manifest_jobs, scan_manifest_jobs)"
---

## 问题

FE 读一张 Iceberg 表的多份清单时，可以同时读几份，由谁限制，结果和错误怎样与逐份读取保持一致？

## 背景与执行事实

| 事实 | 说明 |
|---|---|
| 清单之间没有依赖 | 快照号、序列号和行 ID 的继承起点都写在清单列表的描述里。每份清单可以单独读取、解码并换算成文件与删除记录。 |
| 删除匹配需要全部清单 | 一条删除可能作用于其他清单中的文件，所以匹配在全部清单读完后统一进行。 |
| 解码占用 CPU | 对象读取是异步 I/O，Avro 解码和条目换算是同步计算，不能在推进查询的线程上执行。 |
| 调用者分两类 | 持有完整请求（`ConnectorRequestContext`）的规划统计和打开扫描可以把工作交给作业。只借用控制对象的调用者，以及经 `SnapshotIoGate` 读取的统计发布、已准备来源与维护重写，仍在原操作内逐份读取。 |
| 元数据记账 | `ConnectorMetadataBacking` 累计每份原始字节与解码结果，归还时核减，本身不设上限。 |

## 考虑过的选项

- **每条语句一份并发额度（设计否决）。** 单条语句容易估算，语句多时总并发随语句数增长，对象存储和 FE 的 CPU 都没有界限。
- **统计与扫描共用一份额度（设计否决）。** 配置少一个。一条统计大表的语句会让其他语句的扫描排队。Trino 484 同样把两者放在两个线程池里。
- **专用线程池（成本否决）。** Trino 用线程池同时表达并发和执行位置。这里已有注入的 Tokio 运行时，信号量加 `spawn_blocking` 得到同样的界限，不需要再管理一组线程的启停。
- **读完一份就交付一份（待评估）。** 首批更早，内存更少。完整观察的调用者一次拿走整份列表，得不到好处。取批的来源可以另行采用。

## 裁决

- **先选后读。** `select_manifests` 按列表次序去重、核对描述、解析分区规则并按摘要裁剪，全部完成后才读第一份正文。列表自身的矛盾因此先于正文错误报出，错误不依赖哪份清单先读完。
- **额度归 catalog 代次。** `IcebergMetadataContext` 持有两组槽位。`iceberg.planning-threads` 用于规划统计，`iceberg.split-manager-threads` 用于打开扫描和物化视图目标。同一代次的语句共享它们。名称、写法和默认值照 Trino 484，分别是核数的 2 倍，以及核数的 2 倍且不超过 32。配置为 0 时逐份读取。
- **槽位跟随实际工作。** 槽位和活动守卫随作业进入阻塞线程，解码结束才归还。调用者提前丢弃操作时，尚未结束的解码仍占用槽位。
- **小清单集不排队。** 不足 4 份时由原操作逐份读取，不领取槽位，小查询不会排在别人的大表后面。4 取自 Trino 的 `TableStatisticsReader`。
- **结果按列表位置合并。** 完成次序不影响文件次序、统计值、删除匹配和行 ID。
- **失败取位置最靠前的一份。** 首个失败出现后不再启动新作业，等已启动的作业退出，再返回其中位置最靠前的失败。作业按列表次序启动，所以它就是逐份读取会报出的那一个。停止与期限在等待槽位和读取对象时都生效。
- **记账逐份进行。** 每份清单的原始字节在读取前入账、解码后释放，解码结果各自持有回执。并行期间，同时存在的清单份数不超过槽位数。

## 接受的妥协（诚实记录）

- 并行时，FE 同时持有多份原始字节和解码中间值，峰值随槽位数上升。元数据记账如实反映，但不会因此拒绝。
- 描述冲突现在先于较早位置的正文损坏报出。两者都是表损坏，只有错误消息不同。
- 失败后要等在途作业结束，错误返回会晚于第一份失败的时刻，最多晚一次对象读取和解码。
- 统计发布、已准备来源和维护重写没有受益。它们在语句的 CPU 作业中续接，一次只容纳一个读取请求。
- 4 份的界限沿用 Trino，没有在本系统测量过更合适的值。

## 何时重新评估

- 统计发布或维护重写的清单读取成为耗时主体时，评估让它们的续接方式容纳多个读取。
- 观察到 FE 因并行解码出现内存压力时，按实际峰值评估默认值，或按字节限制同时读取的清单。
- 取批来源改为按需发现时，复用单份清单的读取与换算，重新确认交付次序和取消后的退出。
