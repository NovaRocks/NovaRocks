---
id: ADR-0481
title: "Wait for runtime filters once, before the first split"
domain: [runtime-filter]
status: active
supersedes: [ADR-0003]
superseded-by: null
partially-supersedes:
  - id: ADR-0027
    scope: "Activation as a planned fact. SQL still owns placement and wait proofs, and sealed facts still cross the roles one way."
    link: "ADR-0027-sql-runtime-filter-planning-ownership.md"
  - id: ADR-0353
    scope: "Activation as a fact each fragment needs to run a filter. The checks at plan construction remain."
    link: "ADR-0353-check-rewrite-semantics-at-plan-construction.md"
  - id: ADR-0209
    scope: "Rule 5 only where an optional wait of a runtime filter consumer is downgraded on the BE. The one shared graph and its read-only check of the completed plan remain."
    link: "ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md"
  - id: ADR-0269
    scope: "Ruling 3 where a plan freezes a static activation and a refused feedback wait falls back to it. The groups, their order and the one graph remain."
    link: "ADR-0269-cte-multicast-freezes-exact-branches.md"
  - id: ADR-0371
    scope: "Rule 3 where a local endpoint states how its consumer waits. Central numbering, local endpoints and independent local validation remain."
    link: "ADR-0371-bind-runtime-filters-on-fragment-endpoints.md"
  - id: ADR-0406
    scope: "The ruling that dynamic filters prune manifests once, only for what the first filter does afterwards. It now also tests the partition of each file. Later filters test statistics and identity partitions of a file, never a transform."
    link: "ADR-0406-discover-iceberg-files-while-splits-are-consumed.md"
date: 2026-12-31
provenance:
  - "discussion: 2026-12-30 至 2026-12-31 运行时过滤的首次等待与晚应用"
  - "reference: Trino 484 e2d50bb733e, ConnectorAwareSplitSource, DynamicFilterService, IcebergSplitSource"
code-anchors:
  - "novarocks/coordination/host/src/split/supply.rs (SplitSupply)"
  - "novarocks/query/statements/src/filter/feedback.rs (RuntimeFilterFeedbackState)"
  - "novarocks/connector/iceberg/src/typed_read/table_handle.rs (resolve_partition_spec)"
---

## 问题

探测侧扫描该为运行时过滤等多久，在哪里等，等不到时还能不能用上它？

## 背景与执行事实

运行时过滤只删去一定不匹配的行，Join 自己仍会核对，所以晚到或不到都不影响结果。区别只在能省多少工作。

| 过滤何时可用 | 能省什么 |
|---|---|
| 首批 Split 产生之前 | 整份清单、整个文件、远端查询的结果行 |
| 扫描进行中 | 尚未交出的文件、尚未处理的批 |
| 扫描结束之后 | 没有 |

前两类收益的决定权在 FE，因为 Split 由它取得。BE 拿到 Split 时，不该读的文件已经选进来了。两端各等一次还会让同一个慢过滤耗掉两份预算。

不是每个过滤都能帮到来源。连接器按列声明能力，例如 MySQL 只能下推一部分列。构建侧某一列可能提前确定为 `All`，表示它不会限制任何值。

## 考虑过的选项

- **BE 阻塞等待，FE 不等**。每个 Driver 首次读到数据时等一次。实现集中在一处，但文件和远端查询已经选定，等到的过滤只能逐行筛。设计否决。
- **两端各等一次**。覆盖两类收益，但预算会叠加，BE 等多久还取决于 Driver 何时走到等待点。设计否决。
- **共用一个截止时刻**。避免叠加，但要跨进程传递预算并处理时钟差，换来的只是 BE 少放过几批。成本否决。
- **FE 首等一次，BE 按批晚应用**。与 Trino 484 相同。采用。

## 裁决

1. **单次首等。** 只有 FE 为可选过滤等待。每个扫描一次，从允许分派 Split 时起算，长度取目录的 `dynamic-filtering.wait-timeout`。BE 不为可选过滤停下，每批读取当时最新的完整结果。
2. **只等用得上的列。** 等待名单是连接器声明能在读取前使用的列与该扫描消费的过滤的交集。名单为空就不等。全部有结论，或到期，即放行，不因为其中一个先到而提前放行。
3. **没有约束也要早说。** 构建侧某列确定为 `All` 时立即提交该列的结论，不等其他列收集完，等待者不必等到构建结束。
4. **必需范围不是过滤。** 物化视图刷新等指定的读取范围由 FE 强制准入，没有时限，也不能因超时跳过。它与可选过滤走两条路径。
5. **消费目标决定行为。** 按批筛行、收紧有序边界、FE 准入各对应一种目标。计划不再携带激活方式和粒度，因此写不出矛盾的组合。
6. **成环就不等。** 过滤的生产依赖本扫描的输出时，该过滤不进入等待名单，仍可晚应用。是否成环由 FE 在冻结前用完整计划的等待图判断。
7. **首批与之后用法不同。** Iceberg 的首批条件用来选清单，并逐文件核对分区值和统计。之后到达的条件只核对文件统计和 identity 分区值，不重算分桶、按天等变换。

## 接受的妥协（诚实记录）

BE 可能放过过滤到达前的几批，由 Join 筛掉。FE 收到范围不表示 BE 已收到精确集合，两者走不同的路径，不能承诺同时可用。名单中有一个通道很慢时，本可开始的扫描会等到期限。晚到的条件恰好能排除分桶或日期分区时，这些文件仍会读。已打开的文件只逐批筛行。Iceberg 读取器保留了按行组询问过滤器的接口，但生产装配没有接通，所以晚到的条件不会跳过行组。普通 Join 的精确集合受预算限制，键很多时 BE 只能得到不可用的结论，晚应用没有收益。

## 何时重新评估

- 若大量查询的主要耗时变成首等到期，考虑按代价决定每个扫描的预算。
- 若测量显示晚到条件常能排除带变换的分区，重新评估为它重算变换。
- 若 BE 漏过的早期批次成为主要开销，重新比较共用截止时刻的成本。
- 若精确集合的容量或传输表示改变，重新核对晚应用的收益范围。
