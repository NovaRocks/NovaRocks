---
id: ADR-0419
title: "Compare Iceberg endpoints once and recheck frozen descriptors"
domain: [provider-spi, frontend-mv]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0207
    scope: "Replace whole-endpoint discovery order, mandatory execution-time manifest-list reads and repeated file discovery for prepared Delta. Keep original admission and fresh endpoint checks."
    link: "ADR-0207-single-prepared-change-window-and-frozen-source-endpoints.md"
  - id: ADR-0271
    scope: "Refine endpoint comparison and rule 5 range production. A complete difference needs neither a second file comparison nor an eagerly materialized split list."
    link: "ADR-0271-iceberg-change-window-facts-and-complete-enumeration.md"
  - id: ADR-0406
    scope: "Only the open-time complete observation of an already prepared refresh Delta. Ordinary scans, full endpoints and fixed file sets retain their own discovery rules."
    link: "ADR-0406-discover-iceberg-files-while-splits-are-consumed.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 Iceberg change-window discovery, file pairing and endpoint revalidation"
  - "reference: Apache Iceberg 1.12.0, commit 212aa894e919ff9fdf89160da4aadcbe6858ac01"
symptoms:
  - "刷新已经比较过两个快照，执行时还要把所有清单再读一遍吗？"
  - "Iceberg prepared endpoint descriptor changed"
code-anchors:
  - "novarocks/connector/iceberg/src/read_snapshot/change_window.rs (WindowRead::observe, Candidates::select)"
  - "novarocks/connector/iceberg/src/change_planning.rs (compare_window_files, analyze_change_window)"
  - "novarocks/connector/iceberg/src/catalog_control/statistics/scoped_prepared_source.rs (IcebergPreparedSourceRead)"
  - "novarocks/connector/iceberg/src/catalog_control/statistics/scoped_prepared_split.rs (drive_prepared_split)"
  - "novarocks/connector/iceberg/src/typed_read/prepared_source_proof.rs (validate_prepared_endpoint, validate_referenced_specs)"
  - "novarocks/connector/iceberg/src/typed_read/split_enumerator.rs (WindowFiles::freeze, IcebergChangeWindowSplitEnumerator)"
---

## 问题

物化视图要读两个 Iceberg 快照之间的变化。哪些文件事实可以在准备时确定并共享，哪些事实必须在每次实际读取时重新取得？

## 背景与执行事实

From 是起点快照，To 是本次冻结的终点。对每种行内容，差集 Delta 的带符号贡献之和应等于它在 To 的可见次数减去在 From 的可见次数。文件搬移可以同时产生撤销和新增。同一文件仍在两端时，删除适用范围也可能发生变化。

| 文件在两端的情况 | 差集读取 |
|---|---|
| 仅在 From | 用 From 的删除信息排除当时已隐藏的行，撤销剩余行。 |
| 仅在 To | 按 To 的删除信息增加可见行。 |
| 文件存续，逻辑删除应用集合变化 | 保留一份 To 文件描述和两端删除视图，按 `VisibilityDifference` 输出可见性变化。 |
| 文件存续，应用集合相同 | 无差异范围。 |

[Iceberg 格式](https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/format/spec.md) 约定数据与元数据文件写成后至删除前不可变。快照是否还在表中、当前调用是否有权访问、读取时怎样解释字段，仍取决于本次请求和表元数据。

## 考虑过的选项

- **准备时比较一次，执行时复核端点（采纳）。** 复用不可变文件的解释和已确定的差异，重新取得本次访问权限和端点依据。每个读取者独立切分范围。
- **沿历史只看新增文件或跳过重写（设计否决）。** [Iceberg Java 的增量变更扫描](https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/BaseIncrementalChangelogScan.java) 跳过 REPLACE，并拒绝含删除清单的相关快照。这里必须支持先删除再合并文件的混合窗口，遗漏旧可见行的撤销会改变重复值的次数。
- **每次打开都重新发现两端文件（成本否决）。** 能顺带发现目录对象在准备后丢失，却让每次重复读取都重新下载、绑定和比较已经解释过的清单。端点仍可见与解释不变可由新取得的表元数据核对。
- **直接重放准备时的访问能力（设计否决）。** 省掉目录访问，却绕过权限变化、对象替换和快照过期。保存不可变差异不能延长旧请求的权限。

## 裁决

1. **先定读取资格。** 每次刷新按原目录代次、授权绑定、表 UUID、起止修订与解释 schema 准备窗口。同快照和完整祖先区间内的纯 REPLACE 可直接证明净零。最后一次操作为 REPLACE 或两端记录数相同都不足以证明净零。保留 `NotIncremental` 只读 To、`NetZero` 可读 To 和闭合空 Delta、`Difference` 可读 From、To 和 Delta 的边界。
2. **按依赖顺序发现。** 需要比较时，先取两端清单列表，再建立两端删除索引，最后读候选数据清单。各阶段按 From、To 及各自目录顺序处理实际读取与解释错误。并发完成顺序不决定首错。例如 To 的列表不可读时，尚不打开 From 独有的数据清单。只在配对时可知的矛盾在配对处报错。
3. **只排除确定无变化的共同清单。** 按端点核对清单引用及继承信息，包括序号、首行身份、分区解释与 schema。当前只有两端均无删除清单且没有待核的历史等值键时才略过等价的共同数据清单。其余情况保留候选。兼容的同一不可变正文可以解析一次，按两端各自的读域与删除索引分别绑定。保留删除来源重数和准确目标校验。
4. **一对文件只作一次决定。** 以文件路径配对，拒绝同端重复数据文件和跨端不可变事实矛盾。比较未裁剪的逻辑删除应用集合，包括种类、序号、分区和读取方式。用同一次决定生成窗口结论、相消前事件上界、文件字节、负权重可能性、可选分区提示与变化描述。保留删除向量基数校验和增减共用的提示预算。提示不可用仍完成比较。只有全部候选均无差异才可据此给出 `EqualEndpoints`。
5. **解释资格单独判断。** 隐式当前读在冻结的当前字段域解释两端，显式历史读沿原历史语义。若仅 From 的旧等值键缺少当前投影，仍须用历史 schema 核对整组键并完成两端观察及文件一致性检查。确认 To 有效后才给出 `FromProjectionUnavailable`，历史核对不授予 From 执行能力。
6. **每次实际打开重新核验。** 在本次权限下取得表元数据，检查原绑定、对象归属与 UUID。按 From、To 顺序核对所读端点仍可见、原快照描述及目录引用、父链与序号、冻结 schema 和默认值、名称映射、整数域、所用分区规范与历史存储类型。两端读取还核祖先关系。表头前进可以继续读原 To。若 From 已过期且 To 描述也改变，先报告 From 不可见。单独读 To 只复核 To。端点丢失或解释漂移按原错失败，禁止换读最新快照。
7. **差异与游标分开。** 已准备的 Delta 在复核通过后直接用冻结描述，不再下载清单列表或探读清单正文。数据和删除文件仍按本次权限读取。变化描述只需保留切分和读取所用的文件属性与删除视图，释放清单正文、无关列统计和配对索引。每个枚举器从头开始，按需推进当前文件和范围，独立停止。动态谓词包括 `none` 都不能缩短差集。原 From 或 To 全读、精确切片、独立统计及新开的显式窗口各自读取所需对象。
8. **枚举与消费分别证明。** 同一窗口可以共享描述与删除视图，按实际保留估算元数据占用，最后持有者释放时归还。仍有需求时，正常关源后才交末批与封口。空非末批、Worker 入队、撤回或关源失败都不能证明完整消费。发布仍取决于原计算的完整输入、Root 结束、参与者完成及领域核验。

本条更新 [ADR-0207](ADR-0207-single-prepared-change-window-and-frozen-source-endpoints.md) 的整端错误顺序和执行期重复发现要求，保留单次准备与真实观察。更新 [ADR-0271](ADR-0271-iceberg-change-window-facts-and-complete-enumeration.md) 的差集生成方式，保留计数与完整枚举合同。[Iceberg 扫描 ADR-0406](ADR-0406-discover-iceberg-files-while-splits-are-consumed.md) 的普通扫描和指定文件规则继续生效。

## 接受的妥协（诚实记录）

若准备后只有已解释的目录对象丢失，而授权、端点描述和实际所需文件都有效，已准备的 Delta 仍可成功。新准备和整端读取会在实际访问该对象时失败。未访问清单中的损坏也不会被主动发现。

两端列表、删除索引和候选文件在准备时仍可能很大。整表重写或广泛删除可使比较覆盖全表。按需切分省去了预建全部 split 的开销，FE 仍需持有变化文件及其删除视图。文件搬移还可能给下游带来大量最终相消的行。

## 何时重新评估

- 当产品要求执行时独立验证目录对象可读性，或存储不再保证文件不可变时，重新界定哪些对象必须在每次打开时读取。
- 若删除密集窗口的清单扫描或元数据保留成为实测瓶颈，评估可证明删除适用性不变的更细索引。精确目标核验和重复行的次数仍须保留。
- 若具备连续可靠的行身份和完整历史，再评估能否从搬移记录缩小文件配对及后续相消范围。
