---
id: ADR-0370
title: "Batch operator output under finite demand and size amplified rows before copying"
domain: [pipeline-execution, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0313]
partially-supersedes-scope:
  ADR-0313: "Rule 9 only, delivery of accumulated prefixes during drain. Keep step checks, the intake gate, drain responsibility and Exchange rules."
related: [ADR-0212, ADR-0281, ADR-0293, ADR-0319, ADR-0327, ADR-0361, ADR-0363, ADR-0367]
date: 2026-12-22
provenance:
  - "discussion: 2026-12-22, operator output batching and late evaluation errors"
code-anchors:
  - "novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs (build_node)"
  - "novarocks/execution/kernel/src/exec/operators/output_batch.rs (BatchedOutput)"
  - "novarocks/execution/kernel/src/exec/chunk/output_batch/size.rs (OutputExtent)"
  - "novarocks/execution/kernel/src/exec/operators/hashjoin/compiled_hash_join/phased_probe.rs (advance_probe)"
---

## 问题

局部算子如何合并稀疏结果、分批复制放大的数据，同时让有限 LIMIT 及时取得结果并保留已经启动的求值错误？

## 背景与执行事实

Driver 按步检查时间片、输入和输出准入。工作页限制一步能访问多少项，Task 的输出策略限制一批的行数并给出新列的逻辑字节软目标。一个工作页可能没有输出，多个工作页也可以共同产生一批。两条流各有一行结果就能满足 LIMIT 2。若每条流都等新输入才交短批，而上游已停放，LIMIT 就无法撤回。

| 位置 | 持有的事实 |
|---|---|
| 构建器 `build_node` | 本地流式路径上是否存在有限需求。余额、OFFSET 和撤回由原 LIMIT 管理 |
| 算子实例 `BatchedOutput` | 已接纳前缀、待交段及行位置来源。不同实例不能共同改写 |
| `OutputExtent` | 复制前按实际输出列选定的连续范围。内存归属与等待沿用 ADR-0367 |
| 探测与共享尾部 | 已判定的匹配对、尚未取列的部分和原范围交接责任。交给下游前不能宣布完成 |

## 考虑过的选项

- **每份输入立刻交付，或只交满批，均设计否决。** 前者保留大量稀疏小批，后者会让有限需求等待。Trino 484 的 MergePages 先交旧前缀，再移交较大页。DataFusion 使用半个行目标作为直接移交的参考。采用前者的顺序和后者的比例，沿用 ADR-0363 的字典估算。
- **先求完所有组或所有候选再交付，成本否决。** 这样可减少无序 LIMIT 对晚期错误可见性的影响，却要保留额外的中间结果并执行可能已无需的计算。Trino 的 PageJoiner 和 DataFusion 的分批探测允许提前返回。按 ADR-0327 保留实际请求的错误。
- **仅按行数取列，设计否决。** 同一宽值重复出现，多个分别合法的值拼在一起可能超过 Arrow 的 32 位偏移。借鉴 Velox 的投影长度估算、组固定及变长占用和跨父行展开。为避免让越界的大行与前缀同批，先判断下一行再追加。逐组格式化以获取精确长度会重复求值，成本否决。

## 裁决

1. **按实际需求求值。** Filter 对原输入求一次谓词，分页遍历掩码。连接按候选页求残余谓词，保存已推进但放不下的一对和判定结果。聚合只对选定的组段求最终值。一次求值内的错误照常返回。合法撤回可省去尚未开始且没有其他消费义务的工作，保留已启动调用的错误和必须排空的输入。
2. **有限需求先交已有结果。** 提示穿过本地投影、过滤、汇合和流式探测侧。一次判定完成就先交非空前缀。提示不跨远端 Exchange，发送侧由自己的 Partial LIMIT 启用。完整消费阶段保留原要求。提示不授予新输入或输出许可。
3. **放大前选段。** 按输出行目标和字节软目标选段，重复引用按次数计，零列也计行。定宽结果按输出宽度，变长聚合按组槽和载荷估算。UNNEST 由内核给出展开长度，宿主选择跨父行的页，可切长数组。首行允许单独越过软目标，后续会越过目标的行留给下一批。单行无法表示时照常失败。
4. **整块移交。** 行数或实测字节达到目标一半时，先交旧前缀再移交整块，仍遵守行上限。拼接两个这样的块至多将批数减半，却要复制全部行。小整块装不下时先交前缀。稀疏选择可分段接纳。来源、布局或顺序不兼容时先封批。
5. **交接后结算。** 仅替代 ADR-0313 规则 9 中排空时交付已累积前缀的约定。时间片、工作页和池压力本身均不封批。停止新摄取时，已领范围有未交结果就保持 Ready。自然结束时交尾批，最后一批被接收后才能结算范围或提交正常探测贡献。撤回、取消和失败丢弃未交部分。共享尾批不跨范围，Exchange 的分流和收发契约保持不变。

## 接受的妥协（诚实记录）

有限需求可能交出更多短批。整块前面也可能只剩一行。每对变长候选要多读长度，组槽与载荷只能近似序列化大小。无序 LIMIT 若先于下一段撤回就看不到该段的错误，中间 Project 提前请求下一段时仍会报错。不能根据最终行数倒推上游调用次数。

## 何时重新评估

若产品要求无序 LIMIT 的晚期错误与计划和批边界无关，重新评估全量求值及保存判定结果的成本。若测得组估算导致偏移失败或显著放大留存，且内核能在一次求值中低成本提供精确长度，再评估精确选段。若有短批吞吐或首批延迟的实测退化，重新比较整块比例和及时交付的位置。
