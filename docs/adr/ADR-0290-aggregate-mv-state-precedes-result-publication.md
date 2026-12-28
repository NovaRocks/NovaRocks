---
id: ADR-0290
title: "Aggregate MV state precedes result publication"
domain: [frontend-mv]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0430
    scope: "State is optional and can be paused. Keep the order of state and result publication."
    link: "ADR-0430-choose-materialized-view-refreshes-from-current-inputs.md"
  - id: ADR-0333
    scope: "Leading-window deltas, prefix verification and explicit rebuild. Private layouts and state-before-result publication remain in force."
    link: "ADR-0333-verify-materialized-view-refreshes-within-the-statement.md"
date: 2026-11-30
---

# ADR-0290 聚合 MV 先提交私有状态，再发布可见结果

UEA-7B4 于 2026-11-30 接受此决策，承接 [ADR-0278](ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md) 和 [ADR-0282](ADR-0282-materialized-view-mutations-use-lake-evidence.md)。

实现覆盖、故障场景和准入结论以 UEA-7B4 同一候选的验证收据为准。

## 决策

一个聚合 MV 有一个公开的 Iceberg 结果表 S 和一个 Iceberg v3 私有状态表 T。CREATE 暂存 S，按该操作的身份建立 T，观察到 T 的准确 UUID 后才公开 S。S 的列来自定义的可见输出。T 保留完整分组键、分支身份、稳定哈希、组行数和绑定到普通函数重载的有界状态。S 的根绑定记录 T 的名字、UUID 和状态布局。每次 S 发布的 P 记录实际使用的 T 快照、定义绑定及所有源出现位置的准确端点。历史 P 通过自己的绑定解释历史布局。

T 的逻辑分组以完整的 SQL 类型和值为准。哈希用于放置和查找。空值和浮点键沿已冻结的分区值语义规范化，哈希碰撞由完整键区分。布局固定哈希算法的身份和输入列顺序。Iceberg 桶数与排序是可演进的物理属性。

一次刷新在原语句内冻结 S、T 和源端点。健康且源端点逐项相同的刷新以零行更新和正常终页完成。需要维护状态时先计算 T 的变化，以观察到的 T.main 为条件提交。状态快照摘要和表属性中的最近记录由同一次提交写入。确认原 T 请求结果后，S 才能从准确 T 快照生成可见输出。一个领先 T 可以由重启后的普通 REFRESH 接续。相同端点的续发由 T 提供输入。

S 增量发布以核验实际内容和文件位置时的 S.main 为条件。存在可重放的领先增量前段且本轮会写 T 时，先在适用 P 和 B 所属的准确 S 快照上独立核验该段撤回。任一份数不足即结束语句。核验范围包括原 S/T UUID、快照及准确窗口。发布时再次核验净撤回。全量发布按 ADR-0282 在实际父快照上覆盖数据，并在每轮核对原根绑定。每笔已生效的 S 都对应 P 记载的完整源端点，即使另一笔较新的发布先到达。

语句内的一致性失败保留已生效的 T 和当前 S/P。普通刷新可以在撤回历史合法过期后用可证明的 T 重写 S。T 缺失、对象替换或外部状态提交违约时，显式重建以本次操作身份建立新的 T，并由 S 的同一提交切换根绑定。确切归属和 UUID 共同决定 DROP 可清理的 T。已公开孤儿的收束与完整历史保留按相应运维规范交接。

## 同一查询内的按组重算

贡献抵消、旧状态核验和组生灭先由冻结的 Δ 和 T 基线决定。需要局部重算时，保留一次准确的组键集合 R，在同一维护查询内以完整键作 NULL 安全的半连接，在固定 To 上读取原定义并重建 R 的全部状态。哈希帮助放置，准确键决定匹配。可用的 Iceberg To 文件切片须覆盖受到该窗口影响的完整组。规划使用组件各自的读取量选择维护策略。

修订号 57 的计划携带必需的本地构建存在性反馈。R 由一个实际调度的 Task 汇合其本地全部构建分区，并向 FE 报告准确的存在性。计划验证每个 To 扫描到原探测侧的独占路径，直接流入探测片段的邻接片段保留各自身份，等待图统一排除循环。FE 按原执行身份、生产 Task、反馈声明和通道接受该事实。非空时，FE 对每个已绑定 To 扫描开启原 split 枚举。确认为空时，FE 向每个原 To 扫描实例送出空 EOS，各扫描只在自己的实际确认齐备后记录空作用域。出错或取消沿原语句退出，已经开始的访问保留实际退出义务。关闭普通可选运行时过滤器后，结果仍由准确键和原执行收据决定。

## 取舍

把维护状态与 S 一起写会使可见结果存储绑定函数状态格式，也使同一状态更新在冷进程间缺少独立的提交证据。先提交 T 允许按原请求追踪状态结果，代价是两次外部提交和可能暂存的领先状态。通过固定父快照、独立前段核验以及 P 的准确绑定，使这个间隔可恢复。普通刷新沿用现有的外部调度与本 FE 活动协调。
