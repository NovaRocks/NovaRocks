---
id: ADR-0367
title: "Resume operator growth and retain shared build memory through consumption"
domain: [memory-governance, pipeline-execution]
status: active
supersedes: []
superseded-by: null
date: 2026-12-22
provenance:
  - "discussion: 2026-12-21 operator storage, growth boundaries and shared build ownership"
code-anchors:
  - "novarocks/execution/kernel/src/exec/hash_table/allocation.rs (AggregateAllocator::reserve_posted)"
  - "novarocks/execution/kernel/src/exec/hash_table/key_index/table.rs (KeyIndex::prepare_intern, KeyIndex::seal)"
  - "novarocks/execution/kernel/src/exec/pipeline/driver_step.rs (PendingGrowth, DriverStep::wait_for_growth)"
  - "novarocks/execution/kernel/src/exec/operators/hashjoin/build_finalize.rs (JoinBuildFrame::activate, FinalizedBuild)"
  - "novarocks/execution/kernel/src/exec/operators/hashjoin/build_csr.rs (CsrBuilder::allocate_slots)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_aggregate.rs (PendingAggregate)"
---

## 问题

算子怎样在大结构增长前让出执行线程，恢复时只记一次账，并在建表 driver 退出后继续说明共享数据占用的内存？

## 背景与执行事实

查询限额约束同一节点上的查询。原 Task 参与池调度，算子或共享阶段的子上下文说明谁持有数据。线程只在同步执行期间绑定上下文。查询可以同时持有旧表、待分配的新表余额和已经建好的其他块。

| 持有者 | 在何处续算 | 可以对外使用的内容 |
|---|---|---|
| 增量键索引 | 已求值的输入、首次代表位置与待换目录 | 先前批次已经发表的组号 |
| 聚合调用列 | 原调用、状态块及已初始化长度 | 本批完成更新后才能推进计行与边界发布 |
| Join 建表 | 已领取的 Hash 分区、CSR 转换或位图准备 | 分段初始化完成并通过原屏障后才交给读取方 |

ADR-0205 确定键的等价类和实例内编号，ADR-0212 确定物理行关系与需求退休。ADR-0318 的查询层级、ADR-0337 的增长抵扣和首因、ADR-0339 的上下文寿命、ADR-0341 的集群仲裁和 ADR-0345 的池限制继续有效。这里补充各算子如何应用这些规则。

## 考虑过的选项

- **每批或每个元素都预登记并支持暂停，成本否决。** 能提前发现部分短时峰值，但会把中断位置带入聚合函数、编码库和写入收尾。Trino 的 BigintGroupByHash 和 HashBuilderOperator 在换表与建表边界更新需求。已有真实分配归属和步界限流时，按这些边界保管游标即可。
- **只在步骤末检查换表，设计否决。** 代码简单，但旧表仍在使用时会直接申请整份新表。略过 Hash 预扩只会把同一必要增长推迟到插入过程。
- **由各个领取者分配分段，成本否决。** 可以分散少量容量申请，却需要为每次领取保存待分配状态。阶段开始时已有行数与分段数。集中分配容量后，按元素初始化仍可并行。
- **把共享表归给最早完成构造的实例，设计否决。** 方便读实例峰值，但 Probe 和外连接尾行仍能在该实例退出后读表，诊断会提前失去真正持有者。

## 裁决

1. **按存活期分块。** 代表键向尾块追加，每个已发表位置稳定。封存时完成尾块，直接交付已有可读块和索引，保留原比较、NULL、首次代表与导出语义。聚合状态由调用列共享底层块，候选淘汰后可回收或复用，仍有别名的内容继续存活。
2. **三个增长边界。** 键目录换表、聚合状态新块和 Join 建表阶段按新增布局登记。旧存储仍在时继续计费。Hash 分区预扩属于建表必需增长。已经接收的工作由原算子保管，只有可续算的 driver 步能够报告内存等待。同步调用按实际增长归属并在原安全点检查。
3. **一笔余额。** 先检查原停止和限额，按本步增长与原 Task 的池限制决定等待。挂起时保留原余额和业务位置，释放锁与线程绑定。醒后复查。实际申请只在本次操作内抵扣该余额，独立申请自行记账。完成、取消或失败均归还未用部分，实物随最后持有者释放。
4. **阶段分配与领取分开。** 原初始化者登记 CSR 或位图全部分段的底层容量，得到执行机会后只分配容量。领取者逐页初始化并交回原段。等待转换期间其他 driver 只等原依赖。本 driver 持有未兑现增长时只报告内存等待。排空、取消与需求退休继续沿原出口。
5. **按持有者诊断。** 建表激活时从原 Task 开立一次 HashBuilderOperator，阶段和成品各自持有引用。已有页只增加引用。聚合、分组 TopN、写入和写入收尾分别使用 HashAggregationOperator、GroupedTopNOperator、TableWriterOperator 和 TableFinishOperator，职责名独立于 profile。写入 actor 与其投影使用同一实例。Top Consumers 汇总同名当前正用量，实例峰值按最大值读取，两者不能相加。

## 接受的妥协（诚实记录）

普通同步调用仍可能在返回前形成短时峰值，批量上报也可能漏掉已经释放的临时量。保留可读块会留下部分尾部空位，结果别名还会延长部分存储的寿命。池内未兑现的余额会影响并发查询，即使相应存储尚未分配。阶段集中申请容量增加单个转换者的工作量，换取领取流程只需保存初始化进度。

## 何时重新评估

若实测显示某个同步调用持续引发进程保护，先比较分段前后的峰值、吞吐量和恢复成本，再决定是否增加等待边界。若分段数量增长使容量申请成为建表长尾，重新比较集中与分散申请。若大量低占用尾块长期被结果别名持有，按存活字节与重写峰值评估是否值得重新打包。
