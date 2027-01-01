---
id: ADR-0493
title: "Poll Hive partition and directory loaders together"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive incremental enumeration and cancellation"
  - "reference: Trino 484 HiveSplitManager, BackgroundHiveSplitLoader, HiveConfig and HiveErrorCode"
related: [ADR-0406, ADR-0486, ADR-0490, ADR-0492]
code-anchors:
  - "novarocks/connector/hive/src/read/partition.rs (Prepared::load, batches)"
  - "novarocks/connector/hive/src/read/splits.rs (Source, directories, files)"
  - "novarocks/coordination/host/src/split/supply.rs (SplitSupply::wake)"
  - "tests/system-test-runner/src/scenarios/hive_incremental_splits.rs (HiveIncrementalSplits)"
---

## 问题

一次查询选出 21 个分区。第二次请求分区详情尚未返回，第一批已有可读文件。怎样让工作节点先开始读取，仍能在完整查询需要的末批分区消失时返回失败？

## 背景与执行事实

[Trino 484 的分批](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/HiveSplitManager.java#L336-L375)先划分候选名，再用当前动态域减少请求。[分区计数](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/BackgroundHiveSplitLoader.java#L347-L365)在取出单项详情时发生。NovaRocks 的 SplitSupply 对正在运行与已暂停的取批都能接收通知。

## 考虑过的选项

顺序列目录会让慢请求挡住其他分区。为每个分区单独启动后台任务又要单独安排排队、背压与退出。现有来源能保留异步请求并在下一轮继续推进。

## 裁决

1. FE 以一次扫描的来源为单位推进分区和目录。候选沿用已保留的元组或从头重放的压缩域。按 `hive.metastore.partition-batch-size.min` 从 10 起步，翻倍至 `.max` 默认 100。拿到目录名额后用当前可用的分区动态域筛选，筛空则继续。按原名取详情，取出一项计一次，超限发生在该项列举前。
2. 每次扫描最多同时推进 `hive.split-loader-concurrency` 个游标，默认 64。同一目录实例的所有扫描共享 `hive.max-split-iterator-threads` 个异步操作名额，默认 1000，覆盖详情请求和目录推进。名额随操作结束或撤销归还，文件和切分进度保留在原来源。
3. 取批时使用协调节点已有的异步运行时。已就绪的范围可先交付。暂时没有范围时登记唤醒，所有输入和在途工作耗尽才能成功结束。分区消失以独立原因返回 `HIVE_PARTITION_DROPPED_DURING_QUERY`。首个错误保留至关闭。
4. 取消或 LIMIT 撤销需求时经原调度路径关闭来源，停止游标、释放待交付结果和名额，唤醒等待者。迟到的网络响应没有独立的生产任务可以重启。已交付的范围按原 Task 协议处理。

## 接受的妥协（诚实记录）

分区名可以一次取得，目录列举和分区详情则按需推进。并发读取不保证不同目录之间的交付顺序。清单仍须先核实目标。客户端可能在已有部分数据后收到失败。连接归还和对端处理完请求的时刻可能不同。

## 何时重新评估

引入 Split 积压与限速、目录缓存或动态过滤等待时，继续用可暂停的协议端验证唤醒、消费顺序与关闭。
