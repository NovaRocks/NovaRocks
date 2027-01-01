---
id: ADR-0503
title: "Reuse scan membership at file open"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-02
provenance:
  - "discussion: 2026-12-31 Hive dynamic filters before open"
  - "reference: Trino 484 HiveSplitManager, BackgroundHiveSplitLoader, HivePageSourceProvider"
related: [ADR-0415, ADR-0426, ADR-0443]
code-anchors:
  - "novarocks/execution/kernel/src/exec/operators/runtime_filter/compiled.rs (ScanRuntimeFilters::visit)"
  - "novarocks/execution/worker/src/connector_scan_source/dynamic_filter.rs (ScanFilter, consult)"
  - "novarocks/connector/hive/src/read/partition.rs (Prepared::load)"
  - "novarocks/connector/hive/src/read/pages.rs (Provider::create_page_stream)"
---

## 问题

事实表每天一个文件。构建侧最终只命中 1 日和 3 日。FE 把 2 日的 Split 交给 Worker 之后、打开之前，构建结果才到。如果只在枚举分区或读取行后检查，2 日的文件仍有读取开销。如果只看日期上下界，也无法排除中间的 2 日。

## 决定

FE 只在第一次取批前按目录的等待时间等候，默认零等待。后续快照可以减少详情请求、目录枚举与 Split 交付。已经取出的分区仍计入上限。运行条件不能补齐静态过滤要求。

每个驱动领取流时取得原扫描成员订阅的只读视图。执行层只公开直接输入的已完成集合，按原序号交给 Worker。未完成、不可用和不适用的条件不提供排除依据。其他通道独立生效，同列的条件也必须一起满足。原扫描继续按批筛行，保留 Join 与剩余 SQL 条件。

Worker 复用已有索引回答单值和区间查询。文件读取只需保守的必要条件，从有序索引的两个端点取界，无须复制构建侧全部键。空集、仅含 NULL 及未知各自处理。Hive 在完成本机绑定与授权后、读取文件前检查常量。只有物理值与请求类型的比较语义相同时才用范围筛行组。文件打开后不为迟到的条件重建读者。

## 后果

本机不会新增等待、反馈协议或按表名共享的订阅。运行期的可用性决定能节省多少 I/O。缺少条件时照常读取，真实的绑定失败、权限错误和取消仍沿原路径返回。
