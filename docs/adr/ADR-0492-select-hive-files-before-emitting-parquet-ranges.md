---
id: ADR-0492
title: "Select Hive files before emitting Parquet ranges"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive file discovery, symlinks and Glacier"
  - "reference: Trino 484 BackgroundHiveSplitLoader, HiveFileIterator and S3FileIterator"
related: [ADR-0483, ADR-0485, ADR-0486, ADR-0491]
code-anchors:
  - "novarocks/storage/fs/src/access/object_keys.rs (ListObjects)"
  - "novarocks/connector/hive/src/read/splits/listing.rs (files, Status)"
  - "novarocks/connector/hive/src/read/splits/symlink.rs (Manifest)"
  - "tests/system-test-runner/src/scenarios/hive_file_discovery.rs (HiveFileDiscovery)"
---

## 问题

一张表列出金额为 7 和 11 的两个文件，另一张表通过清单引用第一个文件两次、第二个文件一次。如何保证两次求和分别得到 18 和 25，并在第二个文件被归档策略过滤时报告清单缺少目标？

## 背景与执行事实

[Trino 484](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/BackgroundHiveSplitLoader.java#L534-L568) 按父目录取文件状态，再逐条引用查找。清单文件直接来自文件系统。普通目录和清单目标共享目录筛选。S3 的 [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html) 支持在一次响应中返回对象属性与恢复到期时间。

## 考虑过的选项

只保存唯一的目标会少算重复引用。逐个读取目标的 HEAD 会绕过目录策略，并增加远端请求。对整条路径检查隐藏层会误删位于隐藏根下的正常文件。

## 裁决

1. FE 从实际选中的表或分区描述识别普通 Parquet 和 SymlinkTextInputFormat。普通目录默认只取顶层。开启 `hive.recursive-directories` 后，目录根以下的每一层都参与隐藏判断。点或下划线开头的项不进入结果。
2. 清单模式只支持标准 Parquet SerDe。递归列举清单位置，仅按文件自身的名字过滤隐藏项。经角色存储逐个打开清单，保持各行对象键及引用次序。目标按实际父目录授权和递归列举，连续斜杠、空格和已转义字符保留。FE 只留被引用的文件状态，每条引用独立切分。BE 用本地凭据打开实际目标。范围携带文件长度和毫秒修改时间。
3. S3 分页按对象读取修改时间、存储类别和恢复状态。默认 `READ_ALL` 允许尝试所有文件。`READ_NON_GLACIER` 排除 GLACIER 和 DEEP_ARCHIVE。`READ_NON_GLACIER_AND_RESTORED` 额外允许已经有恢复到期时间的归档对象。策略只作用于普通数据和清单目标。原生 OSS 不请求或推断 S3 恢复属性。
4. 普通目录经筛选后为空且未设置 `ignore_absent_partitions` 时，按原位置检查目录是否存在。空对象前缀的存在性未知，允许返回零行。清单目标被过滤或缺失时失败。零字节目标存在但没有读取范围。权限、分页、读取和解码错误始终按原阶段报告。

## 接受的妥协（诚实记录）

清单读取期间保留每个唯一目标的状态和每行的索引。稀疏引用仍需列举所在父目录。列举没有提供事务快照。对象在读取前仍可能变更。

## 何时重新评估

引入目录缓存时，在归档筛选后缓存完整目录，缓存中的清单目标缺失时先失效再重列一次。新增文件格式时按其 SerDe 和范围归属规则分别核对。
