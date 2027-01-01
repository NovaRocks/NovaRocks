---
id: ADR-0481
title: "Bind read-only Hive Metastore calls to the selected catalog"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31 Hive and Iceberg metastore reads"
related: [ADR-0169, ADR-0292, ADR-0480]
code-anchors:
  - "novarocks/connector/hive-metastore/idl/generate.py"
  - "novarocks/connector/hive-metastore/src/client.rs (Client)"
  - "novarocks/connector/hive-metastore/src/transport.rs (on_endpoint)"
  - "novarocks/connector/hive-metastore/src/namespace.rs (partition_values)"
  - "tests/system-test-runner/src/scenarios/hive_hms_protocol.rs (HiveHmsProtocol)"
---

## 问题

同一个 HMS 里的两个目录都能有 `sales.orders`。怎样确保查表、分区和统计读到同一侧的事实，
又能让不同表格式分别解释这些事实？

## 背景与执行事实

已有的 Iceberg SDK 负责按 Iceberg 格式加载表。它间接使用的 `hive_metastore 0.2.0`
可以给分区统计传目录，却无法给查表和表统计传目录，也不能声明 `INSERT_ONLY_TABLES`。
因此仅验证分区统计可能掩盖读错表的问题。
[Trino 484](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/metastore/thrift/ThriftHiveMetastoreClient.java)
按方法分别传请求字段或限定库名。
[三版官方 IDL 与生成步骤](../../novarocks/connector/hive-metastore/idl/README.md)
列出字段号和方法差异。HMS 4.0.1 已删除旧查表方法。

## 考虑过的选项

- **设计否决**　经 Iceberg 表加载接口读取普通 Hive 表。这会在识别格式之前启动 Iceberg 解释，
  也无法让普通分区读取和统计保留各自的请求维度。
- **设计否决**　继续用当前 SDK 的绑定，忽略不能指定的目录。两个目录都有同名对象时可能静默返回另一份数据。
- **采纳**　从发布的 IDL 生成只读方法和必要的连接初始化方法。生成类型留在协议库内，调用者取得原始存储描述、
  属性、字段和统计。表格式自行解释路径、列类型和可读性。

## 裁决

每个客户端只服务已选端点、目录与固定服务身份。原请求提供 I/O 准入、停止信号和截止时间。
身份非空时先在同一连接发送 `set_ugi` 和空组列表。初始化失败即关闭，业务方法没有发送。
请求结构支持目录时传 `catName`，其余按 HMS 的库名规则编码。只有 `get_table_req` 收到
`UNKNOWN_METHOD` 才可选用保留目录的旧查表方法。服务拒绝、无此对象、超时都不会触发这种切换。

按值单取直接发送有序字符串。按名批取保留服务原名，解码请求名后按返回的有序值关联，
所以乱序、缺项和前导零都不会错配。列统计无条目时保留未知。服务错误保留方法、端点、类别与原因，
公开提示不包含远端异常文本。没有单独权限异常的 HMS 方法保留服务异常，不按消息文本猜测分类。

## 接受的妥协（诚实记录）

私有绑定增加生成和审查成本。当前每次调用独占一个连接，在阻塞线程上执行生成的同步客户端，
取消会中断套接字等待。当前阶段保留现有 Iceberg 路径，两种客户端暂时共存。
协议库不读取对象存储，因此只能返回 HMS 中的元数据指针。专项对照用独立管理客户端和文件读回确认对应的 UUID。
IDL 和环回验证无法替代真实多版本互操作。

## 何时重新评估

正式上游绑定能表达上述全部请求时复核生成成本。切换 Iceberg 读取时复核调用方对缺表、表型和服务失败的解释。
变更线协议或支持新发行版时重新生成并运行三版对照。若连接建立成为实测瓶颈，再评估连接复用与初始化的寿命。
