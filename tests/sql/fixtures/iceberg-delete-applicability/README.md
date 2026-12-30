# Iceberg 删除适用性夹具

此目录由 Java Iceberg 1.11.0 生成真实 Parquet、Puffin、manifest 与 metadata，
为 NovaRocks 的删除闭包提供独立 oracle。`run.sh` 复用仓库 Spark shell，
不启动服务、不更改共享 Docker 配置、不修改 NovaRocks 产品代码。

```bash
NOVA_ENV_REST_ENV_FILE=/absolute/path/to/resolved/env.sh \
  tests/sql/fixtures/iceberg-delete-applicability/run.sh \
  --mode anomalies --output reports/uea4g/<unique-run>
```

环境入口优先使用调用者传入的 `NOVA_ENV_REST_ENV_FILE`，否则解析工作树的
`docker/iceberg-rest/runtime/local/env.sh`。脚本先固定其真实路径，再透传给
`spark-shell.sh`。先按 [Iceberg fixture 文档](../../../../docker/iceberg-rest/README.md)
准备使用的 Compose 服务。SQL 用例使用本次调用独有的 namespace，手工调用省略
`--namespace` 时生成唯一名称。Spark 通过选定 catalog 的实际表位置读写对象。
原生 Spark/JVM 由容器内进程组 owner 监护，超时和取消均确认
实际退出，共享 Spark 服务保持运行。

`--mode positive` 仅运行同次 `RowDelta.addRows + addDeletes` 的 position、
equality、DV 正向控制，供 `spark_rest_delete_applicability.sql` 使用。
数据文件和删除文件来自官方 writer，真实 manifest data sequence 必须表明：
position/DV 在相等序号下生效，equality 删除旧文件的 key 并保留同提交的新 key。
SQL 黄金行由固定输入手算，不使用 NovaRocks record 模式生成。

`--mode corpus` 保留官方 writer 的 23 组输入和 Java 结果：position/equality、DV/equality、
共享 position、同容器多 DV blob、升级保留 legacy position、累积 DV 替换、
保留 data sequence 的 rewrite、global/partition 字段组，以及不可变 Puffin 的
端点替换。端点 oracle 按实际可见行袋分别核对 removed/added，保留重复行重数。
多 row-group position 夹具另存物理 footer 布局，区分 full、缺失与长前缀统计。

其中 `equality_nan_signed_zero` 和 `equality_promoted_float` 在快照 schema 中
均用 ID 4 的 DOUBLE 作删除键，后者还保留历史 FLOAT 数据。Java 可生成并读取这两份
Parquet 删除文件，独立行袋仍应与 Java 一致。Iceberg 禁止浮点等值键，NovaRocks
在验证原文件和键类型后应报数据错误。System 场景单列两份拒绝及另外 21 份成功行袋。
`equality_promoted_int` 继续按字段 ID 和提升后的 LONG 比较，保留旧行 2 和新行 3。

`--mode promotion` 是合法类型提升的诊断模式，分别比较无分区与 identity(p)
表在 p INT→LONG 前后的历史 snapshot 投影及显式当前 schema 投影。它保存物理
Parquet schema、table/scan schema、partition 常量 Java 类及实际行 Java 类。
独立预期不一致与 reader 异常分开；此模式只输出 `UEA4G_OBSERVATION_OK`，
不能用作 fixture 或产品通过声明。

`--mode lineage` 使用同一 Spark 1.11.0 入口并要求一个具名阶段：

- `--lineage-phase mixed` 用公开 ManifestWriter 写入同源的 EXISTING X 与 ADDED
  A、B，通过准确的 v3 list descriptor 发布子快照。X 保留原有起点 800；A/B
  分别继承 1000/1050。Spark 检查实际行身份，NovaRocks 另检查普通扫描和
  `$entries` 中保留的原始 first_row_id。
- `--lineage-phase historical` 准备旧 bucket 源列删除与同 identity spec 的
  INT→LONG、FLOAT→DOUBLE 两张表。各有两个真实旧 manifest，准备完成后打开
  标准提交合并。原 manifest、typed tuple 和 Spark 行袋保留在收据中。
- `--lineage-phase historical-check` 在 NovaRocks 普通 INSERT 后读取同一对表。
  它验证前置来源确实被合并、历史条目的 snapshot/sequence/row-ID 未丢失、输出
  header 与实际 tuple 和摘要匹配、原 metrics 的 bounds 宽度保留，并用 Spark
  核对所有数据及行身份。传入历史准备阶段的 `--lineage-seed-receipt FILE`，
  校验原 list、manifest、数据对象的实际 SHA-256 未变。三个阶段各写新的
  `--output` 目录。

两个 compatibility SQL case 使用本次 runner 的唯一 namespace 与清理 owner。
lineage 收据包含实际对象地址、原始 list/header/entries、SHA-256 导出、Spark
观测和独立预期。Java 生成与检查阶段的完成只证明各自的执行结果。

`--mode anomalies` 先运行正向控制，再运行低层异常矩阵。异常用真实 writer 的
不可变内容和 Avro schema 构造独立 metadata；保留同 manifest 重复、跨 manifest
重复、manifest-list 重复引用，以及同地址异 sequence/count/scope 的原始重数。
position 和 DV 分别测试跨 partition/spec；position 区分 bounds 推导路径与
显式 referenced path；DV 另测精确目标 X<D、多 DV 同目标及引用变化。
异常矩阵不预填全拒绝，Java 实际成功或失败都是观察结果。

每轮输出：

- `fixture.scala`、`spark.log`：准确执行输入和原始输出。
- `receipt.json`：运行版本、每例构造路线、原始 entries/list、完整 Java
  `planFiles().deletes()` 列表及重数、真实 `IcebergGenerics` 行读取结果或异常阶段。
  独立行袋比较单独存储在 `independent_oracle_matched`，不将不匹配伪装成读取异常。
- `artifacts/`：从实际对象读取并校验 SHA-256 的 metadata、manifest、Parquet、
  Puffin。原始对象路径与本地文件的映射保留在 receipt 中。
- `registrations`：对低层异常 metadata 实际调用 REST `registerTable` 的能力收据。
  客户端 API 存在不等于服务端注册成功。

`fixture-generation` 与 Java planning、Java row read 相互独立：writer 拒绝不能
冒充 reader 拒绝，planning 成功不能冒充内容读取成功。脚本要求准确完成 marker、
非零且完整的 case 集合、正控制的独立行袋和真实序号关系、完整的 artifact 哈希；
Scala 编译失败即使 spark-shell 返回 0，也会使脚本失败。

异常表的输入不是合规表的预期；产品策略应按批准的 spec 消费 Java 实测。
Java 与 NovaRocks 采用相同统计策略时逐文件闭包完全相等；显式省略安全 equality
统计的策略差集必须另外给出独立排除见证，不能以任意超集或相同行数通过。

对象均位于本轮创建的表位置。实验默认保留它们以便重放和分布式验证，脚本不
清理共享 namespace。验收 owner 完成消费后仅删除 receipt 指定的本轮表与对象；
注册的异常表与源表共享内容，必须在全部读者退出后统一清理。

`spark_rest_delete_materialization` 使用 `--mode mutation-seed` 生成三个 v2
数据文件、含重复位置的独占 Parquet、共享 Parquet、被 DV 遮蔽的 Parquet，
以及 equality 删除。升级到 v3 后，Java 在同一个 Puffin 写出两条历史分区
DV，再演进当前 spec。NovaRocks 从两个旧文件各删一行。

`--mode mutation-check --mutation-seed-receipt FILE` 重新用 Java 读取实际提交，
核对两条新 DV 的独立基数 2 和 3、历史 spec 和 sequence、独占 Parquet 与
旧逻辑 blob 的移除、共享来源及 equality 的保留。原数据文件、行身份、
历史 list/manifest 和内容对象均与前置收据逐项比较。两个阶段使用同一
私有 namespace，输出各自的 Spark 日志、真实 class 来源、运行身份与哈希
验证过的对象。SQL 和 Java 的行袋均根据固定输入手算。

## 大读载荷场景

在对应私有 REST 环境用 `run.sh --mode large-default --output <新目录>` 生成默认组。模式
`large-expanded` 只生成相同静态列和行，`large-replay` 只生成动态重放表。三组使用各自的真实表 UUID、快照和文件。
`receipt.json` 的 `large_reads` 记录 Java 独立扫描行袋、逐数据文件删除适用序号和固定的表身份。
`artifacts` 保存原始 metadata、manifest list、manifest 和 Parquet 文件摘要与本地副本。

动态分区是实际存储的字符串列。所有删除键均落在数据键范围内，只有最后一个文件命中键 0。
每个数据文件保留两行不同 ID 的相同值。文件数、实际消息字节、出队和投递分别在 Java 输入和
System 场景中核对。输入规模只用于构造候选数据，不能证明节点分配、跨窗或重放。

## ORC 普通读

显式案例 `spark_rest_minio_orc_scan` 使用 `--mode orc-scan`。订单由 PyArrow 23.0.1 的 ORC 写者生成，
列为 order_id（11 到 14）、region（CN、US、CN、CN）和 total（金额为订单号乘 100），
`stripe_size=1, batch_size=2`。按 `novarocks/connector/iceberg/tests/data/orc/iceberg_files.py` 的
`annotate` 给列 1、2、3 写 ID 1、2、17。空文件使用相同表的空切片。独立目录为 (3, 2)、(189, 2)，
清单分别记录两项、仅第二项、无偏移。回执比较对象摘要与实际偏移，保留清单、字段和快照。

UTC 负时间样本由 FS 语料的 `stripes.py` 写一行，LONG 的 RLEv1 字面值为 11，
TIMESTAMP 的秒为 −1420070400，纳秒编码为 10。写入分区日 −1，原始界限为 −999999 微秒。
与 Trino 484 一样，原点秒加 1000 纳秒会读作正 1 微秒。

### 嵌套字段演进

显式案例 `spark_rest_minio_orc_nested` 使用 `--mode orc-nested`。在 Spark 会话中用
Iceberg Java 写者保留三次追加的文件、清单和快照。最早的 ORC 含一个有效买家和一个
NULL 买家。下一代改名、提升 code、增加 tier，按 buyer.city 分区。新 ORC 省去 city
实列，值 CN 取自对应的 identity 槽。最后追加包含 city 的 Parquet。回执核对各代的
物理 schema、分区源 ID 和原始父有效位。历史查询使用 original 标签并只取当时已有的字段。

默认 System 场景 `connector/iceberg-complex-defaults` 还覆盖 Java 无法创建的结构初值
和 DATE 演进。原始声明和文件摘要在 `tests/system-test-runner/fixtures/iceberg-complex-defaults/buyers.json`。

### ORC 删除可见性

显式案例 `spark_rest_minio_orc_deletes` 使用 `--mode orc-deletes`。每轮以独有前缀建表，
查询后由 SQL 清理步骤用 Spark 逐表 PURGE。回执的 `orc_deletes` 按表和快照保存导出对象、
实际清单和数据序号、分区、删除目标、DV 区间和解码的位置。比较原快照、仅位置删除的
快照和最终快照时，核对上一份快照的对象仍然存在。所有删除均由 Java Iceberg 写出。

订单样本沿用普通读的 PyArrow 版本、写入选项与 `annotate`。按下表的物理列顺序制备，
第二列给出 Iceberg 字段 ID。跨表复用相同字节，每张表写入自己的对象。

| 物理列 | ID | 11 | 12 | 13 | 14 |
| --- | ---: | --- | --- | --- | --- |
| order_id long | 1 | 11 | 12 | 13 | 14 |
| region string | 2 | CN | US | CN | CN |
| customer_id int | 3 | 101 | 102 | 103 | 101 |
| rating double | 4 | 1.5 | 2.5 | 3.5 | 4.5 |
| total long | 17 | 1100 | 1200 | 1300 | 1400 |
| buyer struct、code int | 18、19 | [1] | NULL | [3] | [4] |

物理目录中两条带各两行，起点为 3 和 411。清单分别记录两个起点、仅 411、无偏移。
位置 2 是 13。Parquet 位置删除或 Puffin DV 后保留 11、12、14，再按客户 102 删除后
保留 11、14。每组还有一份 Parquet 数据文件，含同分区的 10。v3 先写 1000 行，再
用 ORC 替换旧文件，11 继承行 ID 1000，14 继承 1003。独立的实存样本按顺序追加
`_row_id` 和 `_last_updated_sequence_number` 两个 long，ID 为 2147483540、2147483539。
两列前三行均为 NULL，最后一行为 900、1。该文件的条带起点为 3 和 513。
回执校验完整对象 SHA-256 和各自清单的实际偏移。只有第二个起点的查询按独立目录给出答案。

同提交样本先写 9 和 10，两行客户均为 101，分区分别为 2 和 1。新文件与删除文件
同属分区 1。位置删除命中新文件的 13，等值删除只命中旧文件的 10。全局复合键样本
另用未分区表，重复键 (101,1100) 只删除一行，(101,1000) 删除另一种格式中的 10，
(999,1300) 不命中。过滤 CN 后得到 (1300,1300)、(1400,1400)。浮点反例先读普通评分，
再按非法的 DOUBLE 键查询未输出评分的订单号。

BINARY、FIXED(16)、UUID 组复用
`novarocks/connector/iceberg/tests/data/orc/scalars_0.orc` 的 DIRECT 实列，分别使用
ID 2、3、4。11、13、14 的原字节为 0x80 至 0x8F，12 为 NULL。后写的 Parquet 删除键
命中三行。时间戳组复用普通读的 UTC 样本，将 ID 1 读作金额。写前为 −999999 微秒，
原点秒加 1000 纳秒，读取为 +1 微秒。两组删除键均为 +1 微秒。数据侧有界组保留
写前界限，无界组省略界限，两侧均有零 NULL 计数。有界组的 Trino 规划可能按写前范围
排除删除文件，按无过滤原值与无界组核对该行应被删除。

### ORC 条带裁剪

显式案例 `spark_rest_minio_orc_pruning` 通过 `--mode orc-pruning` 重用位置删除、删除向量、
等值删除和负时间戳的写者。回执 `orc_pruning` 核对原文件摘要和快照，记录偏移及条带统计。
两份订单文件的第一个物理子列均为 order_id。对两个 Metadata 条带逐个解读该列
IntegerStatistics 的有符号上下界，原始 ZigZag 编码分别为 (22,24) 和 (26,28)，
对应 [11,12] 和 [13,14]。无偏移时目标 1048576 字节覆盖整个 1550 或 1970 字节文件。
partial 只登记第二个起点 411，用于检查前缀覆盖。原位置 2 删除后，筛选 order_id >= 13
只留下原位置 3。含 region 的析取仍须保留第一条带的订单 11。
