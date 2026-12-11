# Trino 显式互操作资产

这些场景由 `trino.interop` 功能声明管理。用 `--only trino-interop/<selector>` 可单选，在独立的 1FE+3BE 上运行。CLI、JDBC、Python DB-API、双向 Iceberg 视图和 MySQL 入口覆盖 TRC G6 的发行客户端验收。旧语法和注释语义由 `sql-reject`、`session` SQL suite 验证。编码对照继续保护两端协议呈现。

| System selector | 实际输入与判据 |
|---|---|
| `trino-interop/encoding-conformance` | 发行 Trino、普通 Iceberg REST 和 Spark。Spark SQL 写普通类型，原 Spark JVM 内的 Iceberg 1.11 GenericRecord 写 TIME 和 Variant。两端读取同一张表，保留逐列能力协商、同签名逐值比较与具名差异。 |
| `trino-interop/official-cli` | 发行 CLI、REST 和 Spark。核对超过 1 MiB 的 96 行多页结果、DDL、写入计数、读回、SHOW、会话回放及具名拒绝。真实终端通过 Tab 补出表名，读取目标行，用 Ctrl-C 取消原查询，然后继续执行一条 SQL。 |
| `trino-interop/jdbc-probe` | 发行镜像、只读 JDBC JAR、REST 和 Spark。经 Java 源码模式运行，验证 `HEAD /v1/statement` 与服务端版本。调用四个目录方法核对通配符、转义匹配和筛列后原序号。核对支持类型、JSON 与 SQL NULL、默认与显式即时执行、SHOW、重复绑定和写后读回。 |
| `trino-interop/python-dbapi` | 发行 Python 环境与集群。用 DB-API 批次取尽带类型的结果，再用原游标显式取消另一条仍有 BE 工作的查询。在独立观察者确认首次终态前保留原游标。 |
| `trino-interop/iceberg-view-roundtrip` | 发行 Trino 与共享普通 Iceberg REST。两端在保存的 schema 建视图，对端以不同默认 schema 读取，核对已保存的名称解析、当前版本、方言、列声明和读回值。 |
| `trino-interop/mysql-client-refusal` | 固定的 MySQL 客户端镜像与集群。在同一 SQL 地址前后执行 Trino 查询并核对 FE 实际监听。发行客户端在本机网络尝试 MySQL 握手，保留 TCP 建立后的首包阶段诊断和真实退出。 |

CLI 还对 Spark 创建的 12 个分区执行小结果扫描。在同一次 484 CLI 调用中使用 `--progress --network-logging BODY`，按 query ID 核对 CLI 摘要与成功终页的节点、total 和 done splits，并验证独立输入的行集及实际读入分量。保留 `cli-execution-terminal.json` 与调用的原始 stdout、stderr 和退出结论。

JDBC 还验证两种执行方式的超时语义，包括连接缺省 2 秒、单条 Statement 覆盖为 1 秒、清除覆盖及新建 Statement。独立查询占住唯一执行槽，FE 状态记录 JDBC 已进入等待，驱动须收到同一查询的 `EXCEEDED_TIME_LIMIT`。完成后沿原续页取消占槽查询，观察 FE 和 BE 实际收敛。`jdbc-queue/` 保存占槽查询的原始响应、FE 等待状态和取消回执。

CLI 和 Python 取消由只读观察者按原查询 ID 核对。动作前先等待隔离集群空闲，再在目标查询处于 RUNNING 的窗口观察实际 BE 工作。结论取动作后的首次终态及结束时间，随后观察 FE 和 BE 收敛。Python 游标关闭单独记录。终端输入、查询观察、原始页、发行身份与真实退出均在场景目录保留。

入口先在任何集群启动前按实际选择解析构件并集，再为场景绑定子集，绑定结果写入 `scenario-teardown.json` 的 `reference`。Trino 镜像、JDBC JAR 和 Python 环境由 `docker/fixture-inputs/versions.json` 声明。MySQL 镜像由 `docker/mysql-state-store/compose.yml` 声明，解析已有镜像的确切 ID。探针使用入口交付的镜像和文件路径。构件解析失败保留入口失败。Python 与 MySQL 可以分别在无 REST publication 的环境单选。CLI、JDBC 和 MySQL 需要 Linux Docker host 网络。

其余场景从同一 REST publication 分别装配 FE 和 BE 的 `ice_rest`。双向视图场景在发行 Trino 使用同一 catalog 名称。外部资源在首个副作用前登记，按确切容器 ID 观察退出。清理沿原运行预算先删视图，再删表和 schema，随后核对本次对象前缀为空。未确认的写入等原集群实际退出后沿原记录恢复清理。复验将原始失败保留为 `prior-*`。

编码 G1a 对同签名列逐值比较。JSON 数字按十进制解析，浮点 JSON 保留小数点或指数，字符串和 map 键按原字节核对，array、row 和 Variant 递归核对类型。只有场景内登记的类型差异或拒绝能进入 G1b。最终报告逐项保留 Variant 的适用性。

`g1a-comparison.json`、`g1b-differences.json`、`official-cli.json`、`jdbc-probe.json` 和 `view-roundtrip.json` 保存派生结论。`pages/`、`command-*/`、`resource-intents.json`、`cleanup.json` 与原客户端结果保存实际输入、行为和退出事实。

协议、结果呈现和 Iceberg Provider 的维护者在相关改动及每周手工轮次复跑受影响的场景。场景通过功能声明及 Cargo runtime-inputs 记录输入和影响范围。
