<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# MySQL 兼容性语料

[套件声明](suite.toml)中的 22 个成员共用 MySQL 8 和 9 两条版本线的答案。下文已实测的参照结果来自 Trino 484 与 MySQL 8.4.13、9.7.4（镜像标签分别为 `8.4.13.1`、`9.7.4.1`）。NovaRocks 的各项能力仍须单独验证。

## 元数据验收范围

[映射与重置](sql/metadata_mapping.sql)在同一目录预热原始列、打开缺失缓存，依次观察四种解释。仅有超精度小数时，点查要报告没有受支持的列。两端错误分别断言。批量查询仍须保留同库普通列。[命名与权限](sql/metadata_names.sql)让带通配字符的表与相似表同时存在，用仅有一列权限的独立账号列举订单，并核对大小写歧义。[零日期](sql/metadata_zero.sql)检验转换打开后 NovaRocks 公开的可空性。上述答案按定义手算，尚无双端实测结论。

System 的 `mysql/metadata-8` 和 `mysql/metadata-9` 使用各版本已有的本机镜像，分别检查 1FE+3BE 角色清单、独立证书、错误登录和共享静态登录下的 FE 列过滤。两个场景都须显式选择。

## 当前读取

[读取新提交](sql/current_reads.sql)先读空视图，再分别读两行和三行，覆盖可空值、跨语句提交与自连接。小数和零日期保留 484 的观察结果，各自为 NovaRocks 本地计算列出手算答案。关闭下推时只计行数可逐行读取常量。开启后精确计数可以只返回一行。System 的 `mysql/reads-8` 和 `mysql/reads-9` 观察独立连接、协议签名、单次执行、注释、分批读取和中止。以上显式读取验收尚未运行。

## 下推验收

[下推对照](sql/pushdown.sql)在一张表上成对检查并列排序、空集、单样本、全空列、字符最值和先截断再求和。订单、小数、零日期与 TIME 的 EXPLAIN 和关闭下推步骤开放给两端。已知的 484 结果差异独立保留。两个版本的读取场景从 MySQL 执行日志和慢查询日志分别核对语句和发送行数，元数据场景另验掩码、行过滤和连接。新增断言均待显式运行。

## 原生 SQL

[原生过程和查询](sql/native_sql.sql)在同一私库先设置会话变量，再写入包含分号的文本。另一条连接应看到变量为 NULL。独立读回和查询结果必须一致。[跨目录连接](sql/cross_catalog.sql)用 MySQL 聚合客户的订单号，再与 Iceberg 客户分群连接。手算得到客户 7、订单 1 和 2、分群 retail。双版本 System 场景另查实际预备与执行、入口拒绝、回执丢失和目录缓存，均待显式验收。

## 对象变更与写入

[DDL](sql/ddl.sql)在本端私库中验证只有视图的库也不能直接删除。级联删除后重建同名库，核对复合主键顺序、注释、列位置、表和列改名以及最终删除。[暂存写入](sql/staged_writes.sql)把内部标识与业务列同名、尾批、默认值、显式 NULL、空源和重复行放在同一私库中。隔离读回必须看到前三行的 note 为 7，第四行为 NULL，复制后相同的 1.50 有两份。跨目录用例还把 MySQL 汇总写入 Iceberg，再把客户号加 100 写回 MySQL。新增断言待双版本实测。

System 的 `mysql/writes-8-off`、`mysql/writes-8-on`、`mysql/writes-9-off` 和 `mysql/writes-9-on` 均须显式选择。每个场景启动一台独立 MySQL 和真实 1FE+3BE。在目标库中，原生连接用同种复制方式建对照表并实测自动编号、省略列和显式 NULL。场景保存实际 GTID、SQL 模式及暂存定义，分别核对原生预备、写入和最终导入。出现前置拒绝时，不能据此推断成功导入的默认值。

另一个会话会在 CTAS 目标仍为空时写入 (99, 1)，再用独立连接确认已提交。取消原 CTAS 后，有 DROP 权限的账号应删除表和这行数据。无 DROP 权限时须分别观察到暂存表和正式表删除被拒，且已提交的行仍在。回环代理在指定命令执行后丢弃成功响应，用实际表和记录判断影响。没有观察到预期响应时，该项验证失败。场景结束时销毁整个实例和匿名卷。

## 按键变更与直接写入

[完整命令](sql/direct_dml.sql)在无主键表上做同值更新、改值更新和未命中更新，手算计数依次为 1、1 和 0。再按 NULL 删除、全表修改并验证 TRUNCATE 的无计数响应。[主键定位](sql/keyed_changes.sql)让复合主键顺序与列声明顺序不同。原生比较命中大写、小写和尾空格三行。引擎按字符复核后只应更新一行，改主键时须用旧键定位。

[合并动作](sql/merge_actions.sql)逐一切换两个非事务选项，检查同一目标落入不同子句、同一子句重复匹配和没有选中动作时的重复匹配。普通 INSERT 省略 note 的预期为 7。MERGE 规划整行时看不到远端默认值，因而推断省略 note 会发送 NULL。写入两项逻辑动作时，即使最终只导入一行，计数仍为 2。[跨目录用例](sql/cross_catalog.sql)用 Iceberg 增量更新门店 1 的客户 17 并插入客户 23。门店 2 的客户 17 仍有五笔订单。

System 的 `mysql/dml-8-off`、`mysql/dml-8-on`、`mysql/dml-9-off` 和 `mysql/dml-9-on` 分别用独立实例检查命令次数、权限、行过滤、列掩码、原始小数键、GTID 复制方式和改名竞争。另一会话核对早期可见的行、同批重复键与回滚、后续批次失答、取消、写入进程退出和导入冲突。故障场景只允许一个写入端，以本次操作的写入端打开计数增量确定目标进程。失败后以独立读回判断真实效果，已提交和待确认的动作不能由成功回执缺失推断。以上 SQL 与 System 新增断言尚未实跑，所列值和分支均待双版本验证。

## 选择与复验

按 [SQL runner 说明](../../README.md)取得 `sql_runner` 路径。列举成员不启动服务。实际验证须事先供给选定版本和 Trino 484 的镜像，保留各次运行独立的结果文件。以下示例使用 Bash。

```bash
"$sql_runner" --feature mysql --engine trino --list-declarations

attempt="$(mktemp -d)"
: > "$attempt/empty.toml"
for line in 8 9; do
  args=(--mode verify --engine trino --mysql-version "$line"
        --suite mysql --include-explicit --skip cross_catalog
        --config "$attempt/empty.toml")
  "$sql_runner" "${args[@]}" --check-run-inputs || break
  "$sql_runner" "${args[@]}" --results-file "$attempt/mysql-$line.jsonl" || break
done
```

单例可将套件选择替换为 `--member sql-case:mysql/orders`。单独选 `cross_catalog` 时使用包含 Iceberg REST 的配置。该例把 `${case_db}` 绑定在 `ice_rest` 上，建一行客户 7，再与同一 Trino 实例中的 MySQL 订单相连。只有订单 1、2 匹配。

每批载入一次 [shop.sql](shop.sql)。用例的 `prepare` 在本端私库中造数，`read` 每次另开观察连接，按列名、列序和字符串逐行核对。引擎语句以 `${mysql_db}` 引用私库。写入或拒绝之后，先看独立观察连接读到的行，再判断远端效果。整批退出时回收实例和数据。

录制一次只选一条版本线与一个结果目录。原生预期、错误和更新计数写在 SQL 里，录制不会改写。只有错误断言的 `decimal_rounding` 没有行答案文件，须在 verify 核对。

## 独立预期与实测诊断

- [订单](sql/orders.sql)中，订单 1、2、3 的状态依次为大写、小写、大写加一个空格。两列存储的字节相同。MySQL 的 `utf8mb4_general_ci` 预期匹配这三行及最大无符号主键，继承的 `utf8mb4_0900_ai_ci` 排除 3，Trino 精确比较只留 1 和最大主键。按数值状态分组，客户 7 有两笔，9 和 11 各一笔。无序投影须保留重复行。左连接比内连接多一笔客户侧为空的订单。
- [类型](sql/source_types.sql)中，字节 `00FF` 的 Base64 为 `AP8=`。JSON null 和 SQL NULL 在原生端都可能显示为 `NULL`，另查 `IS NULL`。UTC 写入闰日 23:59:59.123456，切到 +08:00 后只有 TIMESTAMP 跨到 3 月 1 日。另核对 Trino 的会话时区、带时区类型和六位小数。此项交给 MYSQL-2/3。
- [写入](sql/receipt.sql)先写入 `(41,3)` 并检查更新计数 1。只读目录必须能读到该行，插入 `(42,5)` 应被拒绝。两次原生读回均只能看到第一行。实测拒绝发生在只读目录尝试创建 `tmp_trino_*` 暂存表时。Trino 报告 `INSERT, CREATE command denied`，未透出 MySQL 错误号和 SQLSTATE。此项交给 MYSQL-7/8。
- [小数映射](sql/decimal_mapping.sql)的原值为 12.00 和 12.01。Trino 484 的默认逻辑类型预期为 `number`。当前客户端未声明 NUMBER 能力，预期协议列为 `varchar`，数值文本为 `12` 与 `12.01`。显式按 HALF_UP 改映为 `decimal(38,0)` 后均得 12。[禁用舍入](sql/decimal_rounding.sql)时读 12.01 应报错。此项交给 MYSQL-2/3/5。
- [零日期](sql/zero_date.sql)和 [TIME](sql/time_projection.sql)的默认连接分别报告 `Zero date value prohibited` 和 26 小时无法表示为 JDBC 时刻。零日期单独用 `mysql_zero` 验证转空，TIME 另查无关编号、常量和总行数。此项交给 MYSQL-3/5。

### 如何核对执行位置

同一张表依次运行自然计划和语句级关闭下推的计划。保存每线的两份 EXPLAIN、协议列和实际结果。下表分别给出按原列计算和按映射值计算的预期，两条线的默认结果均与原列计算一致，语句级关闭下推后均与映射值计算一致。只有计划和结果时不能断言具体的远端 SQL。

| 观察 | 原列计算 | 按映射值计算 |
| --- | --- | --- |
| [decimal_filter](sql/decimal_filter.sql) 的等值过滤 | 客户 7 | 客户 7、9 |
| [zero_filter](sql/zero_filter.sql) 的 IS NULL | 编号 2 | 编号 1、2 |
| [zero_filter](sql/zero_filter.sql) 的 count(dt) | 2 | 1 |
| [time_filter](sql/time_filter.sql) 的编号、常量、行数 | 7、1、1 | 应避免读取 26 小时的首列，结果同左 |
| [orders](sql/orders.sql) 的总数 | 5 | 5，后续默认查询仍为 5 |

两条线都对默认和关闭下推的结果逐项断言。默认计划显示对 `amount` 或 `dt` 的扫描约束，关闭后由 `ScanFilterProject` 检查映射值。零日期的计数从扫描中的 `count(dt)` 变为读取 `dt` 后分段聚合。两组差异交给 MYSQL-3/5，不能直接当作产品下推正确性的标准。

只取编号时计划仅读取 `id`，取常量时扫描列为空。订单计数在默认、关闭、恢复默认三次计划中依次为扫描内聚合、分段聚合、扫描内聚合。所有 EXPLAIN 均保留计划文本，未采集远端 SQL 日志。

权限、舍入、零日期和 TIME 的实测错误均为 `JDBC_ERROR,EXTERNAL`。禁用舍入时的原因是 `Rounding necessary`。核对时在 `run.err` 中按查询 ID 看具体原因，连接失败、超时、解码失败无法证明权限或转换语义。

客户端未声明 NUMBER 能力时，[Trino 484 的 ProtocolUtil](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/server/protocol/ProtocolUtil.java#L186-L188) 以不带参数的 `varchar` 签名传递 NUMBER。只有 Trino 参照端将它与无界 `varchar` 对齐，显式长度和 NovaRocks 协议签名仍须严格一致。
