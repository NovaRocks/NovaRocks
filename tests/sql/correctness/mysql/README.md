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

[套件声明](suite.toml)中的 11 个成员共用 MySQL 8 和 9 两条版本线的答案。当前仅显式选择 Trino 时可运行。所有行集和错误均为待校准的预期，**两条线的实测状态均为 NOT_RUN**。在真实服务验证前，不能据此判断 Trino 行为或产品兼容性。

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

## 独立预期与待校准项

- [订单](sql/orders.sql)中，订单 1、2、3 的状态依次为大写、小写、大写加一个空格。两列存储的字节相同。MySQL 的 `utf8mb4_general_ci` 预期匹配这三行及最大无符号主键，继承的 `utf8mb4_0900_ai_ci` 排除 3，Trino 精确比较只留 1 和最大主键。按数值状态分组，客户 7 有两笔，9 和 11 各一笔。无序投影须保留重复行。左连接比内连接多一笔客户侧为空的订单。
- [类型](sql/source_types.sql)中，字节 `00FF` 的 Base64 为 `AP8=`。JSON null 和 SQL NULL 在原生端都可能显示为 `NULL`，另查 `IS NULL`。UTC 写入闰日 23:59:59.123456，切到 +08:00 后只有 TIMESTAMP 跨到 3 月 1 日。另核对 Trino 的会话时区、带时区类型和六位小数。此项交给 MYSQL-2/3。
- [写入](sql/receipt.sql)先写入 `(41,3)` 并检查更新计数 1。只读目录必须能读到该行，插入 `(42,5)` 应被拒绝。两次原生读回均只能看到第一行。须从实际异常确认权限原因、发生阶段、可取得的 MySQL 错误号和 SQLSTATE，不能预设失败发生在哪条远端 SQL。此项交给 MYSQL-7/8。
- [小数映射](sql/decimal_mapping.sql)的原值为 12.00 和 12.01。Trino 484 的默认逻辑类型预期为 `number`。当前客户端未声明 NUMBER 能力，预期协议列为 `varchar`，数值文本为 `12` 与 `12.01`。显式按 HALF_UP 改映为 `decimal(38,0)` 后均得 12。[禁用舍入](sql/decimal_rounding.sql)时读 12.01 应报错。此项交给 MYSQL-2/3/5。
- [零日期](sql/zero_date.sql)和 [TIME](sql/time_projection.sql)直接读取异常值时均须校准默认连接的表现。零日期单独用 `mysql_zero` 验证转空，TIME 另查无关编号、常量和总行数。此项交给 MYSQL-3/5。

### 如何核对执行位置

同一张表依次运行自然计划和语句级关闭下推的计划。保存每线的两份 EXPLAIN、协议列和实际结果。下表分别给出按原列计算和按映射值计算的预期，实际执行位置待核对。只有计划和结果时不能断言具体的远端 SQL。

| 观察 | 原列计算 | 按映射值计算 |
| --- | --- | --- |
| [decimal_filter](sql/decimal_filter.sql) 的等值过滤 | 客户 7 | 客户 7、9 |
| [zero_filter](sql/zero_filter.sql) 的 IS NULL | 编号 2 | 编号 1、2 |
| [zero_filter](sql/zero_filter.sql) 的 count(dt) | 2 | 1 |
| [time_filter](sql/time_filter.sql) 的编号、常量、行数 | 7、1、1 | 应避免读取 26 小时的首列，结果同左 |
| [orders](sql/orders.sql) 的总数 | 5 | 5，后续默认查询仍为 5 |

自然计划下尚不确定的小数和零日期过滤或计数只采集结果。关闭下推时用映射后的手算值断言。任何差异都应连同源值、连接设置和计划交给对应任务。不要用录制覆盖独立推导。

权限、舍入、零日期和 TIME 的 `JDBC_ERROR,EXTERNAL` 是按 Trino 484 的 [JdbcPageSource](https://github.com/trinodb/trino/blob/484/plugin/trino-base-jdbc/src/main/java/io/trino/plugin/jdbc/JdbcPageSource.java#L284-L296)、[BaseJdbcClient](https://github.com/trinodb/trino/blob/484/plugin/trino-base-jdbc/src/main/java/io/trino/plugin/jdbc/BaseJdbcClient.java#L971-L995) 和 [JdbcErrorCode](https://github.com/trinodb/trino/blob/484/plugin/trino-base-jdbc/src/main/java/io/trino/plugin/jdbc/JdbcErrorCode.java#L22-L26) 暂定的候选。需要逐项检查服务端真实错误名、类别和原因。连接失败、超时、解码失败无法证明权限或转换语义。
