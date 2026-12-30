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

# MySQL 静态目录

在 FE 和各 BE 的 `etc/catalog/shop.properties` 安装同名目录。每个角色从本机环境读取凭据。示例要求 MySQL 8 或 9，使用本地 PEM 根证书验证服务身份。

```properties
connector.name=mysql
connection-url=jdbc:mysql://mysql.example.org:3306/?sslMode=VERIFY_IDENTITY&trustCertificateKeyStoreType=PEM&trustCertificateKeyStoreUrl=file:///etc/mysql/root.pem&connectionTimeZone=UTC
connection-user=${ENV:SHOP_USER}
connection-password=${ENV:SHOP_PASSWORD}
```

```sql
SHOW SCHEMAS FROM shop;
SHOW TABLES FROM shop.sales;
DESCRIBE shop.sales.orders;
SELECT column_name, data_type, is_nullable
FROM shop.information_schema.columns
WHERE table_schema = 'sales' AND table_name = 'orders'
ORDER BY ordinal_position;
```

远端视图按表列举。远端账号只能看到已授权的库、表和列，FE 再按当前调用者权限筛选。支持对象管理、INSERT、CTAS、TRUNCATE、DELETE、UPDATE 和 MERGE，动态建目录尚未开放。原生过程可以改变远端数据。安装成功只能证明本地配置有效，首次元数据请求才会验证远端连接。MySQL 8 和 9 的连接探针已覆盖认证与 TLS，目录级 SQL 和 System 验收待运行。

## 建表和写入

**默认模式下，CTAS 会先公开一张空表。** 请等创建语句成功后再允许其他会话向这张表写入。例如，会话 A 开始 CTAS，会话 B 看见新表并提交了订单。如果 A 在正式导入前失败，补偿操作会按名称删除新表，B 已提交的订单也会丢失。不要在 CTAS 进行期间替换同名表。

目录账号需要在目标库建立、修改、读写和删除辅助表的权限。下面用已有库 `sales` 演示。复合主键按数组中的列序创建，主键各列必须声明为 `NOT NULL`。

```sql
CREATE TABLE mysql.sales.receipts (
    shop_id INTEGER NOT NULL,
    order_id BIGINT NOT NULL,
    amount DECIMAL(12, 2)
) WITH (primary_key = ARRAY['shop_id', 'order_id']);

SET SESSION mysql.write_batch_size = 1000;
SET SESSION mysql.write_parallelism = 2;
INSERT INTO mysql.sales.receipts (shop_id, order_id, amount)
VALUES (7, 42, 12.50);
CREATE TABLE mysql.sales.receipt_copy AS SELECT * FROM mysql.sales.receipts;
```

可以创建和删除库、删除表、在同一目录改表名、设置或移除表注释，以及增加、改名和删除列。删除非空库时，`RESTRICT` 会失败，`CASCADE` 会删除库中所有对象。

- `write.batch-size` 默认 1000 行。默认每个写端按批提交到共享暂存表，并在结束前提交尾批。`write.parallelism` 默认 8，限制并行写任务数。两个目录属性都可按上例对当前会话覆盖。
- INSERT 只向暂存表和目标表传入指定列。省略列和显式传入 NULL 的结果由 MySQL 决定。GTID 关闭时，暂存表通过空查询复制列，可能丢失自增等属性。其他模式使用 `CREATE TABLE LIKE`，主键约束可能在暂存阶段生效。请检查实际表定义和 SQL 模式。
- 协调节点收齐结果后，按成功写端标识筛选数据，一次导入正式表。返回行数来自最终导入。若最后的导入应答丢失，或语句在导入成功后报告清理失败，**请先独立读回数据，避免重试造成重复写入**。排查残留对象时核对本次执行日志中的完整表名。仅凭 `nr_stage_` 或 `nr_sinks_` 前缀无法判定归属。

## 修改已有行

只有能精确表达全部条件和赋值时，协调节点才向 MySQL 发送一条 DELETE 或 UPDATE。此时无需主键。例如，下面的第一条修改可按数值等值条件执行。第二条要读取原值再计算，需显式开启按键写入。

```sql
UPDATE mysql.sales.receipts SET amount = 13.00 WHERE order_id = 42;
SET SESSION mysql.non_transactional_merge = true;
UPDATE mysql.sales.receipts SET amount = amount + 1 WHERE shop_id = 7;
```

按键写入使用完整的旧主键。缺少主键或无法保留键值时，语句会在写入前失败。字符串比较受排序规则和尾空格影响，即使远端可以预筛，也要按引擎判断的匹配结果写回。TRUNCATE 单独要求清空整表的权限，不返回修改行数。

两个目录属性默认均为 `false`，可以通过同名用途的会话属性分别覆盖。

| 目录属性 | 会话属性 | 开启后的行为 |
| --- | --- | --- |
| `merge.non-transactional-merge.enabled` | `mysql.non_transactional_merge` | 允许 MERGE 和按键修改。更新、删除按批生效，插入遵循下一个开关。 |
| `insert.non-transactional-insert.enabled` | `mysql.non_transactional_insert` | INSERT 直接分批提交。CTAS 写完独立表后改名，同名目标存在时改名失败。 |

普通 INSERT 省略的列可使用远端默认值。MERGE 的 INSERT 分支会构造完整行，缺少可见默认表达式时填入 NULL，可能触发非空约束。

**分批写入失败后不要直接重试。** 先从另一连接核对业务键和实际行值。错误中的 `committed_rows` 表示已报告提交的行数，`unknown_rows` 表示结果不明的行数，`lost_tasks` 表示未能确认最终状态的写入任务数。失联时已报告的数字可能只覆盖部分写入。InnoDB 回滚当前批也无法撤销已提交的前批，非事务表甚至可能保留失败批次中的部分行。

## 扫描与转换

```sql
SELECT customer_id, count(*) AS paid_count
FROM shop.sales.orders
WHERE status_id = 1
GROUP BY customer_id
HAVING count(*) >= 2
ORDER BY paid_count DESC, customer_id
LIMIT 10;
```

每次表扫描由一个匹配目录版本的 BE 发起。上例可由 MySQL 按数字条件过滤，再按客户分组。用 `EXPLAIN` 查看 `connector-operations` 的远端操作和估计来源，最终顺序由引擎保证。单独查询 `count(*)` 时可以只传回一行。零日期转空后，`count(dt)` 必须按转换后的值计算。

扫描使用独立连接。自连接的两个输入可能看见不同的提交，不支持指定历史版本或重试读取。远端 TIME 必须落在一天内，负时长或超过 24 小时的值会报错。TIMESTAMP 以连接的偏移换算成时间点，DATETIME 保留本地日历字段。数值比较和空值判断在转换后进行。比如按 HALF_UP 读作整数时，原列中的 12.01 会命中 `amount = 12`。

## 核对下推

可以对单条查询关闭可选下推，核对相同数据和会话下的结果。

```sql
WITH SESSION allow_pushdown_into_connectors = false
SELECT count(*) FROM shop.sales.orders WHERE status_id = 1;
```

这条语句仍只读所需列。Connector 不会收到可选过滤或动态过滤，NovaRocks 仍在本地执行过滤。语句结束后恢复原有设置，默认值为 `true`。比较时请确保远端数据未变。

### 确定执行位置

字符列上的等值和 LIKE 条件只用于筛选候选行。NovaRocks 会复查大小写和尾空格，字符排序、分组与最值也在本地进行。日期比较在本地执行，确保零日期仍按配置转成 NULL 或报告错误。超精度小数可能在读取时舍入，不能按原值筛选、分组或连接。有符号整数求和可能在抵消前溢出，只有已知行数上限能排除这种情况时才下推。

`SHOW STATS FOR shop.shop.orders` 按当前身份读取估计。未知值显示 NULL，估计零行的表仍会正常执行扫描。默认只在左右输入和结果大小都已知且满足[传输量条件](../configuration/connector-keys.md#experimentaljoin-pushdownautomaticmax-join-to-tables-ratio)时合并同目录连接。`SET SESSION shop.join_pushdown_strategy = 'EAGER'` 跳过收益判断。`SET SESSION shop.join_pushdown_enabled = false` 关闭连接合并，保留动态过滤。

动态过滤默认最多等 20 秒。FE 显式配置的上限可以缩短等待。取首批时再次查看已就绪的条件，之后不重发查询。详见[目录设置](../configuration/connector-keys.md#dynamic-filteringwait-timeout)。

## 连接与身份

只接受单实例地址，默认端口 3306。URL 中禁止填写数据库或用户。默认 `credential-provider.type=INLINE`，设置 `FILE` 时改用 `connection-credential-file` 指向本机 Java 属性文件，内含 `connection-user` 和 `connection-password`。两种来源不能混用。KEYSTORE、自动重连和关闭信息模式都不支持。

`mysql.connection-timeout` 默认为 10 秒，原操作期限依然有效。默认 `sslMode=REQUIRED` 只要求加密。VERIFY_CA 额外验证证书链，VERIFY_IDENTITY 同时验证主机名。两种验证都要求示例中的 PEM 信任设置。Connector/J 的 PREFERRED 可能退回明文，当前驱动拒绝该选项。隔离测试可显式指定 `sslMode=DISABLED&allowPublicKeyRetrieval=true`。该模式不保护传输内容。

`connectionTimeZone` 默认取本次建连时的本机 UTC 偏移，支持 UTC 和分钟偏移，例如 `%2B08:00`。固定偏移不能覆盖地区夏令时变化。具名地区覆盖会被拒绝。默认零日期报错，`zeroDateTimeBehavior=convertToNull` 会使对应日期和时间戳列可空。可选 `query.comment-format` 支持 `$QUERY_ID`、`$USER`、`$SOURCE` 和 `$TRACE_TOKEN`。后两项缺失时为空，插值含 `*/` 将阻止发送。

### 查询级凭据

在 FE 和每台 BE 的同一 MySQL 目录中保留静态凭据，再按需加入以下两个键名。这里以 `shop` 目录为例。

```properties
user-credential-name=shop_user
password-credential-name=shop_password
```

客户端在首次 HTTPS POST 的 `X-Trino-Extra-Credential` 中提供同名键值对。多项用逗号分隔，只对值作 UTF-8 表单编码，例如值中的加号写作 `%2B`、等号写作 `%3D`。重复键取最后一项。`internal$` 前缀保留。不要把请求头写入代理日志。可信代理终止 HTTPS 时必须先清除外部转发头并正确设置转发协议。有效 HTTP 入口会拒绝携带额外凭据的请求。

两项独立选择。缺项取角色本地值，显式空值覆盖该项。MySQL 拒绝登录后不会切换到服务账号。SQL 权限仍按原用户和每处视图的授权上下文检查。视图不保存创建者的登录信息。可以在有函数执行权限时核对远端账号。

```sql
SELECT * FROM TABLE(shop.system.query('SELECT CURRENT_USER() AS remote_login'));
```

分布式执行需要在 FE 和每台 BE 的 NovaRocks 扩展配置中设置 `novarocks.internal-communication.transport=automatic` 或 `pem`，见[内部通信](../security/internal-communication.md)。默认 `h2c` 无法发送覆盖字段。FE、BE 到 MySQL 的保护由前述 `sslMode` 独立决定。

使用覆盖时按语句隔离元数据并按次建连。换密后下一次连接需要新密码。撤销表或列权限从下一请求起检查，库权限在重新选择库或新连接后检查。在途读取可能继续完成。写入和补偿使用原请求的字段。撤权可能导致清理失败，应检查残留表和已写行。只支持 `retry-policy=NONE`。

## 按语句解释列

| 目录属性 | 会话属性 | 默认值及行为 |
| --- | --- | --- |
| `decimal-mapping` | `decimal_mapping` | MAP_TO_NUMBER 将精度超过 38 的小数显示为 NUMBER。STRICT 交给未支持类型策略。ALLOW_OVERFLOW 使用精度 38 和原标度与指定标度的较小者 |
| `decimal-default-scale` | `decimal_default_scale` | 0，范围为 0 到 38 |
| `decimal-rounding-mode` | `decimal_rounding_mode` | UNNECESSARY，可选 UP、DOWN、CEILING、FLOOR、HALF_UP、HALF_DOWN、HALF_EVEN |
| `unsupported-type-handling` | `unsupported_type_handling` | IGNORE 略去该列，CONVERT_TO_VARCHAR 显示为无界 VARCHAR |

`SET SESSION shop.decimal_mapping = 'STRICT'` 改变本会话的列解释，`RESET SESSION shop.decimal_mapping` 恢复目录默认值。全列略去时表仍存在，描述该表会失败。逗号分隔的 `jdbc-types-mapped-to-varchar` 优先于方言映射。BIGINT UNSIGNED 默认映射到 DECIMAL(20,0)，DATETIME 映射到 TIMESTAMP，TIMESTAMP 映射到 TIMESTAMP WITH TIME ZONE。

## 名称与缓存

`case-insensitive-name-matching` 默认关闭。开启后按远端原名匹配，重名时报告歧义。名称缓存默认一分钟，可用 `case-insensitive-name-matching.cache-ttl` 调整。可设置 `case-insensitive-name-matching.config-file` 为本地 JSON 文件，并用同名属性后缀 `.refresh-period` 指定刷新间隔。

```json
{"schemas":[{"remoteSchema":"Sales","mapping":"sales"}],"tables":[{"remoteSchema":"Sales","remoteTable":"Orders","mapping":"orders_us"}]}
```

`metadata.cache-ttl` 默认 0 秒。启用后，`metadata.schemas.cache-ttl` 和 `metadata.tables.cache-ttl` 默认沿用该值。`metadata.cache-maximum-size` 默认 10000。显式配置这三项要求总有效期非零。`metadata.cache-missing` 默认关闭。外部变更可能在缓存到期前不可见。

## 原生查询和过程

要使用 MySQL 的 `GROUP_CONCAT`，可把查询作为表函数的常量参数，继续在外层排序、过滤或连接。下面假设已安装 `shop` 目录，MySQL 中有 `shop.orders`。

```sql
SELECT customer_id, order_ids
FROM TABLE(shop.system.query(
    query => 'SELECT customer_id, GROUP_CONCAT(order_id ORDER BY order_id) AS order_ids
              FROM shop.orders GROUP BY customer_id'
))
ORDER BY customer_id;
```

省略目录名时使用当前目录。参数可按位置传入。普通 EXPLAIN 会请求结果列描述。执行时原文必须能作为派生表，不能包含末尾的语句分隔符。遇到没有返回列或无法映射的列会报错。

```sql
CALL shop.system.execute('ALTER TABLE shop.orders ADD COLUMN source_tag VARCHAR(20)');
CALL shop.system.flush_metadata_cache();
```

每次执行只接受一条无结果集命令，完成时没有影响行数。每条命令独立建连，不能依靠前一次的会话变量或事务。连接断开且结果未知时，请先在 MySQL 核对实际效果。刷新只清当前目录的元数据和名称缓存。已经开始的查询和其他目录保留各自的绑定。

**权限边界**　分别控制 `system.query` 的函数执行权限和两个过程的执行权限。原文中的表由 MySQL 账号授权，外层的列过滤、行策略和掩码不会进入原文。即使只开放查询函数，也要核对远端账号能访问哪些对象。查询历史会保留实参，避免在 SQL 中写入口令。
