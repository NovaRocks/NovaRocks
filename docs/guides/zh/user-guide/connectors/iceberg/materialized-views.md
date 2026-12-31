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

# Iceberg 物化视图与增量刷新

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

NovaRocks 的受管物化视图以 Iceberg 表保存结果。本文说明当前支持的入口和边界；部署中 FE 与 BE 使用各自的部署角色，测试采用 1 FE + 3 BE。

## 使用前提

- 使用 Iceberg REST catalog。Hive Metastore 为只读入口，管理操作在外部副作用前拒绝。
- 定义直接或间接读取的 Iceberg 基表须为 v2 或 v3，每次引用可以隐式读当前表，也可按快照 ID、分支、标签或时间读取。持久化视图可以展开。定义不能依赖 FE 本地视图。仅用于访问策略的表遵循普通查询的读取规则。
- 结果表和可选的聚合状态表使用 v3。具体维护方式需要的快照范围或行谱系只影响该方式能否使用。
- 从未提交快照的表按空表参与完整查询。例如 `count(*)` 仍产生一行 0。表产生首个快照后再做一次完整计算。已有快照但没有可见行的表按正常快照判断。

## 先启用存储表能力

确认 REST 服务能够在视图版本中保存 storage-table 标识，并提供视图接口。对名为 `ice_rest` 的 Catalog，在 FE 和每个 BE 的 `catalog/ice_rest.properties` 中检查公共设置。

```properties
iceberg.rest-catalog.view-endpoints-enabled=true
```

在同一角色的 `novarocks/catalog-extensions/ice_rest.properties` 中补充以下属性。其他连接信息继续使用[角色本地的目录配置](../../configuration/catalogs.md)。更改后预检并按部署流程重启，核对所有预期节点恢复执行资格。

```properties
iceberg.rest.view-storage-table.enabled=true
```

存储表开关默认关闭。未启用时，建普通表和普通视图可以成功，创建物化视图仍会得到带有 `storage-table identifier` 的 `NOT_SUPPORTED`。把这个开关放到公共文件会在预检时被拒绝。仅启用开关无法为外部 REST 服务添加能力。

## 判断查询能否用作定义

先在本连接运行定义中的 SELECT，核对每列的名称和类型。随后要分别验证能否创建、能否发布、业务查询是否会自动改写。三步各有自己的条件。

| 希望保存的查询 | 从哪种形式开始 | 需要调整的情况 |
|---|---|---|
| 明细与过滤 | 对一张表选列、计算确定性表达式，按 `WHERE` 筛行。给计算列取唯一名字 | 投影中的子查询、窗口函数和 `SELECT DISTINCT` 不适用。`IF(false, random(), 0e0)` 即使永远不会求随机值也被拒绝 |
| 分组与统计 | 输出各个分组键，并给至少一个聚合结果取名。例如 `SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM orders GROUP BY region` | 支持的例子还有 `AVG`、`MIN`、`MAX`、`COUNT(DISTINCT amount)` 和 `approx_distinct(amount)`，需有对应的参数类型。聚合中的 `FILTER`、聚合内排序、`SUM(DISTINCT amount)`、`HAVING`、`ROLLUP`、`CUBE`、`GROUPING SETS` 都不能直接使用 |
| 两表明细 | 直接读取两张基表，使用 `JOIN … ON a.id = b.id`，多个等值条件用 AND 连接。可在外面选列和过滤 | 左外连接、只用大于号连接、三表明细连接和没有等值条件的明细笛卡尔积都被拒绝。聚合定义另有可用形式，如两张基表直接 CROSS JOIN 后按地区分组求和 |
| 合并同类数据 | `UNION ALL` 连接结构一致的明细分支，或合并分组键和聚合方式相容的分支。相同行保留多份 | 去重的 UNION、不同类分支混合、分组聚合结果再作连接输入都可能使定义无法创建。不能靠去掉去重要求改变业务口径 |
| 复用上游视图 | 先物化订单明细，再按地区创建下游汇总。查询 `system.runtime.materialized_view_states.upstream_materialized_views` 检查依赖 | 展开普通视图时还会检查展开后的表达式。刷新下游不会自动触发上游刷新，按本次选定的基表输入计算，并检查[逐层授权](../../security/access.md#刷新经过多层视图时) |

**属性和查询分开检查。** 建表式的存储属性写在 `AS` 前。作为定义的查询不接受 CTE（含递归 WITH）、内联函数或命名 WINDOW。也不要以 VALUES、TABLE 查询体、LATERAL、JSON_TABLE、UNNEST 或其他表函数直接定义物化视图。别名或嵌套一层子查询无法解除这些约束。

定义可以写 `ORDER BY`、`LIMIT`、`OFFSET` 和 `FETCH`。这样的定义每次刷新都重算整个结果。例如只保存金额最高的两条订单。

```sql
CREATE MATERIALIZED VIEW top_orders AS
SELECT order_key, amount FROM orders ORDER BY amount DESC, order_key LIMIT 2;
```

排序在这里决定保存哪两行。读取 `top_orders` 时仍要写 `ORDER BY`，物化视图与普通表一样不保存行的次序。定义最外层只写 `ORDER BY` 时，刷新会执行这次排序，读者得不到好处，通常应该删掉。

## 创建与刷新

```sql
USE ice_rest.analytics;

CREATE MATERIALIZED VIEW orders_projection AS
SELECT order_key, region, amount FROM ice_rest.analytics.orders;

REFRESH MATERIALIZED VIEW orders_projection;
SELECT order_key, region, amount FROM orders_projection ORDER BY order_key;
```

先在同一连接执行 USE，保证默认 Catalog 和 Schema 随查询送达。使用 HTTP 时也要传 `X-Trino-Catalog` 和 `X-Trino-Schema`。即使基表写了三段名，省略默认上下文仍可能报 `missing default catalog`。

CREATE 建立公开定义和私有存储。REFRESH 在同一结果提交保存数据、标准 `refresh-state` 与私有发布记录。输入可核实且未变化、没有待补发结果时，普通 REFRESH 返回 0 且不提交。源端点推进但结果净零时，REFRESH 仍发布新水位。

成功的 REFRESH 返回一行 `rows BIGINT` 和相同的 `updateCount`。全量刷新返回写入行数，增量按实际插入和删除计数。分区替换按旧切片实际可见的移除行数加新切片写入行数计。这与发布后结果表的总行数分别记录。会话设置 `ice_rest.incremental_refresh_enabled = false` 强制从本次查询输入全量覆盖，即使已经新鲜也会执行。
创建或替换物化视图的用户成为所有者。刷新时先检查执行用户对目标的刷新权，再从该用户开始逐层检查源对象权限。定义直接引用基表时，刷新账号必须能读所用列。权限配置见[所有者和刷新权限](../../security/access.md#物化视图的所有者和刷新权限)。

刷新只更新指定的物化视图。上游存储精确新鲜、输出和来源相符且内部没有策略影响时，可以复用，数据权限检查止于该层输出。上游未刷新或已过期时，展开定义计算。即使上游设置了 `WHEN STALE FAIL`，也能单独刷新下游。直接查询上游仍按它自身的过期策略处理。

### 对同一张表选择不同输入

假设 `orders` 已有分支 `dev`，可以同时比较主表和分支的金额。

```sql
CREATE MATERIALIZED VIEW order_totals AS
SELECT 'current' AS source_name, sum(amount) AS total FROM orders
UNION ALL
SELECT 'development', sum(amount) FROM orders FOR VERSION AS OF 'dev';

EXPLAIN REFRESH MATERIALIZED VIEW order_totals;
REFRESH MATERIALIZED VIEW order_totals;
SELECT source_name, total FROM order_totals ORDER BY source_name;
```

两边起初都是 30。只向主表追加 6 后再刷新，当前读得到 36，分支仍为 30。标签也用带引号的名字。固定快照写成 `FOR VERSION AS OF 101`，请换成实际 ID。时间条件如 `FOR TIMESTAMP AS OF TIMESTAMP '2026-12-01 10:00:00 UTC'`，每次按原时刻重新选择。显式指定 `'main'` 采用快照的历史列定义，隐式当前读采用当前列定义。同名列重新创建后两者可以不同。引用已删除或快照已过期时，先核对来源，不能用当前数据代替。

公开视图定义会保留创建时的默认目录与 Schema。跨 Catalog 经过中间视图、最终只读本 Catalog 的基表，可以判定新鲜。最终基表跨 Catalog 时按完整查询刷新，不能依赖增量或透明改写。公开记录按有序数组表示命名空间，SQL 寻址仍限当前支持的层级。
重启和升级参见[物化视图刷新、启动与升级](../../administration/mv-management-continuation.md)。

## 策略如何影响刷新结果

刷新时先检查执行用户的权限并分析行过滤和列掩码，再检查是否需要计算。只改规则或换用户时，如果输入仍然新鲜，刷新返回 0，原结果保持不变。策略子查询实际访问的表也算输入。它们变化时需要重新计算。含 `random()` 的策略每次重算，单独使用 `current_date` 不会触发这一行为。

假设第一次由只看东区的账号刷新一张订单明细视图，西区订单 2 没有进入结果。后来管理员追加西区订单 3 并刷新。在确定性单表扫描、过滤和投影且来源只有追加时，新批次可能只加入订单 3，订单 2 仍然缺失。聚合视图在当前或历史结果受策略影响时会全量重算。

普通追加保留历史批次引用的策略表。名单表换快照后，即便当前管理员不再使用名单，也要重新计算。要恢复完整内容，请由能读取全部原始数据的账号在同一会话中执行以下操作。示例使用 Catalog `lake`，替换成实际名称。

```sql
SET SESSION lake.incremental_refresh_enabled = false;
REFRESH MATERIALIZED VIEW lake.reports.daily_sales;
RESET SESSION lake.incremental_refresh_enabled;
```

用管理员核对源查询与物化结果。全量结果为空时也返回 0，请核对实际发布。受策略影响的发布不参与透明改写。下游会展开这类上游的定义，按本次实际策略决定是否参与。未受影响的完整发布仍可用于带过滤条件的查询。直接点名存储表和状态表时须单独配置权限，详见[访问控制](../../security/access.md#行过滤与列掩码)。

## 刷新后的快照保留

REFRESH 成功发布结果或只推进刷新进度时，先检查结果表，再检查本次发布引用的聚合状态表。没有发布时不做维护。维护使用原刷新语句的权限、目录和期限，正常维护失败保留原刷新结果及行数。取消或到期仍按原语句处理。

在 FE 的 `catalog/*.properties` 中设置以下两个属性。它们没有会话级覆盖。

| 属性 | 默认值 | 作用 |
|---|---|---|
| `iceberg.materialized-views.refresh-snapshot-retention-period` | `4h` | 非负时长。按语句开始时间计算截止点。没有严格早于截止点的快照时跳过。 |
| `iceberg.materialized-views.refresh-max-snapshots-to-expire` | `200` | 取值 0 至 2147483647。每表按首次快照总数减批量、至少保留 1 个换算默认保留数。设成 0 可关闭本目录的刷新后维护。 |

例如，12:00 开始刷新，默认截止点为 08:00。正好 08:00 的快照不算更早。分支自己的保留策略、标签和并发提交都会影响结果。批量设为 2、首次有 4 个旧快照时，默认保留 2 个。若冲突后出现第 5 个新头，重试仍保留最近 2 个，在普通单链上可能移除 3 个。

`maintenance_enabled=false` 通过物化视图设置时只关闭结果表的自动过期。状态表独立读取自己的开关。修改在准备或冲突重试观察到新值时生效，已经准备的请求仍可能提交。有候选但表上 `gc.enabled=false` 时拒绝过期。目录批量为 0 时连维护专用读取都不会发生。

**缩短保留期前，先核对最长查询时间、嵌套视图和外部读者。** 已绑定旧文件的查询可能失败。自动过期不额外保留历史发布路径。下游按公开版本和基表核对，不要求保留上游历次存储快照。基表历史不足可能使增量窗口不可用。下次刷新可能需要完整覆盖或从源重算。

用查询 ID 查找 `NOVAROCKS_MV_REFRESH_SNAPSHOT_EXPIRY`，按 `storage` 和 `state` 分别核对结论。再按操作 ID 关联 `NOVAROCKS_MV_REFRESH_SNAPSHOT_EXPIRY_PREPARED` 和 `NOVAROCKS_MV_REFRESH_SNAPSHOT_EXPIRY_RECLAMATION`。计划移除量不能证明文件已删，缺失计数表示没有相应证据。参见[物化视图的维护边界](maintenance.md#物化视图的维护边界)。

## 判断一次刷新做了什么

以下语句继续使用同一个测试视图。先刷新一次并确认基表没有新的写入，再观察第二次刷新。

```sql
SHOW CREATE MATERIALIZED VIEW orders_projection;
EXPLAIN REFRESH MATERIALIZED VIEW orders_projection;
REFRESH MATERIALIZED VIEW orders_projection;
SELECT count(*) FROM orders_projection;
```

第二次刷新没有输入变更时返回 0，之前的结果仍可查询。追加基表后再次检查计划。展开后仅含确定性单表扫描、过滤和投影时，可按已证明的追加窗口只写新行。窗口可包含不改变逻辑内容的文件整理。删除、覆盖或历史证据不足时不能据此追加。其他定义可以完整计算，具备维护算法的聚合还可复用状态。实验完成后，只对本次新建的对象执行 `DROP MATERIALIZED VIEW orders_projection`，不要手工删除其私有存储表。

## 点名读取与查询改写

省略 `GRACE PERIOD` 时，点名读取可无限期使用符合条件的已有发布，透明改写要求精确新鲜。显式指定 `GRACE PERIOD INTERVAL '0' SECOND` 时两个入口都要求精确新鲜。默认过时行为为 `INLINE`。下面的定义给出五分钟宽限。

```sql
CREATE MATERIALIZED VIEW orders_with_grace
GRACE PERIOD INTERVAL '5' MINUTE
WHEN STALE FAIL
AS SELECT order_key, amount FROM ice_rest.analytics.orders;
```

显式正宽限从产生该发布的刷新**开始时刻**算到当前语句的开始时刻，包含截止点。跳过刷新不会重新计时。点名读取时，如果存在有效发布且定义版本一致，宽限允许时直接读取上次结果，只检查读者对物化视图所选列的 `SELECT` 权限，不再分析定义或检查基表。即使基表刚删除了一列，也可能读到原来的值。若定义版本已改变，要先确认来源绑定和历史仍然适用，才能使用宽限。

结果已过时且不能使用宽限，或没有可用发布时，`FAIL` 返回 `VIEW_IS_STALE`，`INLINE` 展开当前定义。使用文件规则时，展开定义按[视图规则](../../security/access.md#物化视图的所有者和刷新权限)逐层检查权限，因此可能返回 `PERMISSION_DENIED`。定义因缺表或缺列无法展开时，`INLINE` 返回 `INVALID_VIEW` 和具体原因。

`REFRESH MATERIALIZED VIEW` 直接报告 `TABLE_NOT_FOUND`、`COLUMN_NOT_FOUND` 等原始错误，保留物化视图名和定义中的位置。固定输出不再匹配时，刷新仍返回 `VIEW_IS_STALE`。

`system.metadata.materialized_views.freshness` 显示应用宽限前的状态。定义失效、来源绑定改变或历史断开时显示 `STALE`，无法比较的输入（如跨 Catalog 来源、系统表或 Iceberg 元数据表）使状态为 `UNKNOWN`，有明确变化则优先显示 `STALE`。定义只读常量也能保持新鲜。上游只重刷存储不会使下游过时。上游公开版本或选定的基表内容改变会使下游过时。若访问策略实际读取了上游存储，还会核对该存储的快照。因此，点名读取仍返回上次结果时，系统表也可能显示 `STALE`。透明改写只允许版本相符且仅数据过时的候选使用宽限。

`SHOW CREATE MATERIALIZED VIEW` 显示有效策略。替换定义时，省略的策略项恢复各自的默认值。改列注释保留策略。

是否改写还取决于候选定义、版本、列绑定、查询语义和允许的时效。显式正宽限内，直接写基表名也可能读到上次发布，见[四行与五行的对照](#有宽限时为什么直查也只有四行)。可以在 session 中开启并用 `EXPLAIN` 检查是否命中：

```sql
SET SESSION novarocks_enable_materialized_view_rewrite = true;
EXPLAIN SELECT region, SUM(amount)
FROM ice_rest.analytics.orders
GROUP BY region;
```

命中时计划包含 `rewritten with mv: <name>`，同时检查 SCAN 实际读取的对象。下面用两类定义说明如何判断候选。先核对所用列、基表身份、当前发布及新鲜度，再判断存储结果中是否保留了足够的信息。即使满足条件，优化器也可能选择直接读取基表。

| 已保存的结果 | 可以尝试的查询 | 不应依赖该结果的查询 |
|---|---|---|
| 八月明细，保留日期、地区和金额 | 查询八月的一部分，或在剩余行上再按地区求和。需要的日期仍在明细中 | 范围包含九月一日，或要求读取已丢弃的列。参见[八月订单的完整对照](mv-practice.md) |
| 按 `region, day` 保存 `SUM(amount)` 和 `COUNT(*)` | 按地区重新汇总 SUM 和 COUNT，或只对地区键增加过滤 | 先筛单笔 `amount > 5` 再求和需要明细。此定义也不会为按地区的 `AVG(amount)` 或 `COUNT(DISTINCT day)` 自动改写 |

关闭改写后对照业务行值与重复次数。若计划仍读基表，先核对[查询改写候选何时恢复](../../administration/mv-management-continuation.md#改写候选何时恢复)，再查定义、过滤条件、权限和统计。仅点名视图能查出行，无法证明原 SQL 命中了它。

## 互通与升级

NovaRocks 在结果表快照上发布标准 `refresh-state`，在公开 View 上写入显式宽限与过时策略。实现相同记录约定的外部读者可使用这些事实读取 NovaRocks 的发布。本页不覆盖由其他引擎创建的物化视图。迁移时需单独核对定义、发布格式和过期策略。创建、刷新、修改和删除 NovaRocks MV 均通过 NovaRocks 执行。

新版采用新的私有文档格式。升级前暂停旧版 MV 的创建、刷新与修改，等在途语句退出，再用旧版本删除此前创建的全部 MV。清理经核实的旧私有表后部署新版，按保存的定义重建和刷新。[部署顺序](../../administration/mv-management-continuation.md#旧对象与名字重用)

## 日期时间函数语义切换与回退

日期时间函数升级可能改变结果而保留公开签名。例如，TRC-6D6 前的 `date_format(d, '%c')` 对 3 月返回 `03`，新语义返回 `3`。升级后的 FE 可以用新语义重绑原 SQL，同时在湖中读到旧语义发布。底表快照没变时，个别受影响 MV 仍可能被改写选中。

1. 暂停受影响对象的外部刷新与业务流量，记录定义、依赖、对象 UUID、源快照、P 和代表值。
2. 由支持旧格式的程序处置不能保留的对象。需要重建时按目标定义创建，等准确基表版本可用后刷新。
3. 比较目标直读与关闭改写后的基表行袋，核对实际发布和输入快照后再开放业务流量。

Iceberg 的行谱系、增量窗口和原发布的选择条件参见[湖上对象与条件发布](../../../../../adr/ADR-0282-materialized-view-mutations-use-lake-evidence.md)。

## 一笔订单何时进入报表

先按[存储表配置](#先启用存储表能力)准备支持普通视图和受管 MV 的 REST Catalog，重启相关角色后核对实际目录。在独占 Schema 中使用全新名称，需要创建和删除表、两种视图及执行刷新的权限。保持改写开关为默认 true。沿用[四笔订单](changes.md#分开核对三个引用)，只取初始行，不建立其他引用。

```sql
CREATE TABLE sales (id INTEGER, amount DECIMAL(9,2), region VARCHAR)
WITH (format_version=3, partitioning=ARRAY['region']);
INSERT INTO sales VALUES (1,12.30,'A'),(2,6.60,'A'),(3,0.01,'B'),(4,1.09,'B');
CREATE VIEW sales_by_region AS SELECT region,sum(amount) AS revenue FROM sales GROUP BY region;
CREATE MATERIALIZED VIEW mv_sales AS SELECT region,sum(amount) AS revenue FROM sales GROUP BY region;
SHOW CREATE VIEW sales_by_region;
SHOW CREATE MATERIALIZED VIEW mv_sales;
```

### 每一步都做同一组检查

记下基表头，再比较三个入口。EXPLAIN 使用同样的聚合，省去最终展示顺序。

```sql
SELECT snapshot_id FROM "sales$refs";
SELECT * FROM sales_by_region ORDER BY region;
SELECT * FROM mv_sales ORDER BY region;
SELECT region,sum(amount) AS revenue FROM sales GROUP BY region ORDER BY region;
EXPLAIN SELECT region,sum(amount) AS revenue FROM sales GROUP BY region;
```

刚建好先检查一次。下面每组命令结束后再做一次。前两次出现的快照号记为 S，追加后的新头记为 T。

```sql
EXPLAIN REFRESH MATERIALIZED VIEW mv_sales;
REFRESH MATERIALIZED VIEW mv_sales;
```

```sql
INSERT INTO sales VALUES (5,2.00,'A');
```

```sql
EXPLAIN REFRESH MATERIALIZED VIEW mv_sales;
REFRESH MATERIALIZED VIEW mv_sales;
```

| 检查时点 | 基表头 | 普通视图 A | 点名 MV 的 A | 原 SQL 的 A | 原 SQL 的计划 |
|---|---|---:|---:|---:|---|
| 创建后 | S | 18.90 | 18.90 | 18.90 | 扫 sales，再聚合 |
| 首次刷新后 | S | 18.90 | 18.90 | 18.90 | 读取存储表，命中 mv_sales |
| 追加订单 5 后 | T | 20.90 | 18.90 | 20.90 | 扫 sales，再聚合 |
| 再次刷新后 | T | 20.90 | 20.90 | 20.90 | 读取存储表，命中 mv_sales |

B 始终是 1.10。追加后点名仍返回上次发布的 18.90。原查询没有显式正宽限，不能透明复用这个旧结果。再次刷新后两个入口都能看到 20.90。输入不变时再普通刷新返回 0。普通查询是否复用结果看 `rewritten with mv: mv_sales` 与 SCAN 的目标，不能靠刷新计数判断。存储表名称由系统管理，不要直接对其执行写入、维护或删除。

FE 重启后，重新发现改写候选需要时间。没命中时先核对会话开关、定义、基表头、刷新计划和时效，再查[重新发现](../../administration/mv-management-continuation.md#改写候选何时恢复)。准备重建前保留两份 SHOW CREATE、查询 ID、两组结果、计划与原快照号，先核对是否有未决发布。

确认只涉及本次对象，依次执行 `DROP MATERIALIZED VIEW mv_sales`、`DROP VIEW sales_by_region`、`DROP TABLE sales`。

## 有宽限时为什么直查也只有四行

换新 Schema 和新连接。沿用前面的配置。此处显式指定五分钟宽限，必须在刷新开始后的五分钟内比较。`sorted_by` 在此属于 MV 的存储设置，[普通表写出排序](table-properties.md#sorted_by)另行设置。首个 SELECT 预期返回 `VIEW_IS_STALE`，因为还没有可用发布，按语句分开运行。

```sql
CREATE TABLE sales (id INTEGER, amount DECIMAL(9,2), region VARCHAR)
WITH (format_version=3, partitioning=ARRAY['region']);
INSERT INTO sales VALUES (1,12.30,'A'),(2,6.60,'A'),(3,0.01,'B'),(4,1.09,'B');
CREATE MATERIALIZED VIEW orders_with_grace
GRACE PERIOD INTERVAL '5' MINUTE WHEN STALE FAIL
WITH (sorted_by=ARRAY['id'])
AS SELECT id,amount FROM sales;
SELECT * FROM orders_with_grace ORDER BY id;
SHOW CREATE MATERIALIZED VIEW orders_with_grace;
REFRESH MATERIALIZED VIEW orders_with_grace;
INSERT INTO sales VALUES (5,2.00,'A');
SELECT * FROM orders_with_grace ORDER BY id;
SELECT id,amount FROM sales ORDER BY id;
EXPLAIN SELECT id,amount FROM sales;
```

点名和直接写 sales 的投影都只看到前四行，计划显示 `rewritten with mv: orders_with_grace`。**需要以当前基表为准时，先核对计划。** 在同一演练连接执行下面的对照，检查实际扫描目标。

```sql
SET SESSION novarocks_enable_materialized_view_rewrite = false;
EXPLAIN SELECT id,amount FROM sales;
SELECT id,amount FROM sales ORDER BY id;
SELECT * FROM orders_with_grace ORDER BY id;
RESET SESSION novarocks_enable_materialized_view_rewrite;
REFRESH MATERIALIZED VIEW orders_with_grace;
SELECT * FROM orders_with_grace ORDER BY id;
```

关闭透明改写后，SCAN 指向 sales，读出五行。点名读仍是四行，它受自己的宽限约束。恢复会话默认值，再次刷新后点查得到五行。若耗时超过宽限，旧发布可能返回过时错误，不可据此推断数据已删除。核对后执行 `DROP MATERIALIZED VIEW orders_with_grace` 和 `DROP TABLE sales`。
