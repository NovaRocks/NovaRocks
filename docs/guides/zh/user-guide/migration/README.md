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

# 从 Trino 迁移查询

[按源端名称找差异](compatibility.md) · [排序、重复行、时间与 JSON](results.md) · [迁移一张 Iceberg 表](cutover.md)

[产品功能与支持范围](../overview/README.md#产品功能全景与支持范围) · [语句索引](../sql-statements/README.md) · [客户端](../clients/README.md)

本文对照 [Trino 484](https://github.com/trinodb/trino/tree/484/docs/src/main/sphinx) 和本手册同版的 NovaRocks。先用 `novarocks --build-info` 记录自己的版本。能连接客户端、能解析 SQL、能在某个 Catalog 上执行，分别需要验证。

## 迁移 OAuth2 登录与授权

[English](../../../en/user-guide/migration/README.md)

| 负责对象 | 先用隔离账号核对 | 决定能否继续的证据 |
|---|---|---|
| SQL 用户与连接池 | [登录和刷新](clients.md) → [在同一连接换人](governance.md) | 预期拒绝后原用户未变，RESET 后行、类型和组都恢复 |
| 调度作业 | [服务账号](clients.md) → [目录身份和实际文件访问](lake.md) | 运行时间跨过凭据到期点后仍有等价授权，写入可独立对账 |
| 部署与网页管理员 | [FE 配置与页面身份](governance.md) → [网关切流和回退](cutover.md) | 两类回调返回正确 FE，旧查询可结束，新请求按当前用户判权 |

对照 Trino 484 服务、CLI、JDBC 和原版网页。每套 NovaRocks 用一个 FE 和三台 BE 演练。蓝绿演练用两套独立集群。保留同一服务包及摘要、各角色的有效非秘密设置、客户端版本、IdP 和目录策略版本。两端使用隔离的浏览器、回调和写入副本。清除诊断里的凭据、Cookie、授权地址和回调参数。

逐组合记录结论。原操作、授权和恢复方式均一致才可直接迁入。只换主机、证书或账号时记录环境替换。需要新路由或角色授权时先调整部署。明确不支持的操作保留原入口。以下 A1～A7 是复验步骤，**没有双端结果的组合保持未评估**。

## 按原作业查差异

| 要迁移的内容 | 先做哪项检查 |
|---|---|
| [查询与分析 SQL](queries.md) | 用空集、NULL、重复键和并列分数核对集合、连接、分组、窗口和分页 |
| [函数与类型](expressions.md) | 以原参数类型检查正则模式、JSON 路径、日期精度、金额和摘要恢复 |
| [数据源、存储与运维](lake.md) | 分开检查 Catalog、文件格式、表版本、快照读取和维护命令 |
| [建表、变更和事务](writes.md) | 检查目标表能否写、重复来源如何处理，以及中途失败会保留哪几步 |
| [客户端与协议](clients.md) | 核实驱动、会话、预编译、翻页和取消，逐项比较结果类型 |
| [权限、配置与资源管理](governance.md) | 用应用的真实身份验证可见行、访问权限、会话设置和排队行为 |

例如迁移含 `sorted_by` 的 DDL，先查[普通表受限项](../connectors/iceberg/table-properties.md#sorted_by)，不要套用物化视图的存储属性。

## 用三行核对空值位置

```sql
SELECT x FROM (VALUES 3, NULL, 1) AS t(x) ORDER BY x;
SELECT x FROM (VALUES 3, NULL, 1) AS t(x) ORDER BY x ASC NULLS LAST;
```

两条都按 1、3、NULL 的顺序返回，与 [Trino 484 的排序规则](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/select.md#order-by-clause)一致。升序和降序省略空值位置时都将 NULL 放在最后。检查分页时比较[实际入选行](results.md#先确定哪几行会入选)，并在并列时增加能唯一定位行的排序键。

### 升级后核对依赖排序的结果

[NovaRocks 92caece3c8 的分页示例](https://github.com/NovaRocks/NovaRocks/blob/92caece3c8e65a3155d7b51a9af4e1f71f4008b4/docs/guides/zh/user-guide/migration/results.md#先确定哪几行会入选)中，普通 `ORDER BY x LIMIT 2` 取到 NULL、1。当前取到 1、3。业务若确实需要旧结果，请显式写 `ORDER BY x NULLS FIRST LIMIT 2`。不要一并改写原先就把 NULL 放在最后的窗口。

- 普通查询、窗口和聚合调用内的排序都采用上述缺省位置。检查 `LIMIT`、排名、`first_value`、`last_value`、`array_agg`、`listagg` 和 `multimap_agg`。含 NaN 或并列键时，首尾值和聚合成员顺序可能变化。需要固定列名时显式写别名。
- MAP 不能直接用作排序键或窗口分区键，包括函数内的 `ORDER BY`。可以按其他可排序列排序并输出 MAP，普通 `GROUP BY` 仍可按 MAP 分组。
- `JSON_VALUE` 返回 CHAR 时去掉存储值末尾的空格，显示时仍补足声明宽度。`min`、`max`、`min_by` 和 `max_by` 比较 CHAR 键时按补空格后的值决定顺序。
- `qdigest_agg` 和 QDigest 的 `merge` 按调用内次序处理输入。不同顺序可能改变选用的精度或首先报告的解码错误。

核对物化结果时，沿定义追踪上述函数、隐式类型转换以及经普通视图和物化视图间接引用的表达式。普通刷新可能保留旧行。按[物化视图发布规则](../../../../adr/ADR-0267-mv-publishes-bound-source-and-storage-facts.md)从上游到下游全量重算受影响的结果，逐个核对新发布的快照和数据后再继续。若采用 `CREATE OR REPLACE MATERIALIZED VIEW` 再 `REFRESH MATERIALIZED VIEW`，由原所有者执行，避免改变所有权。

## 逐类检查差异

这些条目包括客户端生成的 SQL、其他方言的常见写法和有条件的 Connector 能力。迁移前在目标版本逐项检查。

| 原操作或预期 | NovaRocks 的限制 | 可采用的做法 |
|---|---|---|
| `> ALL (...)`、`= ANY (...)` | 当前不支持这组量词比较 | 先核实 [IN 的单列投影和空值](results.md#量词与空值)。相关子查询另验 |
| 窗口聚合 FILTER | 两端共同限制 | 需要条件求和时将 [CASE 放入 sum](results.md#窗口与数组序号)。窗口 DISTINCT 按函数另查 |
| `UNNEST(ARRAY[ROW(1,2)])` | 按顶层字段展开，用 `AS u(a,b)` 命名 | 需要保留整行或升级已保存的视图时，按[行数组升级步骤](../connectors/iceberg/row-unnest-upgrade.md)核对 NULL 和列声明 |
| `UNNEST … WITH ORDINALITY` | 支持独立或关联的数组和 MAP。用 [`UNNEST(m,a) AS u(k,v,x)`](../functions/collections.md#unnest) 对齐条目和元素 | [按父行获取序号](../functions/collections.md#按位置展开和保留空订单)，别名列表末尾加一个序号列名 |
| 直接展开 MAP | 参数须为数组 | 映射先转 `map_entries`，见[集合示例](../functions/collections.md) |
| `json_extract_scalar`、`json_extract` | 分别返回 VARCHAR 与 JSON | 按[路径与结果类型](results.md#json_extract-和-json_extract_scalar)选择标量提取或子文档，需整数时再看 JSON_VALUE |
| `EXPLAIN (TYPE IO)`、`TYPE VALIDATE`、`FORMAT JSON` | 对 SELECT 的这些选项返回 NOT_SUPPORTED | 先看文本计划和实际扫描指标，依赖 JSON 结构的工具需要单独适配 |
| 用 CREATE OR REPLACE TABLE 替换表 | 已有 Iceberg V2、V3 表支持原址替换和[自读 CTAS](../sql-statements/create-table-as.md#用查询替换已有表) | 新根没有父快照。核对旧历史和下游基线。 |
| 在 HMS 连接中写数据 | HMS 仅提供只读兼容访问 | 使用可写的 REST Catalog，按节点部署凭据。 |
| 在 V2 上 UPDATE、MERGE | 可写主分支 | 保持 V2，先核对下游对位置删除的支持。命名分支写入和行血缘另查 [Iceberg 表格式](../connectors/iceberg/README.md) |
| UPDATE … FROM | 在 FROM 处报语法错误 | 使用已支持的 [MERGE 来源](../connectors/iceberg/dml.md#-merge-into)，保证同一目标行只有一个匹配。 |
| 在 Iceberg optimize 中指定 sorted_by | 返回 NOT_SUPPORTED | 无排序需求时使用[支持的压缩参数](../connectors/iceberg/README.md#用三行数据核对维护参数)。指定排序没有等价替换。 |
| SHOW BRANCHES | 返回 NOT_SUPPORTED | 在已有表查询 `"sales$refs"`，对照分支和标签。 |
| START TRANSACTION 后提交多条语句 | 不支持该事务流程，COMMIT、ROLLBACK 不能建立事务 | 逐条核对提交效果，避免把多条语句当作一次提交。 |
| 使用 GRANT、REVOKE、CREATE ROLE 等维护权限 | 语句准入不支持这组权限管理命令 | 核实部署的认证和访问控制边界，不假定默认身份具有特定 SQL 角色。 |

### `regexp_like`

本版可直接用 `regexp_like(code,'^[a-z]+[0-9]{3}$')` 检查不含换行的订单号。需要在分隔处保留字符时，可以用 `regexp_split('ab','(?=b)')` 得到两段 a 和 b。迁移提取、替换、计数和定位时，另行核对[各函数的模式与错误分类](../functions/strings.md#先分清函数名模式和参数错误)。

用[销售月报的两端对照](monthly-report.md)从第 5 笔坏金额和第 6 笔跨月订单定位差异。

## 如何验收迁移

1. **保留环境。** 记录源端与目标端版本、客户端、身份、时区、Catalog、Schema 和会话覆盖项。按[配置支持矩阵](../configuration/lookup.md)逐键迁移，区分不支持、可以解析但没有执行效果和实际生效。
2. **固定输入。** 用相同的快照 ID 或同一组 VALUES。对[日期与时间](../sql-language/types.md)先检查精度和时区，再看客户端显示。比较 DOUBLE 时保留误差说明，金额使用相同的 DECIMAL 类型。
3. **核对结果。** 先比列名和类型，再比总行数、缺失数和重复次数。无 ORDER BY 时按相同键汇总或排序后比较。用下面这条无外部表查询测试最小数据集。
4. **复核执行。** 正确性一致后，保留同一输入的[执行计划、执行统计和客户端耗时](../performance/profile.md)。源端的执行选项即使被接受，也应对照目标计划确认。

```sql
WITH t(id, amount) AS (VALUES (1,100),(1,100),(2,NULL),(3,300))
SELECT count(*) AS rows_seen, count(DISTINCT id) AS ids,
       count(amount) AS valid_amounts, sum(amount) AS total
FROM t;
```

预期依次为 4、3、3、500。若上游错误地合并两条重复记录，总额会变为 400，去重后的 ID 数仍是 3。还可用[完整月报](../sql-statements/monthly-sales.md)复核月界、零目标和坏值。

## 切换和回退

按[上线和回退检查](../deployment/cutover.md)核对服务、驱动和写入交接。保留原表和原连接配置。新应用先做只读核对，再验证专用表的[追加、变更和快照](../connectors/iceberg/changes.md)。核对下游依赖和结果后再切换流量。回退前停止新写入，查明最后一次已发布的版本，避免两个系统重复提交同一批数据。
出现提交结果未知时先[核对外部状态](../connectors/iceberg/lake-publication.md)。
