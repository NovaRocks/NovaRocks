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

# ALTER MATERIALIZED VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

调整物化视图的名称、所有者或支持的属性，也可以手动维护 Iceberg 存储。修改分区方式可能涉及结果存储的重组。改分区需要目标的 `OWNERSHIP`，并从执行者开始检查定义中引用的对象，无需另授目标的 `UPDATE`。

## 语法

```text
ALTER MATERIALIZED VIEW [ IF EXISTS ] name RENAME TO new_name
ALTER MATERIALIZED VIEW [ IF EXISTS ] name SET PROPERTIES property = value [, ...]
ALTER MATERIALIZED VIEW name SET AUTHORIZATION [ USER ] user_name
ALTER MATERIALIZED VIEW name EXECUTE procedure_name [ ( [ argument [, ...] ] ) ]
```

先保存完整定义与当前可读状态。分区列须来自视图输出，允许的转换受视图形态约束。

## 示例

在同一连接中使用 `USE lake.demo_shop` 选定独占 Schema，沿用[刷新示例](refresh-materialized-view.md)。

```sql
ALTER MATERIALIZED VIEW mv_sales SET PROPERTIES partitioning = ARRAY['id'];
SHOW CREATE MATERIALIZED VIEW lake.demo_shop.mv_sales;
```

检查新定义有 `partitioning = ARRAY['id']`。本版本这条 SET PROPERTIES 使用三段目标名时可能返回 `GENERIC_INTERNAL_ERROR` 并提示默认 Catalog 名称不符。先指定默认上下文，再使用不带前缀的准确名字。变更后检查刷新和查询结果，再调整依赖方。

## 转让所有者

```sql
ALTER MATERIALIZED VIEW lake.demo_shop.mv_sales SET AUTHORIZATION USER NewOwner;
EXPLAIN REFRESH MATERIALIZED VIEW lake.demo_shop.mv_sales;
```

转让保留已有结果，不触发重算。读者需要展开定义时，系统检查 `NewOwner` 的权限。转让不会给新所有者授权，应先核对其[读取和受托权限](../security/access.md#物化视图的所有者和刷新权限)。

转让不改变刷新身份。在途刷新和后续刷新都从各自的执行用户开始检查。上例第二条语句还要求执行者有目标的 `UPDATE` 并通过定义的读取检查。输入没有变化时，计划显示 `MV refresh: NoChange`。

文件规则要求执行者对物化视图有 `OWNERSHIP`，且 `authorization` 允许转给目标用户。用户名保留大小写，系统不查验它是否存在。缺少所有者属性的物化视图也可以这样补上。其他引擎创建的物化视图同样可以转让。

| 错误码 | 检查项 |
|---|---|
| `TABLE_NOT_FOUND` | 名称不存在，或指向基表、普通视图等其他对象。普通视图用 [ALTER VIEW](alter-view.md) |
| `NOT_SUPPORTED` | 目标是 `ROLE` |
| `INVALID_ARGUMENTS` | 目标用户名全为空白 |
| `PERMISSION_DENIED` | 核对执行者的 `OWNERSHIP`。转让时还要检查转让规则，改变分区时还要检查源对象权限 |

同一物化视图的替换和转让以最后提交的为准。需要确定的顺序时串行执行。

## 手动维护 Iceberg 存储

对 NovaRocks 创建且存储归属完整的物化视图使用公开名。以下示例假定已按[刷新示例](refresh-materialized-view.md)创建 `lake.demo_shop.mv_sales`，每条命令都可独立执行。

```sql
ALTER MATERIALIZED VIEW lake.demo_shop.mv_sales EXECUTE optimize(file_size_threshold => '100MB');
ALTER MATERIALIZED VIEW lake.demo_shop.mv_sales EXECUTE optimize_manifests;
ALTER MATERIALIZED VIEW lake.demo_shop.mv_sales EXECUTE expire_snapshots(retention_threshold => '14d', retain_last => 3);
ALTER MATERIALIZED VIEW lake.demo_shop.mv_sales EXECUTE remove_orphan_files(retention_threshold => '14d');
```

| 过程 | 何时使用 | 如何读结果 |
|---|---|---|
| `optimize` | 刷新频繁，产生许多小文件时整理数据。文件阈值默认 `'100MB'` | 重写的数据文件数、移除的删除文件数和新增的数据文件数。没有候选时三项均为零 |
| `optimize_manifests` | 数据清单过多，规划读取开销大时合并清单。无参数 | 重写、新增、保留的清单数和处理的条目数。没有工作时零行 |
| `expire_snapshots` | 确定不再需要旧版本时移除历史快照，回收失去引用的文件 | 成功也返回零行。单独检查存储和日志确认实际回收量 |
| `remove_orphan_files` | 清除失败写入等留下的足龄孤儿文件 | 处理的清单数、活跃文件数、扫描文件数、删除文件数和删除字节数。没有当前快照的表跳过扫描 |

先处理结果表，再处理聚合视图持有的状态表。普通投影视图只有结果表。整理只涉及使用中的表，两项清理覆盖仍归视图所有的表。命令不会刷新视图或维护基表，也不能通过普通表过程直接操作私有表。未首刷、结果已陈旧或定义暂时无法计算时，只要存储归属仍可核实就可以维护。若创建中断、公开对象被替换或缺少必要绑定，先核查对象和创建记录，不能靠同名对象恢复归属。

**先核对权限。** 按执行者检查公开视图上的表过程执行权限和读取权限。不会切换到定义所有者，也不要求执行者能读基表。缺少 SQL 所有者本身不影响维护。文件访问控制中的 `procedures` 约束 `CALL`。即使目录规则为 `read-only`，有视图读取权限且通过其他策略的用户也可能执行这些过程并删除文件。独立的只读访问控制会拒绝表过程。

**再确定保留期。** 两项清理默认使用 `'7d'`。目录配置 `iceberg.expire-snapshots.min-retention` 与 `iceberg.remove-orphan-files.min-retention` 分别限制最短时长，默认也为 7 天。具有相应目录会话属性设置权限的用户可以分别覆盖 `expire_snapshots_min_retention` 和 `remove_orphan_files_min_retention`。以语句开始时间计算统一截止点。保留期应覆盖所有在途写入，避免删除尚未登记的文件。

- `retain_last` 至少为 1，省略时按各表设置取值。分支的显式最少保留数优先。有效标签和查找当前结果发布记录所需的快照路径也可能推迟回收。`clean_expired_metadata` 默认 `false`，启用后还会清理无需保留的历史 schema 和分区规范。`gc.enabled=false` 阻止该表过期快照，仍允许显式孤儿清理。
- 每张表应独占存储目录。孤儿清理只扫描本表根目录。若两表根目录重叠、写入位置或仍保留的文件落在对方扫描范围内，或扫描可能覆盖视图元数据，清理会拒绝。恢复默认写入位置不会搬走历史文件。清理前还须确认其他对象没有共用这些目录。
- 参数全部按位置或全部按名称传入。暂不支持 `WHERE`、`sorted_by` 和 `drop_extended_stats`。

**失败时先查查询 ID。** 成功时返回 `metric_name varchar`、`metric_value bigint`，同名指标按表相加。整句失败不返回部分结果，已提交的变更和已确认的文件删除保留。例如结果表整理成功后，状态表被替换，命令会停在状态表。按查询 ID 核对各表的提交结论和清理记录，遇到结果未知时先确认实际状态。过期提交成功后部分文件未能回收，可能仍收到成功响应。再次提交将从结果表重新判断，并重新计算截止点。

## 相关操作

[创建条件](create-materialized-view.md) · [重新刷新](refresh-materialized-view.md)
