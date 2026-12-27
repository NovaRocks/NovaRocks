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

# 物化视图刷新、启动与升级

由外部调度器按依赖顺序提交全限定 `REFRESH MATERIALIZED VIEW`，如先刷新上游 U，再刷新读取 U 的 D。
单次刷新只更新点名对象。下游读到的是上游已可服务的发布。基表有更新时，上游需先完成自身刷新。

在 Trino 客户端读取最后一页确认命令结算。使用临时 FE 时，之后发送正常关闭信号并等进程实际退出。
已新鲜的 MV 返回 0。需要计算时，关闭增量会从源重新计算。没有快照的源和具有真实快照的零行源是两种输入。
后者可以首次发布空结果。前者在单源投影启用增量时可跳过，完整刷新要求当前快照。

```sql
REFRESH MATERIALIZED VIEW ice_rest.analytics.orders_mv;

SELECT target_uuid, data_eligibility
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'analytics' AND name = 'orders_mv';
```

`data_eligibility` 描述实际湖上对象的数据资格。核实某次提交还须比对原请求、对象 UUID、父快照与该次发布记录。
同一 FE 上的刷新和 DDL 也能并发。固定基准已推进时，先核实胜者，再按当前对象决定是否再次刷新。
结果未知时要保留原请求和文件，核对 catalog 的实际效果。后续 REFRESH 独立读取当前状态，不能据此推断上次请求的成败。

聚合刷新先提交私有状态表 T，再发布结果表 S。只提交 T 时，下一次普通刷新可从已核实的 T 完整发布 S。
撤回核验失败时先检查输入和目标内容。现行发布对损坏或必要的 T 已丢失时，保存定义与对象身份，核实在途操作已结束，
执行 `DROP MATERIALIZED VIEW` 后按定义重新创建并刷新。按准确归属清理遗留的私有表，切勿接管同名异主对象。

## 角色重启与配置迁移

为临时集群预置可部署的 catalog 配置。从各角色目录移除 `novarocks.state-store.*` 和 `novarocks.application.state-store-policy.*`。新 FE 可按名读取和刷新同格式的湖上目标，无需迁移本地库。
重启后 FE 从空索引开始，发出 READY 后立即扫描。查询不等首轮完成，缺少候选时仍可走基表。
按名读取、系统表查询和刷新不会填充改写索引。无需为了恢复改写而手工刷新 MV。

从角色目录中移除旧的 MV 管理调度和 Iceberg 维护配置。现有维护命令和迁移边界如下。
新建 MV 时移除旧刷新策略、间隔、暂停和写者属性。通用 Iceberg 表的显式维护仍使用该表支持的过程。

## 改写候选何时恢复

每个 FE 独立使用本地服务凭据列举已准入且支持读取视图的 Iceberg 目录。它逐页读取
namespace 与公开视图，按名加载视图，对相关 MV 继续读取结果表和绑定。后台不会刷新数据或读取基表行。
查询仍在本句内回湖核对对象、权限、来源与新鲜度。其他 FE 的变更可能要等下一次完整覆盖才被发现。
扫描期间本 FE 已确认的同名修改优先，改名后重读与外部变更交错时仍可能暂时漏选或保留旧候选。

只在 FE 的 `novarocks.properties` 中设置常规间隔，单位为毫秒。下例为默认值。

```properties
novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms=600000
```

间隔从常规轮结束时算起，必须为正且能由单调时钟表示。回退到不认识此键的版本前先移除该键。
新准入和换代冲突会触发补扫，过期通知核对一次后丢弃。补扫不推迟常规轮。
一次只跑一轮，所有选中目录完成或报告失败后才一起合并。每次后台请求单独使用 300 秒期限，
持续续页仍可能拖慢其他目录。缩短间隔会增加每个 FE 对同一座湖的请求量。

- 能力探测或 namespace 列举失败时保留旧目录，按运行时实例从 100 毫秒起指数退避并加入抖动，
  最晚由常规轮重试。每次从第一页重读，第 k 页持续失败时，N 次补扫会额外读取 N × k 页，
  另计探测和单次 HTTP 内的重试。缺少静态能力的目录跳过。
- 单个 namespace 列举失败时保留该范围，单项失败只保留该名字，等后续扫描恢复。
  删除前必须另取完整清单，不能用索引代替查引用或查所有者。
- FE 停止时取消在途请求，等原任务退出后再关闭 catalog。共享 REST 会话初始化返回的取消错误
  仍按读取范围处理，只有本任务的停止信号能结束对账。

排查漏选时先看 FE 的 `novarocks_mv_reconciliation_rounds_total` 的 trigger、outcome 和
`last_completed_timestamp_seconds`（同一前缀）。部分完成也会更新时间，需结合
`running`、`catalogs_processed`、`catalog_retries_total`、`skipped_views_total` 与逐目录日志判断。
`index_entries` 只统计当前准入分区中的候选数。再用 EXPLAIN 核对实际改写目标，确认查询开启改写、
候选在前 16 个名字内，且发布可用。见 [改写候选对账](../../../../adr/ADR-0344-reconcile-mv-rewrite-candidates-from-iceberg.md)。

## 旧对象与名字重用

升级到语句内核验版本前，保存需要重建的 MV 定义和原对象身份，暂停向旧 FE 提交 MV 创建、刷新和修改，并等在途语句全部退出。用旧版本删除全部旧 MV，再查询 `system.runtime.materialized_view_storage_orphans` 并清理经核实的旧私有表。随后停止旧 FE、部署新版并按需重建和刷新。新版不迁移旧格式，不能依赖新版删除旧对象。
Iceberg REST 按名执行 DROP。已经发出但首次迟到的 DROP 可能删除之后创建的同名对象。
需要保留后继对象时，先取得原请求实际收束的证据，再重用公开名字。

- [ADR-0333 刷新核验与条件发布](../../../../adr/ADR-0333-verify-materialized-view-refreshes-within-the-statement.md)
- [湖上对象与条件发布](../../../../adr/ADR-0282-materialized-view-mutations-use-lake-evidence.md)
- [FE/BE 分布式部署](../configuration/roles.md)
- [可替换 FE 与 drain](disposable-frontend.md)

复查时可沿[销售汇总演练](../connectors/iceberg/materialized-views.md#一笔订单何时进入报表)核对基表头、点查、计划和允许的宽限。
