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
重启后普通查询先走基表。按名读取、系统表查询和刷新不会填充改写索引。
从角色目录中移除旧的 MV 管理调度和 Iceberg 维护配置。现有维护命令和迁移边界如下。
新建 MV 时移除旧刷新策略、间隔、暂停和写者属性。通用 Iceberg 表的显式维护仍使用该表支持的过程。

## 旧对象与名字重用

升级到语句内核验版本前，保存需要重建的 MV 定义和原对象身份，暂停向旧 FE 提交 MV 创建、刷新和修改，并等在途语句全部退出。用旧版本删除全部旧 MV，再查询 `system.runtime.materialized_view_storage_orphans` 并清理经核实的旧私有表。随后停止旧 FE、部署新版并按需重建和刷新。新版不迁移旧格式，不能依赖新版删除旧对象。
Iceberg REST 按名执行 DROP。已经发出但首次迟到的 DROP 可能删除之后创建的同名对象。
需要保留后继对象时，先取得原请求实际收束的证据，再重用公开名字。

- [ADR-0333 刷新核验与条件发布](../../adr/ADR-0333-verify-materialized-view-refreshes-within-the-statement.md)
- [湖上对象与条件发布](../../adr/ADR-0282-materialized-view-mutations-use-lake-evidence.md)
- [FE/BE 分布式部署](distributed.md)
- [可替换 FE 与 drain](disposable-frontend.md)
