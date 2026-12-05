# 物化视图刷新、启动与升级

由外部调度器按依赖顺序提交全限定 `REFRESH MATERIALIZED VIEW`，如先刷新上游 U，再刷新读取 U 的 D。
单次刷新只更新点名对象。下游读到的是上游已可服务的发布。基表有更新时，上游需先完成自身刷新。

在 Trino 客户端读取最后一页确认命令结算。使用临时 FE 时，之后发送正常关闭信号并等进程实际退出。
发布响应丢失时以 catalog 的提交证据判断结果。普通刷新按原窗口严格核验，遇到可处理的既有 Invalid 或 Pending 时可显式重建。

```sql
REFRESH MATERIALIZED VIEW ice_rest.analytics.orders_mv;

SELECT target_uuid, data_eligibility, unsettled_effects
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'analytics' AND name = 'orders_mv';

ALTER MATERIALIZED VIEW ice_rest.analytics.orders_mv EXECUTE rebuild;
```

`data_eligibility` 来自实际湖上对象。`unsettled_effects` 只计当前 FE 已观察的本对象未决操作。
NULL 表示本 FE 缺相应观察。跨部署核对数据资格、原 P 与标记并检查远端提交效果。

## 空 Store 与配置迁移

为临时集群预置可部署的 catalog 配置。原 FE 完成退出后可离线迁移本地 SQLite 文件及其 sidecar，再启动并按名访问目标。
从配置中移除 `[mv_management]` 及其子段、`mv_refresh_scheduler_*` 和 `iceberg_maintenance_*`。
新建 MV 时移除旧刷新策略、间隔、暂停和写者属性。通用 Iceberg 表的显式维护仍使用该表支持的过程。

## 旧对象与名字重用

升级到标准发布格式前，保存需要重建的 MV 定义和原对象身份，暂停向旧 FE 提交 MV 创建、刷新和修改，并等在途语句全部退出。用旧版本删除全部旧 MV，再查询 `system.runtime.materialized_view_storage_orphans` 并清理经核实的旧私有表。随后停止旧 FE、部署新版并按需重建和刷新。
Iceberg REST 按名执行 DROP。已经发出但首次迟到的 DROP 可能删除之后创建的同名对象。
需要保留后继对象时，先取得原请求实际收束的证据，再重用公开名字。

- [湖上对象与条件发布](../../adr/ADR-0282-materialized-view-mutations-use-lake-evidence.md)
- [FE/BE 分布式部署](distributed.md)
- [可替换 FE 与 drain](disposable-frontend.md)
