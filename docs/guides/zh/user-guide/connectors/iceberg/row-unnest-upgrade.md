# 行数组展开与普通视图升级

当 `UNNEST(a)` 的实参是 ARRAY(ROW) 时，每个顶层字段单独占一列。嵌套字段保留原类型。迁移前请核对依赖这些列的客户端和 Iceberg REST 普通视图。即使公开列仍是同名 BOOLEAN，读取的值也可能改变。

## 用相同的输入对照

```sql
SELECT pos, x IS NULL AS missing
FROM (VALUES (CAST(ARRAY[ROW(7), ROW(NULL), NULL] AS ARRAY(ROW(n INTEGER))))) t(a)
CROSS JOIN UNNEST(a) WITH ORDINALITY AS u(x,pos)
ORDER BY pos;
```

| pos | 元素 | 原版读取整行 | 新版直接读取字段 | 新版显式包装 |
|---|---|---|---|---|
| 1 | ROW(7) | false | false | false |
| 2 | ROW(NULL) | false | true | false |
| 3 | NULL | true | true | true |

需要保留原值时，在**目标版本**将上例的展开改写为 `UNNEST(transform(a, e -> ROW(e))) WITH ORDINALITY AS u(x,pos)`。外层 ROW 只负责包装，x 保留原元素及其有效位。这条改写会增加一次数组构造，不能预先部署到按整行读取的版本。用展开后的字段重建 ROW 无法恢复原本为 NULL 的整行。

对 `map_entries(m)`，条目本身总是非空行。用 `UNNEST(map_entries(m)) AS u(k,v)` 取两列。如需保留原来名为 unnest 的一列，投影 `ROW(k,v) AS "unnest"` 并核对返回类型。也可以直接展开 MAP。参见[集合函数](../../functions/collections.md#unnest)。

## 切换前清点与试读

1. 在实际旧版本逐一检查目标 Catalog 和 namespace。用 REST List Views 清点并加载各版本，与 SHOW CREATE VIEW 对照。记录 UUID、当前版本、metadata location、各 SQL 表示、属性、保存的 Catalog 和 schema、所有者、SECURITY 模式与实际读者权限。参照[版本清点流程](temporal-view-upgrade.md)。
2. 按保存上下文重新解析直接及传递依赖，包括星号、函数返回、别名和上游视图产生的行数组。依据实参绑定确定范围。保存相同输入下的列名、顺序、类型、完整值、重复次数及 NULL 位置。来源、上下文或授权无法核实的对象标记为未解决。
3. 在隔离的目标版本按依赖顺序试读改写定义。逐列比较旧结果，特别检查单字段、匿名字段、整行 NULL 和全 NULL 字段。用实际读者身份复核授权结果。涉及[物化视图](materialized-views.md)时另查定义、刷新与读取结果。

## 切换和恢复

部署方暂停受影响的读取和定义变更，复查每个源对象及依赖的 UUID、版本、元数据和保存上下文。有变化就重新清点。等原版本退出、目标版本接管且尚未接入流量时，由原所有者按原上下文从上游到下游逐个执行 CREATE OR REPLACE VIEW，显式保留 SECURITY 模式，核对所有者和权限。每步记录并读回实际新版本、属性、其他 SQL 表示、定义、列声明、值和读者权限。传递依赖全部验证通过后才恢复相关流量。

若结果不等价、版本漂移或发布结果未知，保持相关对象及消费者隔离。区分已替换、未替换与未知对象，重新加载元数据确认实际发布及写者。禁止盲重试或覆盖其他写者。恢复时在回退版本按原身份和上下文，仅还原本次确认替换的对象，按依赖顺序恢复原定义、属性和权限。读回每个版本并复核原始值及依赖结果后再恢复读取。仅回滚二进制无法还原已发布的定义。
