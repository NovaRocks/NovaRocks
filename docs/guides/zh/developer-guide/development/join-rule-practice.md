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

# 给等值 Join 推导 IS NOT NULL

[开发示例](README.md) · [优化器、计划包与算子](plans.md)

从[连接追踪](../architecture/join.md)中取出键 k。这里为两端各加一个 NULL，观察优化器能否在 Join 前丢掉空键。按[隔离练习](README.md#在独立副本重放改动)操作。一次只变一个条件。

## 第一步，先复现缺失的候选

在 [derive_join_not_null.rs](../../../../../novarocks/sql/planner/src/optimizer/rewrite/rules/derive_join_not_null.rs) 找 `safe_sides`，临时把 `JoinKind::Inner => (true, true),` 改成 `JoinKind::Inner => (false, false),`。这只关闭该规则对内连接的推导，不要修改测试里的期望值。

```bash
cargo --config 'profile.dev.package.novarocks-sql.opt-level=0' test --locked -p novarocks-sql --lib derive_join_not_null::tests::join_type_safety_table
```

`join_type_safety_table` 直接给 `apply` 两个有可空列的扫描输入和一条等式。检查新树两侧的 Filter，避免由最终胜出的物理计划倒推是否提出过候选。应首先看到 Inner 分支的失败。现在补回下面一行。

```diff
-        JoinKind::Inner => (false, false),
+        JoinKind::Inner => (true, true),
```

为什么两侧都能加？普通等号有一个操作数为 NULL 就得不到 TRUE。内连接只输出为 TRUE 的行对，预先去掉空键不会改变任何成功行对的重数。左连接却必须保留左侧 NULL 并补空右列，不能套用这个推理。本规则对外连接两侧都保持原样。也不要推广到空值安全的比较。

## 第二步，读完整条规则

保留原实现的四个环节。下面是定位用的节选。

```rust
let (derive_left, derive_right) = safe_sides(join.join_type);
if !derive_left && !derive_right {
    return Ok(RewriteResult::Unchanged);
}
```

1. `pattern` 匹配 `OpKind::Join`，`matches` 本身返回 true。`apply` 再确认 `LogicalJoin` 和两个子节点，不能在模式命中时直接改树。
2. [join_equi_keys_opt](../../../../../novarocks/sql/planner/src/optimizer/rewrite/rules/utils.rs) 检查完整 ON 条件能否安全共享，再按输入列身份找等值键。先过滤可能让原来会报错的表达式不再求值。遇到这类条件不能只看后面还有一个等号。
3. `eligible_not_null` 筛出可空的直接列引用，按列 ID 去重并排除已有保证。`wrap_not_null` 为需要的两端加过滤。保留原 Join 条件和需求列，返回新树。

```rust
let result = OptExpr {
    op: Operator::LogicalJoin(join),
    children: vec![new_left, new_right],
    required_output_columns,
};
Ok(RewriteResult::Changed(result))
```

4. [执行顺序](../../../../../novarocks/sql/planner/src/optimizer/rewrite/registry.rs)在 `PredicatePushdownPostJoin` 组里先取常规下推规则，再追加 `rules.push(Box::new(rules::derive_join_not_null::DeriveJoinNotNullPredicate))`。[规则名清单](../../../../../novarocks/sql/planner/src/optimizer/rewrite/rules/mod.rs)另有同名登记。只改清单不能改变执行顺序，也不要重复追加已安装的规则。

连接顺序的枚举没有规则名，不能用禁用名单关闭。对照固定顺序时设置 [`join_reordering_strategy`](../../user-guide/configuration/session-usage.md#join_reordering_strategy)`='NONE'`。

```bash
git diff -- novarocks/sql/planner/src/optimizer/rewrite/rules/derive_join_not_null.rs
cargo --config 'profile.dev.package.novarocks-sql.opt-level=0' test --locked -p novarocks-sql --lib derive_join_not_null::tests::
```

确认上述文件已无差异。复核连接类型表、不可空列、重复应用和带潜在行错的 ON 条件。这里的 `Changed` 代表逻辑树已被改写。其他规则或物理降级仍可能合并过滤。

## 第三步，对比三个会话状态

使用还原版 1 FE + 3 BE，在[独占 Schema](../../user-guide/performance/README.md#共用实验条件)里用同一个能传递会话头的连接操作。初始禁用名单应为空。

```sql
CREATE TABLE sales (k INTEGER,v INTEGER);
CREATE TABLE sales_copy (k INTEGER,v INTEGER);
INSERT INTO sales VALUES (1,10),(2,20),(2,21),(3,30),(NULL,40);
INSERT INTO sales_copy VALUES (1,100),(2,200),(2,201),(4,400),(NULL,500);
SHOW SESSION LIKE 'novarocks_disable_optimizer_rules';
```

下面四句算一组。先执行一次，记下输出列、全部行和两份分布式计划。

```sql
SELECT l.k,l.v,r.v FROM sales l JOIN sales_copy r ON l.k=r.k
ORDER BY l.k NULLS LAST,l.v,r.v;
EXPLAIN (TYPE DISTRIBUTED) SELECT l.k,l.v,r.v FROM sales l JOIN sales_copy r ON l.k=r.k
ORDER BY l.k NULLS LAST,l.v,r.v;
SELECT l.k,l.v,r.v FROM sales l LEFT JOIN sales_copy r ON l.k=r.k
ORDER BY l.k NULLS LAST,l.v,r.v;
EXPLAIN (TYPE DISTRIBUTED) SELECT l.k,l.v,r.v FROM sales l LEFT JOIN sales_copy r ON l.k=r.k
ORDER BY l.k NULLS LAST,l.v,r.v;
```

只禁用这一条规则，核对当前值，原样重跑四句。

```sql
SET SESSION novarocks_disable_optimizer_rules='DeriveJoinNotNullPredicate';
SHOW SESSION LIKE 'novarocks_disable_optimizer_rules';
```

重置，确认名单重新为空，再跑同一组。

```sql
RESET SESSION novarocks_disable_optimizer_rules;
SHOW SESSION LIKE 'novarocks_disable_optimizer_rules';
```

| 语句 | 默认 | 禁用 | 重置 |
| --- | --- | --- | --- |
| INNER | l.k、r.k 的扫描各有一个 IS NOT NULL | 两处都消失 | 两处恢复 |
| LEFT OUTER | 无这两项 | 仍无 | 仍无 |

本轮都是广播哈希连接。用 `predicates:` 定位扫描过滤，按左右列名核对，忽略动态编号。若新版本计划相同，回到第一步的规则测试，再检查是否已有空值保证或其他规则产生了等价条件。

三轮原查询都应返回 `k, v, v` 三个 INTEGER 列。两个 v 同名，逐列按位置读取。内连接五行，键 1 为 `(1,10,100)`，键 2 为 20、21 和 200、201 的四种组合。左连接七行，另有 `(3,30,NULL)` 和 `(NULL,40,NULL)`。若出现 `(NULL,40,500)`，说明 NULL 被错误匹配。若少掉最后一行，检查保留侧过滤。实际执行证明分布式路径能消费计划，无法从这次形状差异判断提速。

```sql
DROP TABLE sales_copy;
DROP TABLE sales;
```

会话值未还原时关闭练习连接。回到副本确认没有遗留产品改动。面向用户的过滤语义保持不变，修改诊断示例时同时复核[按节点读计划](../../user-guide/performance/walkthrough.md)。
