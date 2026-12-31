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

# 从配置预检到 Iceberg 表切换

[差异索引](compatibility.md) · [上线和回退检查](../deployment/cutover.md) · [存储访问](../storage/verify.md) · [提交核验](../connectors/iceberg/lake-publication.md)

## A6 分两次切换 OAuth2 流量

先按 [A1 到 A3](governance.md) 验证直连，再接入可信代理和 [Trino Gateway 23](../administration/disposable-frontend.md)。蓝绿各一套独立密钥的集群，`proxyTo` 用不同主机或端口。监控账号须能执行查询、查看他人查询并读取所需的 `system.runtime.queries` 列。使用 JDBC 监控并设置 `monitor.checkInactiveBackends=true`。

限制直连，边缘清理客户端转发头并重建公开 HTTPS 来源。FE 上设置 `http-server.process-forwarded=ACCEPT`。保持全部挑战头的顺序、Cookie、方法、正文和跳转。下列片段用于网关。握手路由默认关闭。核对 PostgreSQL 的 V5 迁移，实际登录和仅轮询续期都应能查到 `oauth2_routing` 关联。默认保留期 20 分钟须覆盖 FE 的挑战期限（默认 15 分钟），与驱动默认等待两分钟分开。

```yaml
serverConfig:
  http-server.process-forwarded: true
  http-server.log.enabled: false
routing:
  forwardedHeadersEnabled: true
  oauth2RoutingEnabled: true
dataStore:
  oauth2RoutingRetention: 20m
```

1. **首次 SQL 重发前切流。** 蓝绿均保持活动。让完整登录的发起、回调、轮询和清理仍回蓝。驱动拿到结果后，把下一次普通提交切到绿。私有会话在绿端可能需要重新登录。核对两端登记和[实际写入](lake.md)，获准写入只能生效一次。
2. **已有查询 ID 后切流。** 监控先观察到另一个账号的活动查询。只把新连接送到绿，旧查询按原链接留在蓝端翻页、心跳或取消。用有效的新样本确认排空，再核对原进程退出。失联或权限不足时停止下线，不能把缺失样本当作零。
3. **回切。** 先恢复蓝端接收新请求，保留绿端已受理的查询，再按同样顺序排空。不要提前停用仍有登录的后端。关联失效时重新登录，写入结果未知时先对账。

## A7 网页和客户端共用域名

[网页登录](governance.md)没有客户端轮询关联。将网页、驱动和目标查询固定在同一 FE。公开 `/` 由边缘以 303 跳到 `/ui/`。在 IdP 同时登记以下地址。

| 用途 | 公开地址 |
|---|---|
| 网页回调 | `https://sql.example.com/oauth2/callback` |
| 带前缀的客户端回调 | `https://sql.example.com/lake/oauth2/callback` |
| 退出后返回 | `https://sql.example.com/ui/logout/logout.html` |

客户端从 `/v1/statement` 开始，边缘只对客户端链路提供 `X-Forwarded-Prefix: /lake`，后续带前缀的握手进入 Gateway 前仅剥离一次。核对 nonce 的发送和清理路径。484 使用根回调路径，NovaRocks 使用本次公开回调路径。无法分别处理时先调整部署，勿扩大网页 Cookie 路径。

网页回调成功应以 303 回到 `/ui/`，客户端应见 200 结果页。用可终止的测试查询触发网页续期，确认 307 后按原地址、查询串和正文重发 PUT，重发前查询仍运行，成功后只终止一次。验菜单退出与重访。若出现重登循环或路由错误，恢复原边缘规则及后端，重新核对两条路径。

## 先过部署与连接检查

[Trino 484](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/properties-task.md) 用 `task.concurrency` 配置本地并行度，对应会话属性为 `task_concurrency`。在 NovaRocks 的独立配置副本里把 `task.concurrency=4` 加入 FE 或 BE 的 `config.properties`，按[角色预检](../configuration/roles.md#验证角色配置)核对生效角色。要一致请求四路计算，请在两端都设置。不要在运行目录直接复制整份源配置。

在**新的 CLI 连接**顺序执行，保证后续请求继承会话。

```sql
SHOW SESSION LIKE 'task_concurrency';
SET SESSION task_concurrency = 4;
SHOW SESSION LIKE 'task_concurrency';
RESET SESSION task_concurrency;
SHOW SESSION LIKE 'task_concurrency';
```

第二次 SHOW 的值是 4，表示当前会话已请求四路计算。第三次回到连接初值。单独 SET 为 3 会得到 `INVALID_SESSION_PROPERTY`。需要调节执行时，另按[并行度实验](../performance/comparisons.md#其他变量怎样隔离)验证目标选项，不能按数字直接映射。

由应用连接同一 FE 核查有效身份、Catalog、Schema 和时区。检查连接池是否重放不受支持的 SET，命令是否有计数，驱动能否区分 NULL、空字符串和零行。从[客户端复核](../clients/pages.md)开始，确认末页错误和取消都能被应用处理。

## 写入前的停止条件

1. 源端 [Iceberg Connector](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/connector/iceberg.md) 可使用 HMS。若目标也指向 HMS，只做只读核对。需要写入时另行准备可写 REST Catalog，核实它管理的对象和存储位置。切换一个地址不会自动迁移原表。
2. 核对 FE 和每一个 BE 的[本地 Catalog 与凭据](../configuration/catalogs.md)，分别验证访问目录、读文件、写文件与提交。不能把原有服务身份权限、SQL 用户权限和内部共享材料混用。若授权范围不等价，停止切流。
3. 以下测试仅用新建的独占 Schema。用 [CREATE SCHEMA](../sql-statements/create-schema.md) 准备，全文替换 `demo_shop`。初始列表必须为空。不要为绕过冲突使用 IF NOT EXISTS，也不要拿共享表试验。

若旧作业要求 V3，先查[带数据表升级](../connectors/iceberg/format-versions.md#版本升级)的前置条件。升级不可逆，不能用回读旧快照代替降级。迁移脚本里的[表改名与条件改列](../sql-statements/alter-table.md#选择动作)、[清除普通表注释](../sql-statements/comment-on.md)和带 WHERE 的整理也要逐项检查，未经授权不得放宽操作范围。

## 先复制定义，再复制行

[Trino 484 的 LIKE](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/create-table.md) 默认排除属性，可要求包含属性。目标要求 LIKE 单独作为表元素。下面先写一张两行的 V3 演练表。

```sql
SHOW TABLES FROM lake.demo_shop;
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER) WITH (format_version = 3);
INSERT INTO lake.demo_shop.sales VALUES (1,100),(2,NULL);
```

此时若分别尝试 `CREATE TABLE lake.demo_shop.sales_copy (LIKE lake.demo_shop.sales INCLUDING PROPERTIES)` 和 `CREATE TABLE lake.demo_shop.sales_copy (LIKE lake.demo_shop.sales, extra INTEGER)`，两条均应报 `NOT_SUPPORTED`。先查列表确认只有 sales。需要复制的属性逐项决定，尤其不能把目标位置设到原表数据目录。

```sql
SHOW TABLES FROM lake.demo_shop;
CREATE TABLE lake.demo_shop.sales_copy
    (LIKE lake.demo_shop.sales EXCLUDING PROPERTIES) WITH (format_version=3);
SHOW CREATE TABLE lake.demo_shop.sales_copy;
SELECT count(*) FROM lake.demo_shop.sales_copy;
```

核对两个 INTEGER 列、目标 `format_version = 3`、独立位置和初始行数 0。仅用 [LIKE](../sql-statements/create-table.md) 不会搬运数据。显式指定列顺序，验证一次写入。

```sql
INSERT INTO lake.demo_shop.sales_copy SELECT id,amount FROM lake.demo_shop.sales;
SELECT id,amount FROM lake.demo_shop.sales_copy ORDER BY id;
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
SELECT count(*) FROM lake.demo_shop."sales_copy$snapshots";
```

本例 INSERT 计数为 2，两张表均按顺序得到 `(1,100)`、`(2,NULL)`，目标新表在本次写入后有一个快照。已有表快照数还受其他提交和维护影响，不能依靠总数识别某次写入。若还需 UPDATE、DELETE 或 MERGE，继续按[行级变更](../connectors/iceberg/dml.md)验证版本与匹配条件。

## 切换、停止和恢复

有增量下游时，用自己的作业身份验证[写入后还能续读吗](lake.md#写入后还能续读吗)。基表成功变更而下游无法读取时，暂停依赖这段窗口的切换，保留下游原位点，勿重放已确认的写入。详见[订单更新与进度恢复](../connectors/iceberg/order-updates.md)。

- 正式迁移另行确定源快照、写入边界和唯一写入方，记录最后成功批次、目标表身份与快照、计数、校验结果和依赖的视图。小样本验证不能证明存量数据已同步。
- 切换前停止旧写入并核对增量。读端核对金额、重复行、空值、时区、权限和典型查询，再按已验证的应用配置切流。分步建表和插入没有原子替换保证。
- 客户端超时或收到取消响应时先停重试，按[原提交证据](../connectors/iceberg/lake-publication.md#不确定提交)对账。新端已有成功写入时先处理数据差异，再决定能否回到原端。结果未知时保留两边对象。

以下仅清理上面完成且已对账的演练对象。最后一个列表应为空。再按[删除 Schema](../sql-statements/drop-schema.md)撤销独占命名空间。

```sql
DROP TABLE lake.demo_shop.sales_copy;
DROP TABLE lake.demo_shop.sales;
SHOW TABLES FROM lake.demo_shop;
```
