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

# NovaRocks 概览

[手册首页](../../../README.md) · [用户手册](../README.md) · [开发者手册](../../developer-guide/README.md)

NovaRocks 是一个用 Rust 实现的分析型 SQL 引擎。数据可以保存在共享对象存储中，NovaRocks 负责生成执行计划、并行读取数据并返回结果。增减计算节点时，数据文件仍由外部存储管理。

项目仍处于实验阶段，适合在本地试用 SQL、验证 Iceberg 读写和研究分布式查询行为。当前可用的功能会随版本变化。

## 这份手册适用于哪个版本

主线手册随源码更新。升级前，在**实际运行服务的安装目录**执行 `./bin/novarocks --build-info`，分别记录 FE 和各 BE 的 `version`、`node_version`、`source_commit`。从源码试用时可沿用[第一次构建](../getting-started/README.md)的命令。

- `source_commit` 已知时，在仓库切到该提交查看同版手册。当前目录的 `git rev-parse HEAD` 只说明检出的源码，无法识别另一个目录里的程序。
- 如果提交为 `null`，向安装包提供方核实对应源码和发布说明。节点版本一致可以用于核对集群成员，不能据此推定某项改动已发布。主线能运行的例子，仍要在目标版本验证。
- 迁移页和性能案例有时记录某次观察。先核对它写明的提交、连接方式和数据条件。例如普通升序分页曾将空值排在最前，当前[相同输入的前两行](../migration/results.md#先确定哪几行会入选)已改变。需要稳定顺序时明确指定空值位置和并列行的次序。

查功能时把**可用条件**和**验证范围**分开看。公开签名只能回答有哪些参数，具体 SQL 还受表版本、身份和读写路径影响。配置被拒绝、接受但无执行效果和满足条件后生效也需要分开判断，参见[两个名字相近的并行度设置](../configuration/lookup.md#taskconcurrency-和-task_concurrency)。某个组合尚未验证时，先在隔离环境中核实，不据此断言支持或缺失。

## 产品功能全景与支持范围

从要完成的操作开始。比如要把一张 V2 订单表上的每日更新迁过来，先看数据源能否写，再看 UPDATE 的表版本要求和目标表上的策略。即使写入成功，还要以报表账号试读下一个增量窗口。

| 领域 | 可以从哪里开始 | 什么条件会改变判断 |
|---|---|---|
| SQL 查询与写入 | [分组、连接与窗口](../sql-statements/select.md)、[表函数](../functions/table.md)、[按键合并](../sql-statements/merge-into.md) | 有条件支持。V2 主分支支持追加、删除、UPDATE 和 MERGE。使用 V3 前先确认其他读者也能打开新文件 |
| 数据湖接入 | [接入第一张 Iceberg 表](../getting-started/first-iceberg-table.md)、[按存储选择配置](../storage/README.md) | Iceberg REST 可写，HMS 路径只读。能列出表名不保证能读数据，须在实际参与的计算节点核对存储访问 |
| 数据管理 | [历史、分支与标签](../connectors/iceberg/branches-and-tags.md)、[维护](../connectors/iceberg/maintenance.md)、[增量读取](../connectors/iceberg/table-changes.md) | 看快照祖先关系、文件是否保留及变更类型。当前表可读不保证先前窗口还能续读 |
| 物化视图 | [定义](../sql-statements/create-materialized-view.md)、[刷新和透明改写](../connectors/iceberg/mv-practice.md) | 创建、刷新、点名读、查询被改写分别验证。来源变化、权限和查询范围都可能影响命中 |
| 客户端 | [CLI、JDBC 与 HTTP](../clients/README.md)、[Python DB-API](../clients/python.md) | 逐个验证所用驱动的预编译、时间精度、分页与取消。协议连通无法证明 BI 工具能读取所需元数据 |
| 安全 | [身份和 TLS](../security/README.md)、[文件授权](../security/access.md) | 同一查询可能只显示部分行。核对[过滤下的 DELETE 和 TRUNCATE](../sql-statements/delete.md#按两种身份核对三笔订单)时需要另一个有完整视野的身份 |
| 资源管理 | [默认队列与文件资源组](../administration/resources.md#为什么请求进了这个组) | 先核对首条命中的选择器，再查并发和队列。按估计值选组并不施加 CPU 或扫描配额 |
| 运维 | [独立进程部署](../deployment/README.md)、[查询详情](../administration/queries.md)、[切流与回退](../deployment/cutover.md) | 回环环境可练习流程。跨机地址、证书、权限、负载和回退必须在目标环境另验 |

### 从一个名字查到能否使用

下表的状态限于所列声明。再沿右侧正文判断本次操作能否使用，迁移前另查[两端使用条件](../migration/compatibility.md)。

| 对象 | 当前声明 | 对读者的影响 |
|---|---|---|
| 函数 | <!-- ref:function (json, jsonpath) / (varchar(x), jsonpath) -->`json_extract_scalar` 已安装 | [两个重载](../functions/json.md#json_extract_scalar)均取标量文本。不要由此推断 `json_extract` 也可用 |
| 部署文件 | <!-- ref:config config.properties -->`task.concurrency` supported | [决定角色的计算宽度请求](../configuration/lookup.md#taskconcurrency-和-task_concurrency) |
| 系统会话 | <!-- ref:session 系统 -->`task_concurrency` 生效 | [显式覆盖计算宽度请求](../configuration/lookup.md#taskconcurrency-和-task_concurrency) |
| 普通表属性 | <!-- ref:table 公开 -->`sorted_by` 公开 | [按键排列文件内的行](../connectors/iceberg/table-properties.md#sorted_by)，查询次序由 ORDER BY 指定 |

## 一条查询如何读取数据

假设已有一张 Iceberg 订单表 `lake.sales.orders`，包含地区 `region` 和金额 `amount`。下面的查询计算每个地区的销售额。表名和列名用于说明过程，安装程序不会自动创建这张表。

```sql
SELECT region, sum(amount) AS revenue
FROM lake.sales.orders
GROUP BY region
ORDER BY region
```

表名的三部分依次为 Catalog、Schema 和表。`lake` 决定使用哪份连接配置，`sales` 是该 Catalog 下的命名空间，`orders` 是要读取的表。

| 步骤 | 谁在工作 | 对这条查询做什么 |
|---|---|---|
| 1. 提交 SQL | 客户端 | Trino CLI、JDBC 或 HTTP 客户端把 SQL 发往协调节点的主 HTTP 接口。 |
| 2. 制定计划 | 协调节点（FE，`coordinator`） | 解析 SQL，通过本机的 `lake` 配置查找表和列，确定需要读取的数据，生成扫描、聚合和排序计划。 |
| 3. 选择节点 | 协调节点 | 核对计算节点的版本、进程身份和 Catalog 信息，将任务交给可以执行相应片段的节点。 |
| 4. 处理数据 | 计算节点（BE，`worker`） | 使用各自的配置和凭据读取文件，按计划执行计算。不同节点可交换中间结果，让同一地区的金额合并。 |
| 5. 获取结果 | 客户端与协调节点 | 客户端从 FE 读取结果页，继续请求后续页，直到查询结束。 |

例如，两份文件中分别有一笔 Asia 订单，金额为 100 和 300。另一笔 Europe 订单的金额为 200。最终结果是 Asia 400、Europe 200。实际参与扫描的节点数、每个节点读取的文件以及聚合方式由执行计划和运行时调度决定。

## 一个进程与多个进程

| 使用场景 | 启动方式 | 注意事项 |
|---|---|---|
| 本机试用 | `all-in-one` 在同一进程里启动一个 FE 和一个 BE | 两个角色仍各用一份配置。只适用于本地测试。 |
| 分布式部署 | 一个独立 FE 和一个或多个独立 BE | 每个实例有独立的节点身份和数据目录。节点可分布在多台主机上。 |

BE 通过 `discovery.uri` 向 FE 公告自己的控制地址，FE 再核实该进程的身份和能力。新增 BE 后，用[节点清单](../administration/cluster.md#发现与管理-worker)检查它是否已具备接收新任务的资格。

## 为什么能连接却读不到表

可以按顺序缩小问题范围。

1. **客户端能否访问 FE？** 用 `SELECT 1` 检查 SQL 入口和最小查询。它不读取 `orders` 的文件。
2. **预期的 BE 是否都能工作？** FE 就绪且有一个合格的 BE 时，`/cluster-readyz` 就可以返回成功。若部署了三个 BE，仍需[逐个核对节点](../administration/cluster.md#验证集群)。
3. **各角色能否找到 `lake`？** FE 和参与该查询的 BE 分别安装 [Catalog 配置](../configuration/catalogs.md)。先核对名字、定义及元数据服务地址。
4. **能否读取文件？** 能列出表名只说明元数据可见。检查执行查询的 BE 能否访问对象存储，尤其要核对容器内地址和该角色使用的凭据。

当前可使用 Iceberg。具体操作受表版本、Catalog 类型和存储配置约束。[Paimon](../connectors/paimon.md) 保留配置入口，目录浏览和读取暂停。StarRocks Connector 已退出当前服务的可用数据源。

[第一次运行](../README.md#第一次运行) · [部署集群](../README.md#部署集群) · [查 SQL 和配置](../README.md#查-sql-和配置)

## 接下来选择哪条路径

- 只想验证查询语义时，用[无外部表的 SQL 练习](../sql-statements/README.md)和[函数分类](../functions/README.md)。常量查询可以核实表达式和结果传递。
- 要决定怎样访问已有表，先选[数据源](../connectors/README.md)，再检查[存储](../storage/README.md)、[表格式版本](../connectors/iceberg/README.md)和[权限](../security/README.md)。需要写 Iceberg 时确认使用可写 REST Catalog。
- 计划将现有服务切过来，先按[迁移检查](../migration/README.md)对齐结果，再验证[独立进程部署](../deployment/README.md)和[故障定位](../administration/troubleshooting.md)。
