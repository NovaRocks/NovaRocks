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

# 按请求验证身份与权限

[身份与安全](README.md) · [通信验证](cluster-tls.md) · [外部访问验证](../storage/verify.md) · [多用户授权与排队](../administration/multi-user.md)

## 谁能提出请求

| 入口 | 请求者和凭据 | 在哪里核验 |
|---|---|---|
| FE `/v1/statement`、后续页、查询操作 | 客户端按主监听认证，后续请求保留相同身份 | 核对用户、组和所属查询 ID。能读节点指标不能证明能提交语句 |
| FE `/novarocks/v1/workers` 和各角色 `/metrics` | 本角色认证或固定管理用户 | 分别向 FE 和各 BE 主监听发请求。只能看到该入口提供的范围 |
| BE 向 FE 公告 | BE 使用部署材料签发内部 JWT | 查看 BE 公告日志和 FE 成员记录。不要手工复制令牌 |
| FE 调用 BE、BE 间传送 | 节点通过部署 JWT 认证。TLS 模式还验证目标服务 | Control 核实进程，Data 传输任务和数据。按[通信验证](cluster-tls.md)检查两个端口 |
| Iceberg 元数据和数据文件 | 发起访问的进程使用本角色 Catalog 和存储凭据 | 先看定义，再读实际列。按[从列目录到读写文件](../storage/verify.md)逐步确定失败请求 |

## 同一用户的两种结果

仅在隔离的[本机四进程部署](../deployment/README.md#扩至三个-be)做以下对照。保持 FE 和 BE2 的默认自报配置。在 BE1 的 `config.properties` 中单独设置 `management.user=monitor`。它允许可达该 HTTP 入口的请求以固定用户读取管理数据，不能据此把入口开放给外部。按[用户和组示例](README.md#选择客户端入口)只在 FE 配置组文件，内容为 `analysts:alice,bob`。重启有改动的角色。

```bash
FE=http://127.0.0.1:18040
for endpoint in "$FE/metrics" "$FE/novarocks/v1/workers" \
    http://127.0.0.1:18041/metrics http://127.0.0.1:18042/metrics; do
  curl -sS -o /dev/null -w '%{http_code}\n' "$endpoint"
  curl -sS -o /dev/null -w '%{http_code}\n' -H 'X-Trino-User: alice' "$endpoint"
done
```

| 连接 | 未指定用户 | 指定 alice | 如何解释 |
|---|---:|---:|---|
| FE 指标、成员，BE2 指标 | 401 | 200 | 默认需要身份，alice 可以读取 |
| BE1 指标 | 200 | 403 | 固定管理身份是 monitor，显式请求的 alice 与之不一致 |

`management.user.https-enabled=true` 让该固定身份也用于 HTTPS 管理请求。它不会让调用者以该用户执行 SQL。用 [CLI](../clients/cli.md) 分别指定 `--user alice` 和 `--user monitor`，连接 FE 执行同一条查询。

```sql
SELECT current_user, current_groups();
```

在上述组文件下，第一份结果是 alice 和只含 analysts 的数组，另一份是 monitor 和空数组。FE 不启用固定管理身份时，对 `/v1/statement` 做不带身份的 HEAD 得到 401，带 alice 得到 200。组文件修改后，等读取间隔过去再发起新语句。实验结束移除临时管理和组设置，恢复改动前的角色配置再重启，重新检查未指定身份的管理请求。

## 部署两层规则

在每个角色的配置目录创建 `access-control.properties`。以下是使用系统规则的最小插件文件。也可以在 [config.properties](../configuration/http-keys.md#系统授权) 列出多个文件。每层都须放行，清单逐层缩小。

```properties
access-control.name=file
security.config-file=/etc/novarocks/system.json
security.refresh-period=1m
```

要对一个 Iceberg 目录再加限制，在各角色同名的 [catalog 文件](../configuration/connector-keys.md#icebergsecurity) 中加入以下声明。实例 JSON 只部署到 FE。BE 仍需要自己的系统规则和存储凭据。

```properties
iceberg.security=FILE
security.config-file=/etc/novarocks/lake.json
security.refresh-period=1m
```

Hive 目录用 [`hive.security`](../configuration/connector-keys.md#hivesecurity) 选择模式。所有模式都受系统规则约束，当前 Hive 连接器只提供读取能力。

| 模式 | 目录层的行为 |
| --- | --- |
| `allow-all`（默认） | 允许连接器支持的操作 |
| `system` | 由系统规则决定，不添加目录限制 |
| `read-only` | 允许读取，拒绝执行过程 |
| `file` | 按文件规则的顺序匹配用户、组、对象和操作 |

文件模式下，在各角色的 Hive 目录文件中设置 `hive.security=file` 和 `security.config-file`。可以同时设置 `security.json-pointer` 与 `security.refresh-period`。只有 FE 读取目录规则。文件里的用户和组来自当前 SQL 请求，与访问 HMS 的服务账号分开。

例如，用户通过 Iceberg 目录访问指向 Hive 的订单表。来源允许列举这张表，目标只允许读取日期列。用户从来源查列清单时仍看到来源名，日期是第 1 列。直接选择金额、用金额做过滤或通过重定向选择金额都会被拒绝。系统和目录提供的行过滤同时生效。同一列配置两个掩码会使查询失败。

预览只核静态配置。角色在监听前完成初装，HTTP(S) 要求最终状态 200。HTTPS 使用系统信任根。缺失、非法或不可达的规则会阻止启动。可用 `security.json-pointer` 选取嵌套对象。省略刷新周期时，变更需要重启。配置周期后，到期的下一次检查触发读取，同一实例的并发请求共享这次读取。失败会报告来源故障，后续请求可重试，不会沿用过期权限或返回空清单。

每次检查和每批过滤使用一个版本。同一句的下次检查可能看到新规则，各角色也可能先后生效。规则内容刷新不改变目录版本。已获准的执行继续，已发出的续页可照常使用。重新执行预备语句时重新检查。

### 查询和管理权限

默认策略拒绝冒充。允许代他人执行时，分别核对主体设置用户名、映射用户到原用户、原用户到有效用户的权限。查询归属和组取有效用户。POST 先检查身份，首次领取时检查 EXECUTE，拒绝也会留下查询历史。查看他人详情和清单需要 VIEW，按 ID 取消需要 KILL。SQL 调用 `kill_query` 还须能执行本句和调用过程。需要监视其他用户查询的网关账号应获 VIEW。冒充规则的 `new_user` 引用 `original_user` 的捕获组时只能写 `$1` 这样的编号，主体规则的 `principal_to_user` 还可以写 `${name}`。

系统文件中省略 `queries` 默认允许查询操作，省略 `system_information` 默认拒绝管理读。以下是这两段的示例，监控用户可读管理数据及他人查询，alice 可执行自己的语句。固定管理身份同样需要 read。[远程下线 worker](../administration/lifecycle.md#平滑下线一台-worker) 需要这台 worker 的规则文件授予 `write`，它与 `read` 互不包含。规则按首条匹配生效，同一用户两种都要用时写成 `"allow":["read","write"]`。系统 read-only 会拒绝管理读和下线请求，公开探针和节点公告沿用各自通道。

```json
{
  "queries": [
    {"user":"monitor","allow":["view"]},
    {"user":"alice","allow":["execute"]}
  ],
  "system_information": [{"user":"monitor","allow":["read"]}]
}
```

## 谁可以改会话、查看或终止查询

以下练习只用隔离的测试服务。先保存原规则。可用两个身份连接 FE，让 alice 试着关闭动态过滤，bob 查阅她的诊断信息。系统规则里的 `queries` 决定查询操作，属性授权决定某次设置能否生效，能执行语句的账号不一定能改属性。

### 系统规则和目录规则

在[系统规则文件](#部署两层规则)中使用以下四段。这里只有 monitor 获得管理读权限，可用于检查计算节点。这个 JSON 可以单独用于没有业务数据的本机练习。**没有列出的表、目录等规则可能默认放行**。如果已有数据或其他身份，保留原来的对象限制，在隔离副本中按键合并，先审查管理、账号及服务所需权限。只在这一组试验中替换原 `queries`，不要放入重复键。

<!-- example:session-permissions -->
```json
{
  "queries": [
    {"user":"bob","queryOwner":"alice","allow":["view"]},
    {"user":"alice|bob","allow":["execute"]}
  ],
  "system_information": [{"user":"monitor","allow":["read"]}],
  "system_session_properties": [
    {"user":"bob","property":"enable_dynamic_filtering"},
    {"user":"alice|bob","property":"enable_dynamic_filtering","allow":true}
  ],
  "catalog_session_properties": [
    {"user":"alice","catalog":"lake","property":"incremental_refresh_enabled","allow":true}
  ]
}
```

如果已部署 `lake` 且启用 Iceberg 的 `FILE` 授权，把下面这段合入该实例的规则文件。只验证系统属性和查询操作时不需要部署湖表。

<!-- example:catalog-session-permissions -->
```json
{
  "session_properties": [
    {"user":"alice|bob","property":"incremental_refresh_enabled","allow":true}
  ]
}
```

| 设置 | 系统文件检查 | 实例文件检查 | 按上例执行 |
|---|---|---|---|
| `enable_dynamic_filtering` | `system_session_properties` | 无 | alice 允许。bob 命中第一条，省略布尔值 `allow` 等同于 `false`，不会继续找第二条 |
| `lake.incremental_refresh_enabled` | `catalog_session_properties`，分别匹配目录名和属性名 | `session_properties`，只写属性短名 | alice 两层均允许，bob 在系统层没有匹配，即使实例允许仍被拒 |

三类**属性**数组的规则相同。省略整段时该层放行，写 `[]` 拒绝全部，写了非空数组就按顺序使用第一条匹配规则，无匹配则拒绝。属性名区分大小写。还要通过[属性自身的值和支持范围检查](../configuration/session-usage.md)。设置目录属性还要求目录至少可读。另行核对[行过滤和列掩码](#行过滤与列掩码)及[表和函数权限](#普通视图的受托权限)。

### 逐次检查请求

等角色重新加载后，让 alice 和 bob 分别在新连接中试下列语句。每一项独立执行，遇到预期拒绝也要继续测试后续请求。检查 HTTP 时使用[语句协议](../clients/http.md)，沿 `nextUri` 读完各页，并检查响应头和终页错误。

```sql
SET SESSION enable_dynamic_filtering = false;
RESET SESSION enable_dynamic_filtering;
WITH SESSION enable_dynamic_filtering = false SELECT 1;
```

| 操作 | alice | bob |
|---|---|---|
| SET | 成功，响应包含 `X-Trino-Set-Session` | `PERMISSION_DENIED`，不返回设置效果 |
| RESET，单独请求且不携带被禁值 | `X-Trino-Clear-Session` | 也能清除已知属性。清除无需取得设置许可 |
| WITH SESSION | 本句返回 1 | `PERMISSION_DENIED` |
| 给单独的 `SELECT 1` 加 `X-Trino-Session: enable_dynamic_filtering=false` | 返回 1 | `PERMISSION_DENIED` |

启用上面两层后，再把属性名换成 `lake.incremental_refresh_enabled` 做相同对照。要定位是哪层拒绝，在隔离副本上一次只改一处。例如把实例的 `session_properties` 改为空数组，alice 的目录设置也会失败，系统属性仍能设置。若只删掉这个键，系统层仍会拒绝 bob。若把第一段里 alice 的 `allow` 改成 `false`，两人的系统属性设置都会失败。更新后确认读到了新规则，再比对同一条 SQL。

### 通过原查询 ID 验证查询权限

`queries` 省略时允许查询操作，空数组拒绝执行。匹配的是请求者身份和可选的目标查询所有者 `queryOwner`，命中即检查该行的权限数组，各行不会叠加。提交语句的 EXECUTE 检查没有目标所有者。**同一条规则中不能同时写 `queryOwner` 和 EXECUTE**。例如把上例第一行改成 `"allow":["view","execute"]` 会在解析规则时失败。应在隔离副本启动并检查初次加载结果，配置预检不会验证规则内容。

1. 两人各执行 `SELECT 1` 并记下响应中的 `id`。两人都能执行，趁历史仍保留时用各自身份读取自己的详情。
2. bob 对 alice 的 `/v1/query/{id}` 发 GET，应能看到该条查询。alice 读取 bob 的详情则得到 403。先核实[查询记录仍存在](../administration/queries.md#查询详情与历史)，410 不能证明拒绝。若把通用 EXECUTE 行移到最前，bob 也会失去查看 alice 查询的权限。
3. 在[两个账号的等待练习](../administration/multi-user.md#分开验证查看权取消权和名额释放)中，bob 对 alice 仍在运行的测试查询发 `DELETE /v1/query/{id}`，应因没有 KILL 被拒。用 alice 完成或取消原查询并核对终态。不要用续页地址代替这个管理请求。

结束时清除设置、还原两层规则并核对重新加载。保留原有的表和管理限制，关闭本次连接。

## 核对列和清单

以下均为规则片段。将各段合并进所在层的同一个 JSON 对象，再按业务补齐其他用户和操作。缺段、空数组和无匹配含义不同。表规则取第一个匹配项，正则匹配全名，支持的写法见[配置文件里的正则](../configuration/patterns.md)，具体对象写在宽泛规则前。未知字段和结构错误会导致加载失败。规则中的 SQL 在访问对应对象时分析。

在 lake 实例文件中，以下规则允许 alice 读 sales.orders 的部分列。路径可能含分区值，禁止分区列不会自动禁止 `_file`。`orders$files` 是独立关系，须另外限制文件路径和计数。列只在 WHERE、排序或连接中出现也要检查。星号包括被禁业务列时整句失败。

```json
{
  "tables": [
    {"user":"alice","schema":"sales","table":"orders","privileges":["SELECT"],
     "columns":[{"name":"salary","allow":false},{"name":"_file","allow":false}]},
    {"user":"alice","schema":"sales","table":"orders[$]files","privileges":["SELECT"],
     "columns":[{"name":"file_path","allow":false},{"name":"record_count","allow":false}]}
  ]
}
```

`$entries.data_file` 内的嵌套字段按 data_file 授权。`$partitions` 还要通过展开式所用的 `$files` 列检查。表函数 [table_changes](../connectors/iceberg/table-changes.md) 检查执行权和终点完整输出，外层只取计数也要通过。用它建表、追加或合并时，还要单独检查目标权限。只建定义也检查来源。请限制批次表的读取权限，避免其他用户通过它看到原始值。ANALYZE 需要目标 INSERT 及全部可绑定列的 SELECT，包括可绑定的行谱系列。

清单可披露普通视图和物化视图的原 SQL。能列出对象且能读清单相应列时，即使点名 SHOW CREATE 被拒，仍可能读到定义、存储名称、刷新行数和依赖。普通视图的 `information_schema.views.view_definition` 随可见对象返回，information_schema 不按普通表的列规则拦截。需要隐藏原文时应限制对象可见性，并核对 schema owner 授权。仅设置 Iceberg FILE 无法禁止读取系统表的 `last_refresh_rows` 和依赖数组。以下系统文件的 tables 段限制这些列，并允许 alice 读取其他表。部署时还须核对 catalogs 和实例权限。

```json
{
  "tables": [
    {"user":"alice","catalog":"system","schema":"metadata","table":"materialized_views","privileges":["SELECT"],
     "columns":[{"name":"definition","allow":false},{"name":"storage_catalog","allow":false},
                {"name":"storage_schema","allow":false},{"name":"storage_table","allow":false}]},
    {"user":"alice","catalog":"system","schema":"runtime","table":"materialized_view_states","privileges":["SELECT"],
     "columns":[{"name":"last_refresh_rows","allow":false},{"name":"base_tables","allow":false},
                {"name":"upstream_materialized_views","allow":false}]},
    {"user":"alice","privileges":["SELECT"]}
  ]
}
```

## 行过滤与列掩码

把下面的片段合并到 Iceberg Catalog 的 FILE 规则中。系统级 file 也支持相同字段，可以额外用 `catalog` 限定实例。

```json
{
  "tables": [
    {
      "group": "analysts",
      "schema": "sales",
      "table": "orders",
      "privileges": ["SELECT"],
      "filter": "region = 'east'",
      "columns": [
        {"name": "phone", "mask": "'****'"}
      ]
    }
  ]
}
```

假设 Alice 属于 analysts。订单 1、2、3 的地区分别为 east、west、NULL，电话分别为 1234、5678、9999。Alice 执行 `SELECT id, phone FROM lake.sales.orders` 只得到 `(1, '****')`。用 `WHERE phone = '1234'` 查询得到零行。连接、分组、排序也使用掩码后的值。

### 如何选择规则

- 每层按顺序取第一条匹配的表规则。两层过滤都必须为 TRUE，FALSE 或 NULL 都排除该行。两层给同一列配置掩码会报 `INVALID_COLUMN_MASK`。
- 每个掩码都能引用本行的原始列，其他掩码不会改变它的输入。结果会按原列类型转换。把非空列掩成 NULL 后，`count(列名)` 会跳过这些值。
- 掩码不会授予 SELECT 权。即使查询没有输出某个可读列，其掩码也要通过分析。单个不可读列的掩码不参与分析，重复掩码仍会报错。
- 默认用进入这次引用的身份检查策略所读的列、函数和子查询。若 Alice 无权读取 region，可以在表规则上加 `"filter_environment": {"user": "policy_reader"}`，让具有相应权限的账号检查过滤。列规则上的 `mask_environment` 同理。表达式里的 `current_user` 仍是语句用户。未限定的表名从受保护对象的 Catalog 和 Schema 查找。
- 语法错误和同一身份的递归引用会报 `INVALID_ROW_FILTER` 或 `INVALID_COLUMN_MASK`。顶层聚合、窗口或 GROUPING 不可用。子查询可以使用自己的聚合。类型不匹配、缺列和无权访问保留各自的错误。

### 不同对象和操作的边界

| 操作 | 行为 |
|---|---|
| 读历史快照、普通视图或物化视图 | 每次实际读取的关系单独匹配。视图展开后，定义中的表和视图输出可分别受限 |
| 读元数据 | `orders$files` 和 `orders$partitions` 要分别配置。只限制 orders 仍可由文件计数推断总行数。分区聚合还受文件表输入策略影响 |
| 读系统表 | 按系统表自己的名字匹配。`information_schema` 沿用可发现性检查 |
| 执行 `system.table_changes` | **返回原始变更，包括不可见的行和未掩码的列。** 执行权默认不授予。还要检查终点快照所有输出列和四个事件列的 SELECT 权 |
| INSERT | 按补齐默认值和转换类型后的每一行检查过滤。一行不符合就整句失败。需要目标文件路径等尚不存在的值时报 `NOT_SUPPORTED` |
| DELETE | 只删除符合行过滤和 WHERE 的行。省略 WHERE 仍受过滤限制 |
| 目标有列掩码 | INSERT 和 DELETE 均拒绝，省略被掩码的列也无效 |
| UPDATE、MERGE、表过程和物化视图维护 | 目标有行过滤或列掩码时返回 `NOT_SUPPORTED`。维护物化视图时检查公开视图的策略 |
| TRUNCATE TABLE | **有 DELETE 权即可清空全表，包括不可见的行。** 需要按行限制删除时请勿授予此权限。[按两种身份核对三笔订单](../sql-statements/delete.md#按两种身份核对三笔订单) |
| ANALYZE、SHOW STATS、EXPLAIN | ANALYZE 采集原表。受限 SHOW STATS 展示计划输出的估计，缺失值为 NULL。EXPLAIN 可显示策略表达式 |

## 从订单到区域汇总

沿用[四机部署](../deployment/linux-cluster.md#用外部客户端读取订单)的三条初始订单和同一终端中的 `orders_sql`。表中电话按字符串存储。每次实验都从这份初始数据开始。

| 账号 | 组 | 示例授权 |
|---|---|---|
| `alice` | `analysts` | 订单只读东区，电话显示为 `****`。可以读汇总 |
| `bob` | `auditors` | 可以读全部订单和汇总 |
| `etl` | `loaders` | 拥有示例 schema 和表，可写入、建立和刷新汇总 |
| `scheduler` | `jobs` | 读取源表，读取和更新汇总。生产中固定使用具有完整源访问权的调度账号 |
| `monitor` / `ops` | `observers` / `operators` | 前者管理读，后者管理写，均不授予执行 SQL 的权限 |
| `gateway_monitor` | `routing` | 执行监控 SQL、查看他人查询及读取 `system.runtime.queries`，无需 KILL 或管理写 |

示例中组文件提供成员关系，也可以改用 [LDAP 目录](README.md#从-ldap-取得用户组)。`lake.json` 的首条表规则按 `analysts` 组选择，其他多项权限直接按用户名选择。改组会改变命中的规则，请先核对两层规则的顺序。审查所有可以改写目录定义、上游视图和授权文件的账号。

```bash
orders_sql etl 'CREATE MATERIALIZED VIEW lake.sales.mv_region AS SELECT region, sum(amount) AS total FROM lake.sales.orders GROUP BY region'
orders_sql scheduler 'REFRESH MATERIALIZED VIEW lake.sales.mv_region'
orders_sql bob 'SELECT * FROM lake.sales.mv_region ORDER BY region NULLS LAST'
```

首次汇总应有 `(east,10)`、`(west,20)`、`(NULL,30)`。`alice` 此时只有目标 SELECT，不能刷新。下面的临时授权仅用于隔离实验。在 FE 的 `system.json` 和 `lake.json` 的 `tables` 数组开头分别插入以下两条中的对应一条，保留已有规则。不要把第二条写进系统文件。系统层需要限定 catalog，实例层已由 `lake` 选择。

```json
{"catalog":"lake","user":"alice","schema":"sales","table":"mv_region","privileges":["SELECT","UPDATE"]}
```

```json
{"user":"alice","schema":"sales","table":"mv_region","privileges":["SELECT","UPDATE"]}
```

按[两层规则](#部署两层规则)使改动生效。模板没有设置刷新周期，须预检并重启 FE，重新核对三台 BE。`alice` 已有定义所需的源列 SELECT，仍受订单策略约束。先确认没有其他写入，再逐句核对。

```bash
orders_sql alice 'REFRESH MATERIALIZED VIEW lake.sales.mv_region'
orders_sql etl "INSERT INTO lake.sales.orders VALUES (4,'east',40,'4444')"
orders_sql alice 'REFRESH MATERIALIZED VIEW lake.sales.mv_region'
orders_sql bob 'SELECT * FROM lake.sales.mv_region'
orders_sql bob 'SELECT region, sum(amount) FROM lake.sales.orders GROUP BY region ORDER BY region NULLS LAST'
orders_sql scheduler 'REFRESH MATERIALIZED VIEW lake.sales.mv_region'
orders_sql etl "INSERT INTO lake.sales.orders VALUES (5,'west',50,'5555')"
orders_sql scheduler 'REFRESH MATERIALIZED VIEW lake.sales.mv_region'
orders_sql bob 'SELECT * FROM lake.sales.mv_region ORDER BY region NULLS LAST'
```

1. 首次由 `alice` 刷新，源未变，计数为 0。追加第 4 行后再刷新，实际写出的汇总仅有 `(east,50)`。`bob` 直接读汇总也只有这一组，查基表仍有东区 50、西区 20 和空地区 30。
2. `scheduler` 立即刷新仍返回 0。更换执行账号、组或规则不会自动使发布过期。第 5 行提交后再由它刷新，这张受策略影响的聚合视图重新计算，恢复为东区 50、西区 70 和空地区 30。撤销 `alice` 的临时 UPDATE 并确认生效。
3. 需要恢复完整数据时，使用有完整源权限的账号在同一会话设置 `SET SESSION lake.incremental_refresh_enabled = false` 并刷新，核对新发布与完整基表查询的结果。即使来源未变，关闭增量也会全量重算。尤其要防止[扫描型视图只追加新行](../connectors/iceberg/materialized-views.md#策略如何影响刷新结果)而未补回历史行。必要时先撤读权限，恢复完成后再开放。

公开定义和所有者可以始终不变。排查时分别检查结果表 S 当前发布所引用的计算依据及聚合状态表 T 最新记录的计算依据。`policy_applied` 表示该批内容可能受策略限制，受限发布不得用于透明改写。若 T 已提交而 S 尚未提交，T 不能证明读者已读到新结果。首次授权失败不会改变存储，重建后再次分析失败却可能已经清空结果表。先核实当前定义、两份实际快照和剩余工作，恢复权限后重刷并从公开视图读回，勿手工修改私有表。

### 订单之外还能看到什么

以下各项要分别授权。四机模板没有为业务读者开放全部清单、元数据表和变更函数。在隔离环境临时授予某一项时，核对披露范围后撤销并用独立请求确认。

| 入口 | 订单例中的披露 |
|---|---|
| `information_schema.views.view_definition`、`system.metadata.materialized_views.definition` | 读者能列出相应视图且能读清单时可能看到原 SQL，标准物化视图清单还能显示真实存储名。即使点名 `SHOW CREATE` 被拒也须检查。对象不可列出时没有该行 |
| `system.runtime.materialized_view_states` | 即使撤去 `bob` 对源表的可见性，他若仍能列出汇总、读到这些列，`base_tables` 仍可能列出订单表。`target_uuid`、上游依赖、管理状态、原因和 `last_refresh_rows` 按原值显示，包含 NULL 或空数组。用系统规则限制这些列，检查投影和谓词。只改 Iceberg 规则无法隐藏系统列 |
| `system.runtime.materialized_view_storage_orphans` | 先核实归属再按候选物理对象的可见性过滤。隐藏所属对象不会制造孤儿，候选仍可显示存储名和 UUID。清单可见本身不授权读取或删除 |
| `lake.sales."orders$files"` | 在最初三行且没有删除记录时，额外获准的 `alice` 执行 `SELECT sum(record_count) FROM lake.sales."orders$files"` 仍可看到 3。文件路径、上下界、`$entries` 和 `$manifests` 的历史分区摘要也应单独限制。删除 region 后旧摘要仍可能显示 east |
| `lake.system.table_changes` | 从初始快照之后到第 5 行提交的快照为止，`alice` 直接查 `id > 3` 只见第 4 行和 `****`。若另获函数与完整列权限，原始变更会给出第 4、5 行和 `4444`、`5555` |

核对变更时用真实快照号替换下面的起止值，起点不含、终点包含。每次追加后单独查验对应版本。窗口按终点列投影，历史文件按字段 ID 对齐。窄投影或 `count(*)` 也要求函数 EXECUTE、终点表全部顶层列和 `_change_type`、`_change_version_id`、`_change_timestamp`、`_change_ordinal` 的 SELECT。需要限制原值的用户不应获得此组合。

```sql
SELECT id, phone, _change_version_id
FROM TABLE(lake.system.table_changes('sales', 'orders', BIGINT '101', BIGINT '103'))
ORDER BY id;
```

## 普通视图的受托权限

先核对读者能否读取视图的输出列，再看 [CREATE VIEW](../sql-statements/create-view.md) 指定的模式。直接查询 `SECURITY INVOKER` 时，读者自己还要能读源对象。省略 `SECURITY` 即为 `DEFINER`，由所有者（owner）提供数据。创建时只检查创建者自身能否使用源对象。**所有者能查到数据，其他读者仍可能被拒绝。**

例如 `etl` 创建视图，只返回 `orders` 中 `tenant = CURRENT_USER` 的订单号。`alice` 查询时，过滤条件取 `alice`。她需要视图输出列的 `SELECT`，而 `etl` 需要能把订单号和过滤用的 `tenant` 列提供给别人。这就是受托读取。缺少受托权限会返回 `PERMISSION_DENIED`，不会改用读者的基表权限重试。

下表适用于文件规则下的普通表、视图和 Catalog 函数。第二列是系统文件 `catalogs` 段对源 Catalog 的最低要求。源对象还要通过系统和实例各层的权限及列限制。

| 操作 | Catalog 级别 | 对象权限 |
|---|---|---|
| 自己读表或视图 | `read-only` | `SELECT` 或 `GRANT_SELECT` |
| 受托读表或视图 | `all` | `GRANT_SELECT` |
| 自己调用函数 | `read-only` | `EXECUTE` 或 `GRANT_EXECUTE` |
| 受托调用函数 | `read-only` | `GRANT_EXECUTE` |

`table_changes` 同时涉及函数和目标表。若由所有者向其他读者提供数据，要同时具备函数的 `GRANT_EXECUTE` 和表的 `GRANT_SELECT`，包括完整返回列。视图分析成功后，NovaRocks 先检查视图，再检查函数与目标表。受托检查被拒时，错误消息中的 `View owner does not have sufficient privileges` 会伴随所有者和被拒对象。Trino 484 可能先在分析视图时返回 `INVALID_VIEW`。

### 嵌套视图和组刷新

- 从读者开始，每层先按进入前的身份检查视图本身。进入 INVOKER 保留该身份。进入 DEFINER 改用该视图的所有者，若用户名不同（区分大小写）就需要受托权限。外层已经要求受托权限时，后续同名所有者和 INVOKER 都会保留这一要求。
- 读者的组在提交语句时固定。进入 DEFINER 时从登录使用的组来源取所有者当前的组，每条语句对同一所有者只取一次。即使读者就是所有者，组也按此规则获取。若排队期间组成员已变化，直接读表可能成功，通过自己的 DEFINER 视图却被拒。组文件读取失败会报错。使用 LDAP 时，目录故障按没有组处理，目录拒绝查询账号时语句以 `Access Denied: Invalid credentials` 失败。
- 普通表达式中的 `CURRENT_USER`、`current_groups()` 和清单的行可见性仍取决于读者。**分析时求值的表函数参数**使用当前层检查的用户和组，Catalog 和 Schema 取视图保存的值。切换当前 Schema 不会改变视图中这些参数指定的源表。升级后如结果行数变化，先核对这些参数。

### 共享 Iceberg REST 视图

**只让受信任的客户端改写 Catalog 中的视图元数据。** 有权直接写元数据的客户端可以指定任意所有者。NovaRocks 和 Trino 共享视图时须使用同一套用户名，含大小写。属性 `trino.run-as-owner` 存在时按其值作为 DEFINER 所有者，值为空白时 NovaRocks 拒绝读取。缺少该属性的已有视图按 INVOKER 读取。

1. 在两个引擎中先核对 [SHOW CREATE VIEW](../sql-statements/show-create-view.md) 的模式。输出不含用户名，核对所有者要查看 Catalog 元数据。使用文件规则时，尤其要检查 Trino 缺省创建的视图是否具备受托权限。
2. 将 DEFINER 切换到 INVOKER 时，使用 NovaRocks 执行 `CREATE OR REPLACE VIEW … SECURITY INVOKER`。Trino 484 替换时会保留原有的所有者属性，两个引擎仍会按 DEFINER 读取。也可以在确认依赖和停用窗口后删除再新建。
3. **串行执行同一视图的替换和[所有者转让](../sql-statements/alter-view.md)。** REST 提交条件只检查视图 UUID。若转让方读到 DEFINER 并准备好请求，另一方先提交 INVOKER 替换，随后转让提交仍可能成功。新定义就会以新所有者的权限运行，读者即使没有基表权限也可能读到数据。完成后重新核对模式、所有者和读者查询结果。

转让时，文件规则除目标视图的 `OWNERSHIP` 外，还要求 `authorization` 允许此次转让。检查各层规则中的 `original_user` 或 `original_group` 是否匹配执行者，`new_user` 是否匹配目标用户。转让不改变文件中的任何授权。已经读到旧定义的语句继续使用当时的所有者。

## 物化视图的所有者和刷新权限

**刷新从执行用户及其提交时的组开始检查。** 创建或替换物化视图的用户成为所有者。即使结果已经是最新的，执行用户也要有权读取定义引用的对象。查询已存储的结果时，只检查读者对物化视图的权限。

| 操作 | 执行用户对目标需要的权限 | 怎样检查定义 |
|---|---|---|
| 创建或替换 | `OWNERSHIP` | 从执行用户开始检查 |
| `REFRESH`、`EXPLAIN REFRESH` | `UPDATE` | 从执行用户开始检查，强制全量和重建存储也一样 |
| `ALTER MATERIALIZED VIEW … SET PROPERTIES` 改变分区 | `OWNERSHIP` | 从执行用户开始检查，无需另授目标的 `UPDATE` |
| 查询，存储结果可用 | 所选列的 `SELECT` | 不检查定义 |
| 查询，展开定义 | 所选列的 `SELECT` | 按 DEFINER 视图检查。读者与所有者不同名时，所有者需要受托权限 |
| 转让所有者 | `OWNERSHIP`，并由 `authorization` 放行 | 不检查定义 |

**刷新账号会影响所有读者看到的结果。** 如果调度账号只能看到东区，按地区汇总并全量刷新后，即使管理员直查该物化视图也只有东区。切换账号或调整策略不会自动重算已有结果。请同时检查刷新账号、物化视图读者和私有表的权限，参见[刷新与恢复](../connectors/iceberg/materialized-views.md#策略如何影响刷新结果)。

### 调度账号刷新日报

`etl` 创建 `lake.reports.daily_sales`，按地区汇总 `lake.sales.orders`。本例的订单表只有 `region` 和 `amount` 两列。调度账号 `scheduler` 负责刷新，`alice` 查询报表。本例显式指定 `GRACE PERIOD INTERVAL '0' SECOND WHEN STALE INLINE`，追加订单后查询会展开定义。

| 操作 | 检查 | 按下方规则执行的结果 |
|---|---|---|
| `scheduler` 刷新 | `scheduler` 对日报的 `UPDATE` 和对订单两列的 `SELECT` | 成功 |
| `alice` 查询刚刷新的日报 | `alice` 对日报的 `SELECT` | 成功 |
| 追加订单后，`alice` 查询过期的日报 | 还要检查 `etl` 能否把订单两列提供给别人 | 拒绝，`etl` 只有普通读取权 |
| `etl` 查询同一份过期日报 | `etl` 能读日报和订单两列 | 成功 |

下列系统文件把刷新权限和读者权限分开。若要让 `alice` 在日报过期时也能查询，把 `etl` 对 `orders` 的 `SELECT` 改为 `GRANT_SELECT`，并保持源 Catalog 级别为 `all`。`GRANT_SELECT` 也允许自己读取。反过来，若仅收回 `etl` 对订单的读取权，`scheduler` 仍能刷新。

```json
{
  "catalogs": [
    {"user":"etl","catalog":"lake","allow":"all"},
    {"user":"admin","allow":"all"},
    {"user":"scheduler|alice","catalog":"lake","allow":"all"},
    {"catalog":"system","allow":"read-only"}
  ],
  "schemas": [{"user":"admin","owner":true}],
  "tables": [
    {"user":"admin","table":"__novarocks_mv_(storage|state)_.*","privileges":["SELECT","OWNERSHIP"]},
    {"table":"__novarocks_mv_(storage|state)_.*","privileges":[]},
    {"user":"admin","privileges":["SELECT","INSERT","DELETE","UPDATE","OWNERSHIP"]},
    {"user":"etl","catalog":"lake","schema":"sales","table":"orders","privileges":["SELECT"]},
    {"user":"etl","catalog":"lake","schema":"reports","privileges":["SELECT","UPDATE","OWNERSHIP"]},
    {"user":"scheduler","catalog":"lake","schema":"sales","table":"orders","privileges":["SELECT"]},
    {"user":"scheduler","catalog":"lake","schema":"reports","table":"daily_sales","privileges":["UPDATE"]},
    {"user":"alice","catalog":"lake","schema":"reports","table":"daily_sales","privileges":["SELECT"]}
  ],
  "authorization": [{"original_user":"admin","new_user":".*"}]
}
```

### 刷新经过多层视图时

先检查当前用户对每个引用对象的输出列有没有权限，再决定是否需要检查下一层。`SECURITY INVOKER` 沿用进入者的用户、组和受托要求。进入 DEFINER 定义时，改用所有者及其当前的组。若两人不同名，或外层已要求受托权限，后续读取就需要 `GRANT_SELECT`。同名也不会解除外层已有的受托要求。

如果改由 `scheduler` 刷新周报 `weekly_sales`，且周报通过 `dana` 的 DEFINER 视图 `v_sales` 读取 `etl` 的日报 `daily_sales`，需要另行配置以下权限。

1. `scheduler` 需要周报的 `UPDATE` 和 `v_sales` 的 `SELECT`。
2. `dana` 需要日报的 `GRANT_SELECT`。若本次刷新可以复用日报的存储结果，检查到此结束。
3. 若需要展开日报定义，`etl` 还要有 `orders` 的 `GRANT_SELECT`。若日报缺少所有者属性，这一步沿用 `dana` 的身份和受托要求。

从 Trino 部署文件规则时，沿实际引用逐层核对。只有某层以调度账号的身份读基表时，才给它相应的基表权限。给调度账号授权不能代替其他人的受托权限。

### 隐藏私有存储表

物化视图的数据保存在名字以 `__novarocks_mv_storage_` 或 `__novarocks_mv_state_` 开头的表中。直接查询它们时，按普通表的规则匹配。若规则给整个 Schema 授予 `SELECT`，知道表名的人就能绕过物化视图读到数据。表名会出现在 `system.metadata.materialized_views` 中，不能靠名字保密。日报示例中 `tables` 的前两条规则只让管理员看到这些表，并覆盖 `$files` 等元数据表。它们须放在较宽的规则之前。查询和刷新物化视图不受影响。

### 转让、停用和缺少所有者的对象

- [转让所有者](../sql-statements/alter-materialized-view.md#转让所有者)保留已有结果。下一次查询展开定义时检查新所有者。在途刷新和后续刷新仍从各自的执行用户开始检查。
- 要停止某个账号发起刷新，收回其对目标的 `UPDATE`。若还要禁止改分区或替换定义，核对 `OWNERSHIP`。要停止读者访问，收回其对物化视图的 `SELECT`。
- **替换定义不能立即撤权。** 并发的刷新可能在新定义生效后才写入按旧定义计算的结果。此时公开定义和存储结果可能属于不同版本。省略宽限时点名读取默认无限宽限。显式正宽限内也可能读到旧结果。
- 本次刷新目标缺少 `trino.run-as-owner` 属性时返回 `NOT_SUPPORTED`。先转让或替换定义再刷新。若该对象只是上游，仍可复用其结果，展开时沿用进入者及其受托要求。
- 所有者属性存在但值为空白时，可以刷新目标，也可读取可用的存储结果。展开该对象的定义时返回 `PERMISSION_DENIED`。转让可修复空白值。

### 信任谁

- 能替换目标定义的人可以改变下一次刷新的数据来源。能直接写 Catalog 元数据的客户端还能指定任意所有者，影响展开时使用的权限。只让可信客户端写入，要求与[共享普通视图](#共享-iceberg-rest-视图)相同。
- 刷新账号能把自己有权读取的数据写进物化视图，供有读取权限的用户查询。授予刷新权时也要核对报表的读者范围。
- 能替换上游 `SECURITY INVOKER` 视图的人可以改变进入者下次要读的表。直接引用该视图时，进入者就是刷新账号。请限制对这些上游视图的修改权限。
- 自动改写先检查原查询的表和列，再从所有已配置的 Catalog 中寻找候选。开启它等于信任这些 Catalog 的写入方。

### 与 Trino 484 的差别

两端都从执行用户开始检查刷新。下表中的上游指刷新下游时引用的另一张物化视图。NovaRocks 在刷新时检查本次指定的来源。[点名查询](../connectors/iceberg/materialized-views.md)仍遵守各自的过期策略。

上游存储带有策略标记、本次展开内部有行过滤，或引用的列匹配了掩码，都要展开并逐层授权。掩码先判断匹配，再按可读性分析表达式。例如 `scheduler` 读取 `etl` 拥有的上游，内部订单金额匹配掩码。若 `etl` 只有 `SELECT`，缺少受托读取所需的 `GRANT_SELECT`，解释和刷新都会拒绝。仅在上游输出上应用掩码仍可复用精确新鲜的存储。

策略子查询读取名单时，分支和标签按原名和类别核对，时间按原时刻重选，固定 ID 与当前主表快照比较。通过物化视图查名单还核对公开版本、展开叶子和实际读取的存储快照。策略来源只记在私有发布中。

| 场景 | Trino 484 | NovaRocks |
|---|---|---|
| 上游已过期，超出宽限，策略为 `INLINE` | 展开上游定义 | 展开上游定义 |
| 上游已过期，仍在宽限内 | 可复用旧结果 | 展开上游定义 |
| 上游超出宽限或从未刷新，策略为 `FAIL` | 返回 `VIEW_IS_STALE` | 展开上游定义 |
| 定义中的表名省略 Catalog 或 Schema | 使用刷新者会话的默认值 | 使用创建时保存的默认值 |
| 改变 Iceberg 物化视图的分区 | 不支持 | 需要目标的 `OWNERSHIP` 及相应的源访问权限 |
| 转让 Iceberg 物化视图 | 不支持 | 可转给用户 |
| 目标或上游缺少所有者属性 | 解析时就拒绝。`iceberg.security=SYSTEM` 下返回 `NOT_SUPPORTED`，由 Catalog 管理权限时返回 `INVALID_VIEW` | 先检查目标操作权。目标缺属性返回 `NOT_SUPPORTED`，上游按读取规则处理 |
| 所有者属性为空白 | 可刷新，展开时由策略判断 | 可刷新，展开时拒绝 |
| 省略宽限 | 不过期 | 点名读取无限宽限，透明改写要求精确新鲜 |

## 分支限制

系统 file 暂不支持分支管理。仅在实例层使用 FILE 时，已支持的分支创建和删除检查表 OWNERSHIP，分支数据读写分别检查相应表操作。

## 什么时候需要停止上线

- HTTPS 上的 `http-server.authentication.type` 按声明顺序选择认证方式。`PASSWORD` 使用密码文件或 [LDAP 目录](README.md#ldap-登录)。`PASSWORD,INSECURE` 仍接受自报身份，不适用于必须验证密码的入口。明文监听按单独的 `allow-insecure-over-http` 开关处理，禁止在其上传输密码。参见[完整键名与用户映射](../configuration/http-keys.md#身份管理读和映射)。
- 对照认证得到的名字、映射后的用户和请求中的 `X-Trino-User`、`X-Trino-Original-User`。映射规则按方法设置。不能通过同时传入不一致的用户头取得代理权限。缺少身份和凭据不匹配通常是 401，禁用 HTTP 自报或身份冲突可返回 403，转发头被拒绝为 406。代理配置见[证书、公告和转发](README.md#证书公告和转发)。
- 默认已登录用户可查看和取消他人查询。组身份不会自行生成表权限。组来自 LDAP 时，目录故障会让所有组为空，因此应[按组放行，不要只按组拒绝](README.md#从-ldap-取得用户组)。没有可依赖的 SQL `GRANT`、`REVOKE`、`SET ROLE` 等授权流程，见[元数据与权限语句](../sql-statements/metadata.md)。业务要求用户间强隔离时，先验证部署隔离和外部资源策略能覆盖读写、查询详情与取消。无法满足就停止切换。
- 认证已过但 REST 返回拒绝时，核对该 Catalog 的服务身份和命名空间权限。能读表定义而数据文件被拒绝时，保留访问角色、操作类别、时间、服务错误码，检查对应存储前缀、区域和凭据来源。写入还可能需要单独的对象创建和 Catalog 提交权限。只在授权的演练表上测试，不在工单中粘贴文件签名、口令或请求头。
