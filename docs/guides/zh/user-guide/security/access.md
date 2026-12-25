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

[身份与安全](README.md) · [通信验证](cluster-tls.md) · [外部访问验证](../storage/verify.md)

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

## 核对列和清单

以下均为规则片段。将各段合并进所在层的同一个 JSON 对象，再按业务补齐其他用户和操作。缺段、空数组和无匹配含义不同。表规则取第一个匹配项，正则匹配全名，支持的写法见[配置文件里的正则](../configuration/patterns.md)，具体对象写在宽泛规则前。未知字段、行过滤和列掩码会导致加载失败。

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

`$entries.data_file` 内的嵌套字段按 data_file 授权。`$partitions` 还要通过展开式所用的 `$files` 列检查。表函数 table_changes 检查执行权和终点完整输出，外层只取计数也要通过。ANALYZE 需要目标 INSERT 及全部可绑定列的 SELECT，包括可绑定的行谱系列。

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
- 读者的组在提交语句时固定。进入 DEFINER 时从登录使用的组来源取所有者当前的组，每条语句对同一所有者只取一次。即使读者就是所有者，组也按此规则获取。若排队期间组文件已刷新，直接读表可能成功，通过自己的 DEFINER 视图却被拒。组来源读取失败会报错。
- 普通表达式中的 `CURRENT_USER`、`current_groups()` 和清单的行可见性仍取决于读者。**分析时求值的表函数参数**使用当前层检查的用户和组，Catalog 和 Schema 取视图保存的值。切换当前 Schema 不会改变视图中这些参数指定的源表。升级后如结果行数变化，先核对这些参数。

### 共享 Iceberg REST 视图

**只让受信任的客户端改写 Catalog 中的视图元数据。** 有权直接写元数据的客户端可以指定任意所有者。NovaRocks 和 Trino 共享视图时须使用同一套用户名，含大小写。属性 `trino.run-as-owner` 存在时按其值作为 DEFINER 所有者，值为空白时 NovaRocks 拒绝读取。缺少该属性的已有视图按 INVOKER 读取。

1. 在两个引擎中先核对 [SHOW CREATE VIEW](../sql-statements/show-create-view.md) 的模式。输出不含用户名，核对所有者要查看 Catalog 元数据。使用文件规则时，尤其要检查 Trino 缺省创建的视图是否具备受托权限。
2. 将 DEFINER 切换到 INVOKER 时，使用 NovaRocks 执行 `CREATE OR REPLACE VIEW … SECURITY INVOKER`。Trino 484 替换时会保留原有的所有者属性，两个引擎仍会按 DEFINER 读取。也可以在确认依赖和停用窗口后删除再新建。
3. **串行执行同一视图的替换和[所有者转让](../sql-statements/alter-view.md)。** REST 提交条件只检查视图 UUID。若转让方读到 DEFINER 并准备好请求，另一方先提交 INVOKER 替换，随后转让提交仍可能成功。新定义就会以新所有者的权限运行，读者即使没有基表权限也可能读到数据。完成后重新核对模式、所有者和读者查询结果。

转让时，文件规则除目标视图的 `OWNERSHIP` 外，还要求 `authorization` 允许此次转让。检查各层规则中的 `original_user` 或 `original_group` 是否匹配执行者，`new_user` 是否匹配目标用户。转让不改变文件中的任何授权。已经读到旧定义的语句继续使用当时的所有者。

## 物化视图的所有者和刷新权限

创建或替换物化视图的用户就是它的所有者。**刷新时用所有者的权限读基表，与谁发起刷新无关。** 查询则分两种情况。存储结果可用时，只检查读者对物化视图的权限。结果过期并展开定义时，按 DEFINER 普通视图检查。

| 操作 | 语句用户需要 | 对定义中的对象 |
|---|---|---|
| 创建 | 目标的 `OWNERSHIP` | 语句用户能读 |
| 替换 | 目标的 `OWNERSHIP` | 语句用户能读。完成后语句用户成为所有者 |
| `REFRESH`、`EXPLAIN REFRESH` | 目标的 `UPDATE` | 所有者能读，使用所有者当前的组 |
| 查询，存储结果可用 | 所选列的 `SELECT` | 不检查 |
| 查询，展开定义 | 所选列的 `SELECT` | 所有者能读。读者与所有者不同名时，所有者还须有受托权限 |
| 转让所有者 | 目标的 `OWNERSHIP`，并由 `authorization` 放行 | 不检查 |

例如 `etl` 创建 `lake.reports.daily_sales`，汇总 `lake.sales.orders` 的 `region` 和 `amount`。调度账号 `scheduler` 负责刷新，`alice` 查询报表。

| 操作 | 检查 | `etl` 对 `orders` 只有 `SELECT` 时 |
|---|---|---|
| `scheduler` 刷新 | `scheduler` 的 `UPDATE`，`etl` 对两列的读取权 | 成功 |
| `alice` 查询，结果可用 | `alice` 的 `SELECT` | 成功 |
| `alice` 查询，结果过期 | 同上，加上 `etl` 能否把两列提供给别人 | 拒绝 |
| `etl` 查询，结果过期 | `etl` 能读报表和两列 | 成功 |

默认宽限为零，基表一有新数据就会走到过期展开。为了让同一条查询在两种情况下都能成功，**建议把源 Catalog 的级别设为 `all`，并给所有者授予基表的 `GRANT_SELECT`**。`GRANT_SELECT` 也包含自己读取。

系统文件可以这样写。`admin` 保留管理权限，其余用户只有表中列出的操作。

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
    {"user":"etl","catalog":"lake","schema":"sales","table":"orders","privileges":["GRANT_SELECT"]},
    {"user":"etl","catalog":"lake","schema":"reports","privileges":["SELECT","UPDATE","OWNERSHIP"]},
    {"user":"scheduler","catalog":"lake","schema":"reports","table":"daily_sales","privileges":["UPDATE"]},
    {"user":"alice","catalog":"lake","schema":"reports","table":"daily_sales","privileges":["SELECT"]}
  ],
  "authorization": [{"original_user":"admin","new_user":".*"}]
}
```

### 隐藏私有存储表

物化视图的数据保存在名字以 `__novarocks_mv_storage_` 或 `__novarocks_mv_state_` 开头的表中。直接查询它们时，按普通表的规则匹配。若规则给整个 Schema 授予 `SELECT`，知道表名的人就能绕过物化视图读到数据。表名会出现在 `system.metadata.materialized_views` 中，不能靠名字保密。上例前两条规则只让管理员看到这些表，并覆盖 `$files` 等元数据表。它们须放在较宽的规则之前。查询和刷新物化视图不受影响。

### 转让、停用和旧对象

- [转让所有者](../sql-statements/alter-materialized-view.md#转让所有者)保留已有结果。下一次刷新和过期展开改查新所有者。正在执行的刷新沿用开始时的所有者。
- 收回所有者的基表权限，会使之后的刷新失败，已有结果仍可读。要停止某个读者访问，应收回其对物化视图的 `SELECT`。
- **替换定义不能立即撤权。** 与替换同时执行的刷新可能在新定义生效后写入按旧定义算出的结果。若设了正宽限，窗口内仍会读到它。需要立即停止访问时，先收回读者的权限。
- 旧版本创建的物化视图没有所有者。仍可查询，过期展开按读者的权限检查。刷新返回 `NOT_SUPPORTED`，先转让一次再刷新。
- 所有者属性为空白时，刷新和过期展开被拒绝，存储结果可用时的查询不受影响。转让可以修复。

### 信任谁

- 能直接写 Catalog 元数据的客户端可以指定任意所有者，之后的刷新会使用那个用户的权限。只让可信客户端写入，要求与[共享普通视图](#共享-iceberg-rest-视图)相同。
- 所有者只要能读基表，就能通过刷新把数据写进物化视图，再由读者查询。效果等同于 `CREATE TABLE AS`。
- 定义引用 `SECURITY INVOKER` 视图时，能替换该视图的人也能决定下一次刷新用所有者的权限读什么。让同样可信的人管理这些上游视图，或改用 DEFINER。
- 自动改写先检查原查询的表和列，再从所有已配置的 Catalog 中寻找候选。开启它等于信任这些 Catalog 的写入方。

### 与 Trino 484 的差别

| 场景 | Trino 484 | NovaRocks |
|---|---|---|
| 刷新读取基表 | 检查发起刷新的用户 | 检查所有者 |
| 转让 Iceberg 物化视图 | 不支持 | 可转给用户 |
| 没有所有者 | 查询和刷新都拒绝 | 可以查询，不能刷新 |
| 空白所有者 | 交给策略判断 | 拒绝使用其权限 |
| 省略宽限 | 不过期 | 零，过期即展开 |

从 Trino 迁移规则时，核对物化视图的所有者能否读取基表。刷新账号只需要物化视图的 `UPDATE`。

## 分支限制

系统 file 暂不支持分支管理。仅在实例层使用 FILE 时，已支持的分支创建和删除检查表 OWNERSHIP，分支数据读写分别检查相应表操作。

## 什么时候需要停止上线

- HTTPS 上的 `http-server.authentication.type` 按声明顺序选择认证方式。`PASSWORD` 需要密码文件。`PASSWORD,INSECURE` 仍接受自报身份，不适用于必须验证密码的入口。明文监听按单独的 `allow-insecure-over-http` 开关处理，禁止在其上传输密码。参见[完整键名与用户映射](../configuration/http-keys.md#身份管理读和映射)。
- 对照认证得到的名字、映射后的用户和请求中的 `X-Trino-User`、`X-Trino-Original-User`。映射规则按方法设置。不能通过同时传入不一致的用户头取得代理权限。缺少身份和凭据不匹配通常是 401，禁用 HTTP 自报或身份冲突可返回 403，转发头被拒绝为 406。代理配置见[证书、公告和转发](README.md#证书公告和转发)。
- 默认已登录用户可查看和取消他人查询。组身份不会自行生成表权限。没有可依赖的 SQL `GRANT`、`REVOKE`、`SET ROLE` 等授权流程，见[元数据与权限语句](../sql-statements/metadata.md)。业务要求用户间强隔离时，先验证部署隔离和外部资源策略能覆盖读写、查询详情与取消。无法满足就停止切换。
- 认证已过但 REST 返回拒绝时，核对该 Catalog 的服务身份和命名空间权限。能读表定义而数据文件被拒绝时，保留访问角色、操作类别、时间、服务错误码，检查对应存储前缀、区域和凭据来源。写入还可能需要单独的对象创建和 Catalog 提交权限。只在授权的演练表上测试，不在工单中粘贴文件签名、口令或请求头。
