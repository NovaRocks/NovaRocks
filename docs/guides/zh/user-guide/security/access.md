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

`management.user.https-enabled=true` 让该固定身份也用于 HTTPS 管理读。它不会让调用者以该用户执行 SQL。用 [CLI](../clients/cli.md) 分别指定 `--user alice` 和 `--user monitor`，连接 FE 执行同一条查询。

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

默认策略拒绝冒充。允许代他人执行时，分别核对主体设置用户名、映射用户到原用户、原用户到有效用户的权限。查询归属和组取有效用户。POST 先检查身份，首次领取时检查 EXECUTE，拒绝也会留下查询历史。查看他人详情和清单需要 VIEW，按 ID 取消需要 KILL。SQL 调用 `kill_query` 还须能执行本句和调用过程。需要监视其他用户查询的网关账号应获 VIEW。

系统文件中省略 `queries` 默认允许查询操作，省略 `system_information` 默认拒绝管理读。以下是这两段的示例，监控用户可读管理数据及他人查询，alice 可执行自己的语句。固定管理身份同样需要 read。系统 read-only 会拒绝管理读，公开探针和节点公告沿用各自通道。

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

以下均为规则片段。将各段合并进所在层的同一个 JSON 对象，再按业务补齐其他用户和操作。缺段、空数组和无匹配含义不同。表规则取第一个匹配项，正则匹配全名，具体对象写在宽泛规则前。未知字段、行过滤和列掩码会导致加载失败。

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

### 分支和物化视图限制

系统 file 暂不支持分支管理。仅在实例层使用 FILE 时，已支持的分支创建和删除检查表 OWNERSHIP，分支数据读写分别检查相应表操作。

系统启用 file 或 read-only，或任一 Iceberg 实例启用 FILE 或 READ_ONLY 时，限制覆盖 FE 的全部目录。物化视图创建、刷新、重算、直接或嵌套读取和受管存储读取先检查权限。权限不足返回 PERMISSION_DENIED，获准后仍返回 NOT_SUPPORTED。基表可按权限读取，优化器跳过物化视图候选。清单、查看定义、删除和后台对账保留。切换前应检查其他目录是否也有依赖物化视图的报表和调度。

## 什么时候需要停止上线

- HTTPS 上的 `http-server.authentication.type` 按声明顺序选择认证方式。`PASSWORD` 需要密码文件。`PASSWORD,INSECURE` 仍接受自报身份，不适用于必须验证密码的入口。明文监听按单独的 `allow-insecure-over-http` 开关处理，禁止在其上传输密码。参见[完整键名与用户映射](../configuration/http-keys.md#身份管理读和映射)。
- 对照认证得到的名字、映射后的用户和请求中的 `X-Trino-User`、`X-Trino-Original-User`。映射规则按方法设置。不能通过同时传入不一致的用户头取得代理权限。缺少身份和凭据不匹配通常是 401，禁用 HTTP 自报或身份冲突可返回 403，转发头被拒绝为 406。代理配置见[证书、公告和转发](README.md#证书公告和转发)。
- 默认已登录用户可查看和取消他人查询。组身份不会自行生成表权限。没有可依赖的 SQL `GRANT`、`REVOKE`、`SET ROLE` 等授权流程，见[元数据与权限语句](../sql-statements/metadata.md)。业务要求用户间强隔离时，先验证部署隔离和外部资源策略能覆盖读写、查询详情与取消。无法满足就停止切换。
- 认证已过但 REST 返回拒绝时，核对该 Catalog 的服务身份和命名空间权限。能读表定义而数据文件被拒绝时，保留访问角色、操作类别、时间、服务错误码，检查对应存储前缀、区域和凭据来源。写入还可能需要单独的对象创建和 Catalog 提交权限。只在授权的演练表上测试，不在工单中粘贴文件签名、口令或请求头。
