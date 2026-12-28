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

# 用两位用户验证订单权限和排队

[身份与安全](../security/README.md) · [文件资源组](resources.md#启用文件资源组) · [迁移治理要求](../migration/governance.md)

分析师 alice 只应看到东区的订单和隐藏的电话。审计员 bob 可以查全部订单、看 alice 的查询详情，但不能终止她的查询。两人使用同一个交互组，报表高峰时批处理仍要能运行。依次检查这些要求，保留查询 ID 和结果。不要把测试凭据、完整查询详情或客户数据放进工单。

## 在隔离集群中准备两套规则

沿用[四台主机的加密部署](../deployment/linux-cluster.md#四台主机启用密码与加密)，完成[用外部客户端读取订单](../deployment/linux-cluster.md#用外部客户端读取订单)。保留三笔初始订单和客户端终端中的 `FE`、`CA`、`orders_sql`。用独立测试账号。以下只更改这个示例的 FE 配置，先备份原文件并保持原权限。

1. 打开 FE 的 `system.json`。按[系统规则和目录规则](../security/access.md#系统规则和目录规则)，仅把含 `queryOwner` 的那条规则插入现有 `queries` 数组开头，再复制完整的 `system_session_properties`、`catalog_session_properties` 两个键及对应数组。保留已有的执行、管理、目录、表和组权限，尤其保留 `gateway_monitor` 原来的权限。
2. 把同一节的 `session_properties` 合入 FE 的 `lake.json`。保留 `analysts` 的行过滤及电话掩码。每个键只出现一次。
3. 在 FE 使用[文件资源组的第一个完整 JSON](resources.md#启用文件资源组)和配套 properties。按实际 `--etc-dir` 预检，核对插件已启用。重启 FE 使这三项更改生效。用 `monitor` 验证三台 BE 均恢复执行资格。预检通过后仍要核实规则初装和实际请求。

## 用同一张表区分读权限和设置权限

在客户端执行以下命令。每次调用都开新连接，按提示输入对应密码。

```bash
orders_sql alice 'SELECT current_user, current_groups()'
orders_sql bob 'SELECT current_user, current_groups()'
orders_sql alice 'SELECT id, region, amount, phone FROM lake.sales.orders ORDER BY id'
orders_sql bob 'SELECT id, region, amount, phone FROM lake.sales.orders ORDER BY id'
orders_sql alice 'WITH SESSION enable_dynamic_filtering=false SELECT count(*) FROM lake.sales.orders'
orders_sql alice 'SET SESSION lake.incremental_refresh_enabled = false'
```

| 核对项 | alice | bob |
|---|---|---|
| 用户组 | `analysts` | `auditors` |
| 可见订单 | 仅 `(1,east,10,****)` | `(1,east,10,1234)`、`(2,west,20,5678)`、`(3,NULL,30,9999)` |
| 临时关闭动态过滤 | 返回 1 | 第一条系统属性规则拒绝 |
| 关闭目录的增量刷新 | 两层均允许 | 实例允许，系统层没有匹配，拒绝 |

以下两条单独执行，均应在 CLI 错误中看到权限拒绝。按 ID 查原记录，核对 `PERMISSION_DENIED`。如误获许可，应停止并检查规则顺序、目录名、有效身份及 FE 是否已载入新文件。需要区分 SET、RESET 与请求头的效果时，继续做[逐次检查](../security/access.md#逐次检查请求)。

```bash
if orders_sql bob 'WITH SESSION enable_dynamic_filtering=false SELECT count(*) FROM lake.sales.orders'; then
  echo 'Unexpected system session permission' >&2
fi
if orders_sql bob 'SET SESSION lake.incremental_refresh_enabled = false'; then
  echo 'Unexpected catalog session permission' >&2
fi
```

## 让一个请求等候，另一个组继续运行

在三个终端都准备好相同的 `FE`、`CA`，取消预设的 `TRINO_PASSWORD`。第三个终端还需要四机部署中的 `orders_sql`、curl 和 jq。确保没有其他测试占据名额。若第一条已自然结束，等其余查询结束后重新演练，换用本轮的新 ID。

终端一提交一条可取消的只读语句，保留 CLI 持续取页。

```bash
trino --server "$FE" --truststore-path "$CA" --user alice --password \
  --source jdbc-demo --execute 'SELECT sleep(120)'
```

用终端三下方的查询确认 alice 已经 `RUNNING`，再在终端二使用同一个来源。

```bash
trino --server "$FE" --truststore-path "$CA" --user bob --password \
  --source jdbc-demo --execute 'SELECT count(*) FROM lake.sales.orders'
```

终端三使用监控 SQL 账号在两次提交后各查一次，按提交时间、用户、来源记下两条 ID。

```bash
orders_sql gateway_monitor "SELECT query_id, \"user\", source, state, resource_group_id, created
  FROM system.runtime.queries WHERE source = 'jdbc-demo'
  ORDER BY created DESC LIMIT 4"
```

当 alice 运行、bob 等待时，继续在终端三把来源临时换成 `batch`，再用 bob 读一次同样的表。预期这次能得到 3，终端二还在等。

```bash
trino --server "$FE" --truststore-path "$CA" --user bob --password \
  --source batch --execute 'SELECT count(*) FROM lake.sales.orders'
```

在终端三只填本轮测试 ID。查看详情会要求输入 bob 的密码。此处 FE 直接提供 HTTPS，无代理路径前缀。

```bash
A='alice-query-id'
B='bob-query-id'
show_orders_query() {
  curl -fsS --cacert "$CA" --user bob -H 'X-Trino-User: bob' "$FE/v1/query/$1" |
    jq '{queryId,state,errorCode,resourceGroupId,
         timing:(.nova | {queuedAt,dequeuedAt,grantedAt,releasedAt,releaseReason,resourceGroupWaitMillis})}'
}
show_orders_query "$A"
show_orders_query "$B"
```

- 路径都应为 `["global","interactive"]`。alice 已有 `grantedAt`，还没有 `releasedAt`。bob 有 `queuedAt` 且尚无 `dequeuedAt`。交互组只有一个运行名额，父组上限为二，因此另一名额能给 `global.batch`。这里没有给每个用户各留一个名额。
- 若只看到 `["global"]`，检查是否仍在[默认模式](resources.md#默认资源组与语句排队)。若都在批处理组，查来源和选择器顺序。仅看到 `QUEUED` 时先确认已经开始取页，再查[实际排队时间](queries.md#查询详情与历史)和计算节点是否就绪。登录失败先查 HTTPS 和凭据。SQL 权限错误按查询 ID 回查有效用户与规则。

## 分开验证查看权、取消权和名额释放

只在确认 A 仍在运行、B 正在排队且两个 ID 都属于本轮后执行。先用 bob 请求停止 A，应返回 403。只有确认被拒后才用 alice 取消自己的 A。

```bash
curl -sS --cacert "$CA" --user bob -H 'X-Trino-User: bob' -X DELETE \
  -o /dev/null -w '%{http_code}\n' "$FE/v1/query/$A"
```

```bash
curl -sS --cacert "$CA" --user alice -H 'X-Trino-User: alice' -X DELETE \
  -o /dev/null -w '%{http_code}\n' "$FE/v1/query/$A"
show_orders_query "$A"
show_orders_query "$B"
```

正常取消时，alice 的请求返回 204，原查询终态为 `FAILED` 且错误名为 `USER_CANCELED`。若原查询已 `FINISHED`，保留已完成的结论。按原 ID 重查直到终态，核对 A 已释放名额，B 随后出队、获准、返回 3，取完终页并释放名额。检查 B 的实际等待毫秒数。若记录已过保留期，无法再用本轮证明取消生效。

名额归还时 BE 仍可能在清理。用监控身份核对[各进程的活动与资源读数](observations.md#每轮采样比较什么)。停止测试客户端，恢复原授权与资源组文件，按原流程预检、重启和确认新请求。原先没有文件资源组时要移走新增的 properties。确认临时查询查看权已撤回。专用环境收尾时按[四机部署](../deployment/linux-cluster.md#用外部客户端读取订单)清理本次对象及临时账号、密码文件和证书，关闭终端。
