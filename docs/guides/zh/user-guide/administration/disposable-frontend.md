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

# 可丢弃 FE 部署与 Drain

[集群运维](README.md) · [启停与升级](lifecycle.md)

每个 FE 从自己的部署文件重建静态 catalog。BE 通过认证宣告和精确心跳恢复成员资格，再由 FE 分页核对本机目录清单。FE 无需本地数据库。

## 重启后复核

1. 重新挂载同一发布版本的配置和各角色本地凭据。FE 启动后查 `/readyz`，再核对[本次进程和预期 BE](cluster.md#验证集群)。
2. 读原 Catalog 中的一张真实表。通过对象身份和快照核对切换前后的写入，结果未知时保留证据并避免盲目重放。
3. 对物化视图分别核对[按名称读、刷新和改写资格](mv-management-continuation.md)。新进程的改写索引从空开始。

这些步骤说明恢复时要检查的状态。实际故障恢复取决于外部服务和切换流程，见[升级集群](lifecycle.md#升级集群)。

## 静态起步配置

从 `novarocks-coordinator.example/` 与 `novarocks-worker.example/` 复制角色配置目录，
为参与同一 catalog 的角色安装声明模板到各自的 `catalog/`。公共配置中的
`catalog.management` 缺省为 `static`。FE 的关闭配置写入 `novarocks.properties`。

```properties
novarocks.server.coordinator-drain-timeout-ms=300000
novarocks.server.coordinator-cleanup-timeout-ms=30000
```

Kubernetes 可将目录作为只读 ConfigMap/Secret volume 挂载。新进程从角色属性重建 catalog，MV 改写索引从空开始。迁移现有 v3 快照时按[角色本地 catalog 部署](../configuration/catalogs.md)转换目录和物理授权。

## Probes 与蓝绿 drain

在主 HTTP 监听访问健康探针。`GET /livez` 表示 process 可响应，`GET /readyz`
只有 catalog bootstrap 完成且 FE 接收新 workload 时才返回 200。每个 catalog 的局部不可用不必让
base readiness 失败，应从 state/metrics 另行观测。

用 `GET /cluster-readyz` 检查集群能否接受计算请求。FE 基础就绪且至少一个同发布版本的 BE 已可调度时返回 200。计划切换时还应核对预期 BE 数。

蓝绿部署使用独立的发现端点和部署共享秘密。等待 green 集群就绪后，在负载均衡器或 Trino Gateway 激活 green。确认 green 已健康且可路由后停用 blue 的新查询路由。已提交查询的后续请求按 query id 送回原 FE。按下文核实 blue 的监控归零、原查询已完成后，向 blue FE 发送 `SIGTERM`。SIGTERM 关闭该 FE 的新语句准入，已准入工作仍受原期限及排空截止点限制。

在 `config.properties` 设置的 [`task.termination-timeout`](resources.md#本地终止期限) 约束单句的终止等待。排空中取消只等待本地期限与排空剩余时间的较小值。提前排空就提前开始最终清理，排空到期则从原截止点起算。剩余语句的取消、监听关闭和多轮 Host 清理共享同一个清理窗口。新 FE 不接手旧 FE 已交接但尚未证实结果的写入，重新提交前先核对[分离日志与外部效果](metrics-migration.md#按查询定位)。

Kubernetes FE Pod 使用基础就绪探针。外部路由在升级时另查集群就绪。

```yaml
spec:
  terminationGracePeriodSeconds: 360
  containers:
    - name: novarocks-fe
      readinessProbe:
        httpGet:
          path: /readyz
          port: 8040
      livenessProbe:
        httpGet:
          path: /livez
          port: 8040
```

360 秒覆盖默认 300 秒 drain、30 秒 cleanup，另留 30 秒 orchestrator margin。不要添加一个会抢在
SIGTERM 前关闭 FE 的 `preStop` hook；external deactivate 属于平台路由层，SIGTERM 才是 FE 本地
不可逆 drain authority。

## 用 Gateway 23 核对蓝绿切换

分别按[密码与加密部署](../deployment/linux-cluster.md#四台主机启用密码与加密)准备两套独立的 1 FE + 3 BE。两套使用各自的发现端点、节点信任和部署秘密。保留旧集群直到旧查询确实结束。两端都要验证业务密码、监控密码、三台 BE 的资格及实际读表。

### 入口和健康采样

负载均衡器终止外部 TLS，清除客户端提供的标准和 X 系列转发头，再按真实来源和公开地址填入。Gateway 的 `serverConfig` 内设置 `http-server.process-forwarded: true`，保留 `routing.forwardedHeadersEnabled=true`，两台 FE 均设 `http-server.process-forwarded=ACCEPT`。Gateway 复制来路头并追加 For、Proto、Port、Host。关闭转发开关会剥除标准和 X 系列头且不追加。仅允许受信代理和必要的内部访问。使用 `/lake` 前缀时，由负载均衡器给出前缀并处理首次提交和后续带前缀请求。实际检查详情、续页、取消路由及[公开地址](../security/README.md#证书公告和转发)。

一次选择一种监控方式。先用 `INFO_API` 读取 FE 的公开 `GET /v1/info`。同一 FE 有效响应中的 `starting=true` 对应 PENDING，`starting=false` 对应 HEALTHY。初始值和连接失败不能证明采到了启动状态。若启动窗口太短，单列未观察到的状态。健康后仍须通过 Gateway 实际提交业务。

### JDBC 监控的最小权限

改用 JDBC 模式后让同一个 Gateway 进程持续服务，打开 `monitor.checkInactiveBackends=true`。驱动按 `proxyTo` 的协议、主机和端口直连每个 FE，忽略路径。检查两套 HTTPS 根路径和证书信任。为每台 FE 配置独立的监控凭据来源，专用用户名与查询中排除的名字一致。不要把密码放进 URL。

- 系统规则的 `queries` 按第一条匹配判定。将 `{"user":"gateway_monitor","allow":["execute","view"]}` 放在其他可能先匹配它的规则之前。仅 VIEW 无法执行 SQL，仅 EXECUTE 可能看不见别人的查询。
- 允许读取 `system.runtime.queries` 及 `state`、`user`、`created`，确认过滤和掩码没有改变业务记录。驱动设置正查询超时时还须允许设置 `query_max_run_time`。此账号无需取消、下线或管理指标权限。
- 先用该账号直连两端，分别让 `alice` 发起仍在运行的查询，核对此查询能出现在统计范围内。监控排除自身，业务别借用监控用户。

```sql
SELECT state, count(*) AS count
FROM system.runtime.queries
WHERE user != 'gateway_monitor'
  AND date_diff('hour', created, now()) <= 1
GROUP BY state;
```

### 决定何时停止蓝集群

1. 先只让蓝集群接收新业务。让 `alice` 经公开入口读取足够多的 `lake.demo.pages` 行，使查询在停用后仍跨过至少一次有效采样。用查询 ID 核实首次 POST、详情和每次取页的去向。
2. 激活绿集群，等健康且实际可路由后停用蓝集群的新业务提交。确认另一笔新业务只到绿集群。蓝集群仍须接收监控 SQL，旧 ID 的请求仍回原 FE。绿集群未就绪时保持原路由。
3. 确认原查询仍在计数范围内，核对停用后蓝集群一次成功采样为非零。客户端读完全部预期行和终页，核实原 FE 上的成功终态，再确认后续一次成功采样为零。
4. 用两次监控 SQL 的执行记录和采样时间核对数值。Gateway 23 只累计时间条件内的 QUEUED 和 RUNNING。处于 WAITING_FOR_RESOURCES、PLANNING、STARTING 或 FINISHING 的查询，以及时间窗外和无权查看的查询，都不在读数里。采样为零不能证明蓝集群已排空。缺测、失败、旧缓存或 UNKNOWN 的默认零值都不能证明业务结束。只看到零时先查权限、状态、时间窗和样本是否更新。旧查询结论不明时保留回原 FE 的路径。
5. 确认全部旧业务都已完成后，按[停机顺序](lifecycle.md#启停顺序)先关蓝 FE，再关三台 BE，逐一确认进程退出和清理日志。

## OAuth2 登录期间切流

[English](../../../en/user-guide/administration/disposable-frontend.md) · [Gateway 23 登录路由](https://github.com/trinodb/trino-gateway/blob/23/docs/routing-logic.md)

两个 `proxyTo` 要用不同的主机或端口。Gateway 只记录协议、主机和端口。FE 只允许可信代理访问，按上文设置 `http-server.process-forwarded=ACCEPT`。Gateway 23 默认关闭登录关联，开启配置如下。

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

确认 V5 迁移已经建立 `oauth2_routing` 表。浏览器登录和仅轮询续期都要核对实际写入与目标，并检查 `OAuth2RoutingStats.PinWriteRateLimited`。缺表、写入限流或关闭功能时可能走普通路由。默认保留 20 分钟，应长于 FE 的 `challenge-timeout`（默认 15 分钟）。驱动默认等待 2 分钟，令牌另有有效期。不要在边缘、网关、身份提供方或驱动日志中保存动态路径和回调参数。

向提供方登记 `https://sql.example.com/lake/oauth2/callback`。边缘给首次 `/v1/statement` 设置 `X-Forwarded-Prefix: /lake`。后续带前缀的请求进入 Gateway 前先剥去 `/lake`，只设置一次前缀头。Gateway 23 从路径开头匹配 `/oauth2/token/` 和 `/oauth2/callback`。核对多条 `WWW-Authenticate` 的顺序、发起地址、回调、轮询 `nextUri` 与 nonce 的设置和清除路径。原版 484 的 nonce 使用根回调路径，按实际公开地址仅改写客户端登录所需的路径。作业客户端的 `x_token_endpoint` 保持提供方原地址。根路径部署登记 `https://sql.example.com/oauth2/callback`，省略前缀头。

1. 先让两端都能读表，确认上文的 JDBC 监控能看到其他用户的活动查询。在登录、轮询和清理期间保留原端激活。停用或移除后，首个命中该关联的请求会删除记录。发起或回调得到 401，轮询得到带 `error` 的 HTTP 200。另开连接登录。仍激活却不可达时可能返回 502。
2. 先激活绿端，再停用蓝端。驱动取回令牌后首次重发可能去绿端。分别检查 JDBC 连接验证 HEAD 和实际 POST。绿端能接受相同的外部令牌时可继续提交，使用独立密钥的 FE 会话可能需要重登。预置令牌遇完整挑战会失败。写入结果未知时先核对两端查询历史和实际表效果，避免重复写入。
3. 保持原查询链接的 GET、HEAD 和 DELETE 按查询 ID 回原端。管理请求另行认证。按上文确认排空和角色退出。回退时恢复蓝端接收新提交，再排空绿端。关闭登录关联也会停止相应的清理任务，重新启用前检查残留记录。

UI 直接发起登录没有 SQL 挑战关联。独立密钥部署应将公开根路径下的 `/ui/` 和 UI 回调稳定送到同一台 FE。跨端可能导致回调失败或重新登录。
