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

# 从 Trino 484 迁移身份、资源限制和运维流程

[迁移入口](README.md) · [按原名查差异](compatibility.md) · [接湖与存储](lake.md) · [多用户演练](../administration/multi-user.md)

假设分析师要查询订单，调度器负责刷新，运维人员需要审计和终止异常查询。迁移前先从现有服务导出**不含凭据**的角色配置和权限要求。逐条记录谁可以做、谁必须被拒、由哪个服务强制执行。以下对照 Trino 484 和本手册同版的 NovaRocks。实际镜像、外部策略、客户端和资源保护需要在目标部署中复验。

## 分开核对三次身份

| 现有要求 | NovaRocks 能做到什么 | 迁移验证和停止条件 |
|---|---|---|
| [OAuth2 / OIDC](../security/README.md#oauth2-作业与预置访问令牌) 登录 SQL | FE 提供浏览器回调和轮询，也接受作业的访问令牌 | 先按 A1 核对实际端点，再按 [A2](clients.md) 验证到期后的请求和原查询 |
| 网关代理或连接池切换用户 | [SET SESSION AUTHORIZATION](../sql-statements/set-session.md#切换后续语句的用户) 由驱动保存授权用户。JDBC 的 `sessionUser` 优先于 `user` 作为原始用户名。两项均未配置时，第二次 SET 按本次有效用户判权 | 在同一连接依次核对成功切换、被拒后身份不变和 [RESET](../sql-statements/reset-session.md#恢复连接身份) 后的 `current_user` 与 `current_groups()`。无法确认恢复就弃用连接。另查外部目录账号 |
| Iceberg REST 服务使用 OAuth2 或按用户传递会话 | 各角色配置 [REST 认证](../connectors/iceberg/catalog.md#rest-认证)。搭配 `iceberg.rest-catalog.security=OAUTH2` 时，[会话模式](../configuration/connector-keys.md#icebergrest-catalogsession)默认共享服务身份，选 `USER` 可按用户交换令牌 | 验证目录能分别识别直接读者和视图定义者。`USER` 可配目录签发的存储凭据，各角色仍须独立取得等价授权，见 [A4、A5](lake.md) |
| [S3 按用户或位置选凭据](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/object-storage/file-system-s3.md#security-mapping) | `s3.security-mapping.enabled` 只能保持 [false](../storage/properties.md#s3security-mappingenabled)，不执行原来的逐用户、逐前缀映射 | 分别验证 FE 和所有 BE 对[目标前缀的读写](../storage/verify.md)。角色能读文件不能证明用户之间隔离。需要原有逐用户 IAM 授权时，缺少等价控制就停止 |

## A1 确认认证配置由谁使用

将以下片段合入已启用 HTTPS 的 FE 的 `config.properties`。仅 FE 使用 SQL OAuth2。Worker 保留原有的受保护监听和内部认证。为 `analytics` 启用授权码和 Client Secret Basic，登记 `https://sql.example.com/oauth2/callback`，通过秘密管理服务注入环境变量。示例将 `proxy@example.com` 映射为 `proxy`。

```properties
http-server.authentication.type=OAUTH2
http-server.authentication.allow-insecure-over-http=false
http-server.authentication.oauth2.issuer=https://id.example.com
http-server.authentication.oauth2.client-id=analytics
http-server.authentication.oauth2.client-secret=${ENV:SQL_OAUTH_CLIENT_SECRET}
http-server.authentication.oauth2.scopes=openid,email
http-server.authentication.oauth2.principal-field=email
http-server.authentication.oauth2.user-mapping.pattern=^([^@]+)@example[.]com$
```

在各角色的隔离配置目录运行 `bin/launcher run --etc-dir /etc/trino --print-config --format json`，替换目录路径。按 `required_changes` 核对来源与键，再核对启动时的发现结果及首次登录。失败时恢复原配置，保留原入口。

- 按[配置参考](../configuration/http-keys.md)检查 `http-server.authentication.oauth2.` 下的属性。`oidc.discovery` 默认开启。`auth-url`、`token-url` 和 `jwks-url` 分别覆盖发现值，关闭发现时三项都必填。`end-session-url` 只在关闭发现时可选，发现模式下显式设置应报未使用。仅 SQL 登录时不会访问退出地址。
- `scopes` 默认为 `openid`，`principal-field` 默认为 `sub`。示例要求 IdP 发放 `email`。有效的 UserInfo 地址优先，`oidc.use-userinfo-endpoint=false` 时在本地验证 JWT。浏览器与作业账号都要验证。认证方式和目录模式都不能用 SQL 会话属性改写。

## A3 在同一连接中验证授权拒绝

用[客户端示例](clients.md)以 `proxy` 认证，设原始用户 `alice`。按[访问规则](../security/access.md)允许原主体设置所需用户，允许 `proxy → alice`、`alice → reporter`，拒绝 `alice → admin`。按组分配权限和资源组。给 `east` 组加 `region = 'east'` 行过滤，给 `reports` 组的 `amount` 列加 `CAST(NULL AS BIGINT)` 掩码。SQL 允许两人列出 `east_notes`，由目录决定可见性。

在隔离副本上预置 `orders(order_id BIGINT, region VARCHAR, amount BIGINT)`，仅含 `(101, 'east', 80)` 和 `(102, 'west', 120)`。分别用 [NONE 和 USER](lake.md) 执行以下脚本。使用不同目录或库隔离副本时，统一替换限定名。JDBC 捕获预期拒绝后在原连接继续执行。

```sql
SELECT current_user, current_groups();
SHOW TABLES FROM lake.sales;
SELECT order_id, amount FROM lake.sales.orders ORDER BY order_id;
SET SESSION AUTHORIZATION 'reporter';
SHOW TABLES FROM lake.sales;
SELECT order_id, amount FROM lake.sales.orders ORDER BY order_id;
SET SESSION AUTHORIZATION 'admin';
SELECT current_user, current_groups();
RESET SESSION AUTHORIZATION;
SELECT order_id, amount FROM lake.sales.orders ORDER BY order_id;
```

| 检查点 | 预期结果 |
|---|---|
| 首次读取 | `alice` 属于 `east`，仅有 `(101, 80)` |
| 切换成功 | `reporter` 看到 `(101, NULL)`、`(102, NULL)`，金额仍为 BIGINT |
| 切到 admin 被拒 | 下一句仍为 `reporter` 和 `reports`，不得得到身份变更头 |
| [RESET](../sql-statements/reset-session.md#恢复连接身份) 后 | 恢复 Alice 的结果。归还连接前再查用户与组，无法确认就弃用连接 |

按原查询 ID 核对每句的所有者、资源组、查看和终止权限。排队时原组固定，执行 [SET](../sql-statements/set-session.md#切换后续语句的用户) 时按当时的策略检查目标。另以 Alice 认证，在三条新 JDBC 连接依次 SET 到 reporter、再到 analyst、最后 RESET。允许 Alice 代理两人，拒绝 reporter 代理 analyst。仅配 `user=alice` 或仅配 `sessionUser=alice` 时第二次切换应成功，两项都省略时应被拒且仍为 reporter，三者 RESET 后都回到 Alice。原始用户按 `sessionUser`、`user`、本次有效用户的顺序确定。

## A7 网页显示的用户能做什么

安装[原版 484 网页](../administration/web-ui.md)。省略 `web-ui.authentication.type` 时，SQL 列表中有 PASSWORD 就选 FORM，否则取首项。可单独为网页显式选用 JWT 或 OAUTH2。先在独立浏览器中分别检查以下两种方式，再验[公开路径](cutover.md)。

- [JWT](../security/web-ui-jwt.md) 由可信代理逐请求提供。Trino 484 的登录信息取决于表单会话，只有 Bearer 时可显示未登录。NovaRocks 的 HTTPS 页面显示本次验证的映射名，合法 Bearer 再提交登录表单也会得到 403，无表单 Cookie。换 Bob 后立即按 Bob 检查下一次请求，核对 `/ui/auth/info`，重载后再看页眉。撤去令牌应为 401。退出时还要结束代理会话。
- [OAuth2](../security/web-ui-oauth2.md) 双开时 CLI 或 JDBC 登录还会让浏览器登录网页。**浏览器回调 400 时客户端结果可能已交付。** 先核对驱动结果、查询登记和实际写入。菜单退出清理网页 Cookie，可跳转 IdP。提供方会话仍有效时重访可能直接登录。独立 SQL 查询仍在原 FE。
- 分别检查本人、仅可查看他人查询和可终止他人查询的账号。SQL 用户头不能改变网页身份。拒绝原主体设置映射用户时，查询 API 应为 403，组服务不可用时为 503。此时登录信息和已就绪的集群概况仍可返回 200。若出现越权，立即停止公开网页，恢复原代理和访问规则。

## 谁能改数据、查看或取消查询

- **SQL 权限管理。** `GRANT`、`REVOKE` 和 `SET ROLE` 等[不支持](../sql-statements/metadata.md)。需要通过 SQL 发放、委托或撤销权限的应用无法直接切换。不要把文件规则里的权限名当成可运行的授权语句。
- **集中策略。** [Trino OPA](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/security/opa-access-control.md) 和 [Ranger](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/security/ranger-access-control.md) 没有同名的 NovaRocks 访问控制插件。能用[文件规则](../configuration/http-keys.md#系统授权)表达的固定规则可单独迁移。依赖远程决策、撤销时效、审计或策略版本一致性时需另证。规则加载失败、变更前已开始的语句也要检验。
- **行过滤和列掩码。** 按[两层权限](../security/access.md#行过滤与列掩码)验证不同用户查到的行、掩码值和错误。另测元数据、历史、原始变更、物化视图及删除动作。尤其要核实 `TRUNCATE TABLE` 和 `table_changes`，仅比较普通 SELECT 会漏掉不可见行被清空或披露的风险。
- **查询所有权。** 对照 [Trino 的文件权限](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/security/file-system-access-control.md)和[两人互查练习](../security/access.md#通过原查询-id-验证查询权限)。验证 EXECUTE、VIEW、KILL 以及管理读取。默认能查看其他人的查询时，先限制详情和取消操作，再开放共享入口。

## 同名参数会不会生效

先查[同版部署矩阵](../configuration/config-support.md)和[会话索引](../configuration/session.md)。在独立配置副本上分别运行 FE、BE 的[预检](../configuration/roles.md#验证角色配置)。再用新连接执行 `SHOW SESSION`，核对 Value 和 Default。已识别、能设置、会改变实际行为是三件事。

| 按原名查 | 当前判断 | 业务影响 |
|---|---|---|
| `task.concurrency`、`task_concurrency` | 两端接受 4，3 校验失败。会话请求优先，普通扫描路数另定 | [同一连接验证](cutover.md)。不能用 SHOW SESSION 的变化证明并行度变化 |
| `query.max-run-time`、`query_max_run_time` | 有效。会话确定后按总时限约束，含排队和等待计算节点 | 比较[时限](../configuration/session-usage.md#query_max_run_time)、排队时间与终页。等待可能耗尽可执行时间 |
| `query.max-execution-time`、`query_max_execution_time` | 不支持，合法的会话时长 `'1s'` 也被拒 | [Trino 的执行时限](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/properties-query-management.md#querymax-execution-time)排除规划和排队。改成总时限会提前终止部分请求 |
| `query.max-cpu-time`、`query.max-scan-physical-bytes`、`query.max-write-physical-size` | 显式配置被拒。会话形式 `query_max_cpu_time`、`query_max_scan_physical_bytes`、`query_max_write_physical_size` 也不支持 | 观察到 CPU 或物理输入统计无法代替强制限额。依赖上限保护成本或租户的作业须先具备等价保护 |
| `query.max-memory`、`query.max-memory-per-node` | 有条件支持。分别核对[集群查询内存](../administration/resources.md#集群查询内存)和 [Worker 内存](../administration/resources.md#worker-内存配置) | `query.max-memory-per-node` 虽有双角色声明，FE 显式设置仍会被拒。各进程、集群和资源组的预算分开核算 |

原来由 [Session property manager](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/session-property-managers.md) 按请求应用默认值时，**不能直接带入 `session-property-config.properties`**。目标角色发现该插件文件会拒绝配置。Trino 可合并多条命中的默认值规则，后者覆盖前者。NovaRocks 的[部署默认值、会话设置](../configuration/lookup.md#先判断改动针对谁)和[文件授权](../security/access.md#系统规则和目录规则)能解决不同问题，授权不会给请求自动填值。若业务允许调用方自行指定，再比较原值、重置值和未携带设置的新连接。

## 选组、排队与资源保护

按下列步骤迁移 [Trino 资源组](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/resource-groups.md)配置。先只放隔离流量，避免新配置意外解除原来的限制。

1. 无文件时，单个 FE 下的 `global` 按 FIFO 排队。启用[文件资源组](../administration/resources.md#启用文件资源组)后，`query.max-concurrent-queries` 和 `query.max-queued-queries` 仍校验但不再限流。把需要的总并发与等待上限显式写在共同父组。多个根组独立。
2. 以实际驱动重放代表性的只读请求。核对[首条匹配、标签、估计值和动态路径](../administration/resources.md#为什么请求进了这个组)。用相同用户同时提交两条查询，按原 ID 看 `resourceGroupId`、`nova.queuedAt` 和 `nova.grantedAt`。再查满队拒绝和取消后的释放。
3. 逐层核对 `hardConcurrencyLimit`、`maxQueued` 和 [CPU、物理扫描限额及恢复周期](../administration/resources.md#配置-cpu-与物理扫描配额)。保留 `softCpuLimit`、`hardCpuLimit`、`hardPhysicalDataScanLimit` 和对应顶层周期。客户端估计值仅用于匹配。
4. 保留 [`softMemoryLimit`](../administration/resources.md#按组内存决定能否启动)。文件组省略等同 100%，仍会阻止超线时的新启动。用实际 worker 池容量和成员缺测记录核对。NovaRocks 在领取名额后等待所需 worker，这段时间占用名额，单独排查。
5. 将 `jmxExport` 开启组的监控迁到 [coordinator 指标](../administration/resources.md#导出组统计)。验证查询查看和管理读取两种授权。按进程重新匹配组编号，不能直接复用 MBean 名、启动间隔或衰减窗口的告警。
6. 切回默认模式时，在 coordinator 移走 `resource-groups.properties`，保留 JSON，预览后重启。核对 `global`、默认并发与队长，确认没有组内存来源或组导出。若回到只支持部分字段的旧程序，另存配置副本，按目标版本支持范围预览，先评估移除限制对业务的影响。

## 故障、诊断与部署

| 原来依赖的能力 | 能保留什么 | 缺少什么 |
|---|---|---|
| [Web UI](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/web-interface.md)、查询历史与审计 | 安装原版[网页界面](../administration/web-ui.md)查看集群、查询、执行计划、阶段性能和 Task 明细，长期记录使用[系统表](../sql-statements/system-tables.md)、[查询详情和保留条件](../administration/queries.md#查询详情与历史)、[指标](../administration/observations.md)和角色日志 | 部分图形展示有限制，节点内存口径与 JVM 不同，见[差异](../administration/web-ui.md#与-trino-484-的差异)。FE 内存历史会裁剪，重启后不能据此还原完整审计链 |
| [HTTP event listener](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/event-listeners-http.md) | FE 检查 `event-listener.config-files` 选中的文件。可读的事件插件文件显示 `active-no-effect` | 不向 `http-event-listener.connect-ingest-uri` 投递查询事件。需要接收方留存时，必须实际核对外部记录和缺失处理 |
| [容错执行](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/fault-tolerant-execution.md)，`retry-policy=QUERY` 或 `TASK` | 有效的同页重取和协议重放保留原查询身份。等节点恢复后可以重新提交只读请求，可能读到新快照 | 不支持这些重试策略。参与计算的 worker 退出导致失败时，[原请求不会自动重算](../administration/queries.md#单次执行与重提)。先核对[写入是否已提交](../connectors/iceberg/lake-publication.md#不确定提交)，禁止靠重试猜结果 |
| [溢写](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/spill.md) | 用实际峰值和失败场景核对内存预算和并发 | 部署键 `spill-enabled` 和会话属性 `spill_enabled` 都不支持。不能把本地缓存、磁盘空间或结果分页视为可用的算子溢写 |
| [Kubernetes 与 Helm](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/installation/kubernetes.md) | 以[渲染后的角色目录](../administration/launcher.md#从-trino-484-迁移)为起点，逐角色检查配置、镜像入口、证书、挂载、READY 和发现地址 | 配置通过不证明原 chart 可直接运行。需单独验证探针、`preStop` 下线权限、排空和容器终止期限。这里未实测实际 Kubernetes 环境 |

切换前同时保留源端规则和目标端验证记录。若权限收窄或放宽、审计链断开、硬上限失效或失败恢复方式变化，先停在隔离环境。把受影响账号、查询 ID、错误和清理结果交给相应服务负责人，排除差异后重验。
