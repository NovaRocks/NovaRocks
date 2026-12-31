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

# 查询队列、内存与通信资源

[资源等待实操](queue.md) · [用两个身份验证排队](multi-user.md) · [内存和压力的恢复判断](recovery.md)

[集群运维](README.md) · [安全配置](../security/README.md)

## 默认资源组与语句排队

在 coordinator 的 `config.properties` 设置以下两个可选项。示例使用默认值。

```properties
query.max-concurrent-queries=1000
query.max-queued-queries=5000
```

两项均接受 1 到 2147483647 的整数。未部署 `resource-groups.properties` 时，一个 coordinator
的所有客户端语句共用 `global` 组，按先到先服务（FIFO）排队。启用[文件资源组](#启用文件资源组)后，
这两个参数仍须合法，但不再限制任何组，即使文件里的根组也叫 `global`。

两种模式都只为原语句申请一次名额。首次 GET 前不占位，准备、选组、处理会话属性与授权后才申请。
获准后再查表和规划。等待时间计入原语句期限，超时报 `EXCEEDED_TIME_LIMIT`（131075）。
[等待 worker 上线](#等待-worker-上线)时已占运行位，缺少 worker 时先核对可用台数及语句要求。

尚有未发布行时，停读会阻止继续拉取。HEAD 和同页重放可以维持联系。
最后一行发布且根结束与业务结论都已确定时归还名额。客户端继续取到终页，核对最终状态、
统计和会话效果。大于分页目标的合法单行可以独占一页，物理内存和格式限制仍然生效。
会话命令、读写和 SQL `CALL system.runtime.kill_query(...)` 都参与准入，满队时也可能被拒。
沿原 SQL 端点以有权操作该查询的身份调用 `PUT /v1/query/{id}/killed`（正文为原因）
或 `DELETE /v1/query/{id}` 可以独立申请取消。等待者实际出队才释放等待位。
取消回执不能证明所有远端工作已退出或已提交的写入已撤回。

## 启用文件资源组

只在 coordinator 部署。下例允许交互查询和批处理各运行一条，合计最多再等两条。
从安装根执行，假设已有可用的 coordinator 配置目录 `etc`。自定义目录时，把两个文件放在同一
`--etc-dir` 下。`etc/` 前缀指向该目录，其他相对路径从[数据根](launcher.md#数据目录与日志)解析。

在 `etc/resource-groups.properties` 中指定管理器和文件。

```properties
resource-groups.configuration-manager=file
resource-groups.config-file=etc/resource-groups.json
```

将以下内容保存为 `etc/resource-groups.json`，使用不带 BOM 的 UTF-8。

<!-- example:resource-groups -->
```json
{
  "rootGroups": [{
    "name": "global",
    "hardConcurrencyLimit": 2, "maxQueued": 2, "schedulingPolicy": "fair",
    "subGroups": [
      {"name": "interactive", "hardConcurrencyLimit": 1, "maxQueued": 2},
      {"name": "batch", "hardConcurrencyLimit": 1, "maxQueued": 2}
    ]
  }],
  "selectors": [
    {"source": "jdbc.*", "group": "global.interactive"},
    {"group": "global.batch"}
  ]
}
```

用与服务相同的身份和环境预览。预览只检查配置，不启动服务。

```bash
bin/launcher run --etc-dir etc --print-config --format json
```

确认 `outcome` 为 `prepared`，在 `roles[].plugins` 查找 `id` 为 `resource-groups` 的记录。
coordinator 启用文件时 `state` 为 `active`，上面两个默认组参数在 `roles[].properties` 中的
`status` 为 `accepted-no-effect`。未部署 properties 时插件状态为 `absent`，worker 为 `not-applicable`。
预览或启动失败时按[配置诊断](../configuration/lookup.md#发布静态改动)修正，不会自动改用默认组。

预览通过后[重启 coordinator](launcher.md#管理进程)。运行期间不重新读取配置，修改任何一份都要重启。
分别以 `X-Trino-Source: jdbc-demo` 和 `X-Trino-Source: batch` 提交 `SELECT 1` 并取完页面。
按原查询 ID 查看[查询详情](queries.md#查询详情与历史)，`resourceGroupId` 应分别为
`["global","interactive"]` 和 `["global","batch"]`。撤销时移走 `resource-groups.properties`，
核对两个默认组参数并预览，确认插件为 `absent` 后再重启。单独保留 JSON 不会启用文件模式。
进程重启后重新创建运行组。

### 为什么请求进了这个组

在独立副本里把上面两条选择器对调。预检仍能通过，但重启后两种来源都会进入 `global.batch`。如果希望 JDBC 走交互组，恢复上面的顺序。调试时固定用户和 SQL，逐次只换一个请求头，在[同一查询的详情](queries.md#查询详情与历史)核对路径。

同一个选择器的条件须**全部满足**。选择器之间只使用第一条命中的规则。下表中的正则均匹配整个值，空正则与省略条件相同。

| 条件 | 用哪个值匹配 | 容易混淆的情形 |
|---|---|---|
| `user`、`userGroup` | 有效用户和其所属组。至少有一个组匹配才满足组条件 | 组列表为空时即使写 `.*` 也不满足组条件 |
| `originalUser`、`authenticatedUser` | 分别看原用户、认证映射后的用户名 | 代理场景须区分这两者与有效用户，先[核对身份链](../security/access.md#查询和管理权限)。认证主体字符串可能不同。未提供认证用户名时按空字符串匹配 |
| `source` | `X-Trino-Source` | 缺来源按空字符串匹配，`^$` 可选中 |
| `clientTags` | `X-Trino-Client-Tags` 中逗号分隔的标签需包含数组内所有值 | 区分大小写，顺序和重复无关。`["bi","BI"]` 不匹配仅含 `bi` 的请求 |
| `queryText` | 初次提交的完整 SQL，含空白 | 预备语句提交 `EXECUTE p` 时匹配这几个字符，末尾多一个空格就不匹配正则 `EXECUTE p` |
| `queryType` | 准备后的语句类别 | 若 p 是查询，`EXECUTE p` 可同时满足上面的正文条件和 `"queryType":"SELECT"`。未分类的语句不满足显式类别条件 |
| `selectorResourceEstimate` | 客户端声明的执行时间、CPU 时间和峰值内存 | 缺少所要求的估计值时不匹配。不能据此限制实际用量 |

`queryType` 可写 `SELECT`、`EXPLAIN`、`DESCRIBE`、`INSERT`、`UPDATE`、`DELETE`、`ANALYZE`、`DATA_DEFINITION`、`ALTER_TABLE_EXECUTE` 和 `MERGE`。客户端能控制来源、标签、估计值和 SQL 文本。用它们分流时仍需[独立核对权限](../security/access.md)，特别是用户可以自行选择来源的入口。

#### 从估计值分流

把第一个选择器替换成下面这条，保留兜底选择器和组定义。用上文步骤预检并重启。在[提交 SQL](../clients/http.md) 的 POST 中使用下面的两个请求头，语句为 `SELECT 1`。

```json
{
  "queryType": "SELECT",
  "clientTags": ["bi", "daily"],
  "selectorResourceEstimate": {
    "executionTime": {"min":"1s", "max":"2s"},
    "cpuTime": {},
    "peakMemory": {"max":"64MB"}
  },
  "group": "global.interactive"
}
```

```text
X-Trino-Client-Tags: daily,bi
X-Trino-Resource-Estimate: EXECUTION_TIME=2s,CPU_TIME=300ms,PEAK_MEMORY=64MB
```

两端都包含在范围内。保持其他值不变，执行时间填 `1s` 或 `2s` 都进交互组。改成 `3s`、去掉 `daily` 或去掉 `CPU_TIME` 任意一项都进批处理组。`"cpuTime":{}` 要求提供该值但不限制范围。请求里的时间估计值按毫秒取整后与边界比较。估计项名称或单位无效时，提交就会失败，不能指望兜底选择器接收。

#### 为每个来源生成组路径

在最初的示例中把子组 `interactive` 的 `name` 改为 `bi-${tool}`，把第一个选择器换成下面这条。组模板和选择器里的名字要逐段相同。

```json
{"source":"jdbc(?:#(?<tool>.*))?", "group":"global.bi-${tool}"}
```

- `jdbc#report` 选中 `["global","bi-report"]`，`jdbc#a.b` 选中 `["global","bi-a.b"]`。捕获值里的点不会再拆段。不同动态子组各有自己的并发和队列，仍共享根组限制。
- `jdbc` 也命中，但可选捕获没有值，路径展开失败，不会退回 `global.batch`。相反，`jdbc#` 捕获的是空字符串，有前缀时可以展开为 `bi-`。若从组模板和选择器同时去掉 `bi-`，整个分段为空，才会展开失败。
- 预定义变量是 `${USER}` 和 `${SOURCE}`。`user`、`originalUser`、`authenticatedUser`、`source` 和 `queryText` 的具名捕获可以提供其他变量。一个选择器里不能重复定义同一变量，也不能引用不存在的变量。后者在预检时即可发现。

不要把可能含敏感值的查询文本捕获到组名，能查看查询详情的用户也能看到实际分段。实验后恢复原始的两个静态子组及选择器，预检、重启，重复两次来源检查。

### 文件可设置的范围

选择器按文件顺序取首个匹配项。`source` 使用[全串正则匹配](../configuration/patterns.md)。
本例第一条匹配以小写 `jdbc` 开头的来源，第二条匹配其余请求。选组使用原请求正文和准备后的类别，
发生在顶层会话属性生效前。命中后若变量展开失败，查询直接失败，不会改用后面的规则。

各根独立。叶组及其所有祖先都还有有效并发名额，且均未触及 [CPU 和扫描硬限](#配置-cpu-与物理扫描配额)时直接启动，即使等待队列已满。
否则每一级都须有 `maxQueued` 余量，语句只在叶组排一次队。等待上限省略或为 0 时不能排队。
只有确实需要且允许排队时才要求 [`query_priority`](../configuration/session-usage.md#query_priority) 为正。

例如交互组和批处理组各运行一条，随后交互请求先排队，批处理请求后排队。父组已有两条等待者，
此时再来一条交互请求会因父组队满被拒。批处理先取完结果并归还时，交互组仍满，后到的批处理先启动。

| `schedulingPolicy` | 父组选合格子组 | 叶组选等待语句 |
|---|---|---|
| `fair` | 按取得资格的顺序轮转 | 先到先服务 |
| `weighted` | 按权重抽取，子组运行数低于自身软并发时大幅提高被选概率 | 按优先级加权抽取 |
| `weighted_fair` | 优先选择运行份额相对权重份额最低的组 | 高优先级先，同值按入队顺序 |
| `query_priority` | 比较直接子组本地最高等待优先级，只有后代在等时按 0 比较 | 高优先级先，同值按入队顺序 |

加权策略下，同级子组的 `schedulingWeight` 应全部填写正整数或全部省略，默认 1。
`softConcurrencyLimit` 默认取本组硬并发，只影响 `weighted` 的抽取权重。
省略策略时采用 `fair`，但父组为 `query_priority` 时子组会继承该策略，显式指定其他策略会在首次建组时冲突。
建议只向叶组分流。运行组按实际名称分段共享首次成功的配置，挂接子组后父组不再接受直接提交，
即使这次子组配置失败也一样。动态名称越多，进程保留的组越多。

预览和启动都会检查所有组，包括选择器未引用的组。以下可选字段写 `null` 等同省略。

| 字段 | 当前行为 |
|---|---|
| `hardCpuLimit`、`softCpuLimit` | 设置 CPU 硬限须在文件顶层写 `cpuQuotaPeriod`。软限可省略，填写时须有硬限且按舍入前的时长比较不能超过硬限 |
| `hardPhysicalDataScanLimit` | 设置物理扫描硬限须在文件顶层写 `physicalDataScanQuotaPeriod` |
| `softMemoryLimit` | 字节量（如 `"24GB"`、`"0B"`）或 0% 到 100% 的比例（如 `"80.5%"`）。省略等同 `"100%"` |
| `jmxExport` | 布尔值。默认 `false`。只控制本级实际组的统计导出，父子互不继承 |

### 按组内存决定能否启动

例如在共同父组写入 `"softMemoryLimit": "80%"`。三台 worker 各有 10 GiB 查询池，父组软线为 24 GiB。
两条运行语句分散在这些进程上，一共用了 25 GiB。即使两个叶组各自都有余量，新语句也要等。
刷新后合计降到 **24 GiB 或更低**，并发和配额都允许时，coordinator 可以直接唤醒等待者。
达到等待上限再提交会报队满。运行中的语句继续执行，查询硬限和集群低内存取消仍单独生效。

- 比例按集群查询池总容量换算，每一级都使用同一个基数。首次配置实际组时舍去不足一字节的部分。
  后续容量通知按最近整字节取整，半字节向上。即使总容量相同，新通知也可能让已有组相差一字节。
  固定字节数不随容量变化。零软线允许当前用量为零时启动。
- coordinator 按原语句汇总各 worker 报告的执行余额，负值按零计。内部计算随原语句计入。
  归还运行名额会扣除这条语句的当前余额。内存采样约每秒一次，调度作业在每轮结束约 100 ms 后复核。
  多条语句可能在新用量可见前启动。客户端估计值不预扣余额。
- 报告失败时，仍连续在册的进程保留最近一次成功的容量和明细。尚无成功报告的进程暂不贡献。
  排空中的进程仍可贡献，成员离开会提前触发更新，重入要等新的成功报告。
  有管理读取权限时，在 `/novarocks/v1/cluster` 的 `resource_group_memory` 核对已应用版本、
  进程、成员代次、`retained` 和 `lastSuccessAgeMillis`。缺测时可能长时间等待，也可能低估用量。

### 查看排队和授予原因

有权查看原查询时，读取 `GET /v1/query/{id}?pruned=false`。路径见 `resourceGroupId`。
`nova.resourceGroupBlocked` 保存首次阻塞，`nova.resourceGroupCurrent` 反映仍占位的当前路径，
`nova.resourceGroupGrant` 保存授予前的每一级用量与限制。`lastRelief` 表示最后解除的限制，
与实际推进选择的 `source` 可能不同。按同一 coordinator 的 `sequence` 关联。检查队满时也要看每级等待上限。

标准排队时间从申请名额起算，到领取名额或先发生的失败为止。原期限胜出时截止到该期限。
授予后未领取的活跃语句仍显示 `QUEUED`，此时已经占用运行位。新页的 `stats.queuedTimeMillis`、
详情的 `queryStats.queuedTime` 和系统表的 `queued_time_ms` 按这一口径取值。尚未申请时为零。
已发页重放保留原值。`nova.resourceGroupWaitMillis` 单独记录从实际入队到出队的时间，
直入为零。可用 `queuedAt`、`dequeuedAt`、`grantedAt`、`claimedAt`、`releasedAt` 核对。
领取之后等待 worker 会占运行位，不再增加这两段时间。

### 导出组统计

对需要观察的组设置 `"jmxExport": true`，重启后让查询命中该组。使用有管理读取权限的身份抓取
coordinator 的 `/metrics`。指标前缀为 `novarocks_coordinator_resource_group_`，
标签 `group_id` 与有权查询详情中的 `groupId` 对应。编号只在该 coordinator 进程内有效。
重启会更换编号并重置累计值。未创建的组没有序列。动态路径越多，抓取消耗及时间序列数越大。

| Trino 484 组属性 | 指标后缀和含义 |
|---|---|
| StartedQueries | `started_queries_total` 每次授予沿叶到根各加一，未领取就撤回仍保留一次。单纯入队、拒绝、归还和重放不增加 |
| SchedulingWeight、SchedulingPolicy | `scheduling_weight` 是生效权重，默认 1。`scheduling_policy_info` 的 `policy` 表示生效策略，包括上级要求的策略 |
| RunningQueries、QueuedQueries | `running_queries`、`queued_queries` 为占用的名额数，父级含未导出的后代 |
| WaitingQueuedQueries | `waiting_queued_queries` 在叶组等于队长。父组仅汇总可运行的直接子组，每项取子树队长与剩余硬并发中的较小值 |
| SoftConcurrencyLimit、HardConcurrencyLimit、MaxQueuedQueries | `soft_concurrency_limit`、`hard_concurrency_limit`、`max_queued_queries` 为名额数 |
| MemoryUsageBytes、SoftMemoryLimitBytes | `memory_usage_bytes`、`soft_memory_limit_bytes` 为已应用用量与软线，单位为字节 |
| CpuUsageMillis、SoftCpuLimitMillis、HardCpuLimitMillis | `cpu_usage_milliseconds`、`soft_cpu_limit_milliseconds`、`hard_cpu_limit_milliseconds` 为已耗额度与限额，单位为毫秒 |
| PhysicalInputDataUsageBytes、HardPhysicalDataScanLimitBytes | `physical_input_data_usage_bytes`、`hard_physical_data_scan_limit_bytes` 为已耗额度与限额，单位为字节 |
| CpuQuotaGenerationMillisPerSecond、PhysicalDataScanQuotaGenerationBytesPerSecond | `cpu_quota_generation_milliseconds_per_second`、`physical_data_scan_quota_generation_bytes_per_second` 为每秒恢复的毫秒数或字节数 |

未配置的 CPU、扫描限额及恢复速率没有对应序列。只提供上述指标，不提供 JMX MBean、
`TimeBetweenStartsSec` 或衰减窗口。关闭导出后有查看权限的用户仍可查看原查询的组诊断。

### 配置 CPU 与物理扫描配额

**归还名额时，已经消耗的配额仍要按时间恢复。** 即使组里已经没有语句在运行，下一条语句也可能排队。
限额只影响新授予的许可，不暂停或取消已获准的语句。各 coordinator 独立计量，重启后已耗量从零开始。

沿用上面的 properties，将 `etc/resource-groups.json` **替换**为下例并重新预览、重启。
本例把所有请求送到 `global.batch`，在父组限制 CPU，在子组限制扫描。

```json
{
  "cpuQuotaPeriod": "4s",
  "physicalDataScanQuotaPeriod": "6s",
  "rootGroups": [{
    "name": "global",
    "hardConcurrencyLimit": 4, "maxQueued": 4,
    "softCpuLimit": "2s", "hardCpuLimit": "4s",
    "subGroups": [{
      "name": "batch",
      "hardConcurrencyLimit": 4, "maxQueued": 2,
      "hardPhysicalDataScanLimit": "12MB"
    }]
  }],
  "selectors": [{"group": "global.batch"}]
}
```

每条语句的线程 CPU 汇总后四舍五入到毫秒，物理扫描量按读者新取得的文件字节计算，包含[文件缓存](#文件系统缓存)命中。
同一读者复用已持有的字节不会重复扣减。预读后未交给读者的数据不占用扫描额度。

设了 `task.cpu-timer-enabled=false` 的 worker 不贡献 CPU 时间，CPU 配额会因此少扣。使用 CPU 配额时，在所有 worker 上保持默认的 `true`。只关闭 [`task.per-operator-cpu-timer-enabled`](../configuration/query-keys.md#taskper-operator-cpu-timer-enabled) 不影响配额。

例如两次独立查询各取得相同的 64 KiB，冷读与热读各消耗 64 KiB 的扫描额度。
用 `EXPLAIN ANALYZE VERBOSE` 查看扫描节点的 `bytesReadFromCache` 和 `bytesReadExternally`。
完全命中时，前者可以是 64 KiB，后者为零。回源量包含已完成但未消费的预读，可能超过物理扫描量。
`unavailable` 表示缺少完整统计。详见 [ADR-0453](../../../../adr/ADR-0453-count-physical-input-at-reader-delivery.md)。


每个维度全文件共用一个恢复周期，只写周期不启用限额。周期先四舍五入到毫秒。
周期为正时，每级用自己的硬限除以周期秒数后舍去小数，每秒最少恢复一个单位。
若周期舍入为零且硬限为正，每个整秒都会清空该维度的已耗量。例中父组每秒恢复 1,000 ms CPU，
子组每秒恢复 2 MiB 扫描量（配置中的 `MB` 等于 1,048,576 字节）。
已耗量可以超过硬限，最低降到零，空闲时不积攒额外额度。

coordinator 每轮先按已经过去的完整秒数恢复，再读取运行语句的用量，补入新增部分并调度等待者。
不足一秒的时间留到后续轮次。每轮结束后再等 100 ms，采样、传输和调度还会增加延迟。
下表假设前三个事件发生在同一个整秒内，之后没有新请求或取消。

| 事件 | 父组 CPU 已耗 | 子组扫描已耗 | Q2 的状态 |
|---|---:|---:|---|
| 已计入 Q1 的用量，Q2 到达 | 4,000 ms | 12 MiB | 两项恰达硬限，排队 |
| Q1 归还，最后补入 300 ms 和 2 MiB | 4,300 ms | 14 MiB | 并发位已空，仍等待 |
| Q1 的 Task 迟报 20 ms CPU | 4,300 ms | 14 MiB | 归还后不再计入组 |
| 恢复 1 秒 | 3,300 ms | 12 MiB | 父组允许并发 1 条，子组仍达扫描硬限 |
| 累计恢复 2 秒 | 2,300 ms | 10 MiB | 父组允许并发 3 条，子组也放行，Q2 自动启动 |

同一增量从子组逐级计到根。即使子组没有 CPU 限额，CPU 增量仍计入父组。
未设硬限的维度在本级不阻塞，逢整秒清零。因此第一次恢复后，父组的扫描已耗和子组的 CPU 已耗均为零。

#### 判断还有几个并发名额

任一硬限达到或超过就阻止新增。未配置 CPU 软限或已耗低于软限时，使用配置的硬并发 `H`（`hardConcurrencyLimit`）。
从 CPU 软限开始、到硬限之前，有效并发随已耗量上升而分档降低。本例中，CPU 已耗为
1,999、2,000、3,000、3,999 ms 时，父组分别允许并发 4、3、2、1 条。软硬限相等时没有折减区间。
运行数须低于有效并发才能新增，排队上限不变。

**硬并发为 0 时也要检查软限。** 时长在首次建组时四舍五入到毫秒，`0.4ms` 会变成 0 ms。
沿用 Trino 484 的计算规则，软限到硬限之间至少保留一个名额。若 `H = 0`、软限为 `0.4ms`、
硬限为 `1s`，空组就处在这个区间，其他条件允许时第一条语句可以启动。
区间外 `H = 0` 不允许新增。CPU 硬限舍入为零或扫描硬限为零时，空组也已达到硬限。

#### 判断后继为何能提前启动

归还只重读本次申请。假设同组硬并发为 2，只配了 4 s 的 CPU 硬限，Q1、Q2 正在运行，Q3 等待。
上轮已计入 Q1 的 3,500 ms 和 Q2 的 0 ms。下一轮前，coordinator 收到 Q1 的累计值 4,000 ms，
此时 Q2 以零增量归还。准入器仍按 3,500 ms 判断，Q3 立即取得空位。
下一轮刷新或 Q1 自己归还时才补入 500 ms，Q3 继续运行。

即使没有语句归还，刷新期间也可能出现短暂的空位。额度恢复立即生效，随后才读取和补入新增用量。
此时新请求可能比队中等待者先取得许可。已授予的许可不会因补入用量而撤销。

**回退配置**时，若目标版本支持文件组但不支持这两种配额，从所有组移除 `softCpuLimit`、
`hardCpuLimit` 和 `hardPhysicalDataScanLimit`。可同时移除两个周期。用目标版本重新预览，确认通过后再重启。

### 按查询 ID 排查拒绝

文件模式的准入错误只描述原因，避免把组名里的 SQL 捕获写入错误和日志。
通过原查询 ID 在有查看权限的详情或 [`system.runtime.queries`](../sql-statements/system-tables.md#systemruntimequeries)
中查所选路径。详情字段为 `resourceGroupId`，系统表列为 `resource_group_id`。分段数组中的点号可能属于名称，不能把各段拼起来再拆分。

| 终页错误 | 核对内容 |
|---|---|
| `QUERY_REJECTED`（31） | 没有匹配的选择器，无路径。检查规则顺序、来源与请求条件 |
| `GENERIC_INTERNAL_ERROR`（65536），缺少捕获或展开为空段 | 规则已命中但路径生成失败，无路径。检查可选捕获和组模板 |
| `GENERIC_INTERNAL_ERROR`（65536），`Resource group quota duration exceeds the millisecond range` | 预览通过后，首次创建实际组时使用的时长仍可能超出毫秒表示范围。运维人员按配置来源核对命中模板的 CPU 限额和文件顶层对应周期。内部诊断保留字段位置和可用的文件来源，客户端错误不展示本机路径、捕获值或动态组名。此错误不计队满 |
| `GENERIC_INTERNAL_ERROR`（65536），已显示路径 | 检查父组是否仍有本地等待者、子组策略是否冲突，或入队时优先级是否非正 |
| `INVALID_RESOURCE_GROUP`（65561） | 直接提交到了已经挂接子组的组 |
| `QUERY_QUEUE_FULL`（131074） | 从所选叶组向上检查每一级等待上限。详情仍显示所选叶组，即使满队的是祖先 |

默认模式队满提示 `Too many queued queries for resource group 'global'`。
文件模式固定提示 `Too many queued queries for the selected resource group`。
[语句拒绝指标](metrics-migration.md#语句准入拒绝)按原决定计数，不能用同一个错误码推算增量。

## 等待 worker 上线

需要 worker 计算的语句会在规划之前确认可用台数。台数不够时语句等待，不立即失败。在 coordinator 的 `config.properties` 设置以下两个可选项，示例使用默认值。

```properties
query-manager.required-workers=1
query-manager.required-workers-max-wait=5m
```

单个会话可以用[会话属性](../configuration/session.md) `required_workers_count` 和 `required_workers_max_wait_time` 覆盖它们。不想等待时，把最长等待设为 `0s`。

- **报错。** 等满时长仍不够时返回 `GENERIC_INSUFFICIENT_RESOURCES`（131072），并写明要求台数和当时台数。等到之后 worker 又全部离开时返回 `NO_NODES_AVAILABLE`，重新提交即可。
- **占用名额。** 等待发生在语句获准之后，会占用叶组及每一级祖先的运行名额，也计入 `query.max-run-time`，但不计入规划时间。
- **不等待的语句。** 普通 EXPLAIN、DDL、会话命令和只改元数据的语句不需要 worker。只查系统表、`information_schema` 或 Iceberg 元数据表的查询只要求 1 台。
- **对计划的影响。** 优化器按等到时的台数估算代价。集群重启后先到的语句可能只看到 1 台。想让计划至少按几台估算，就把 `query-manager.required-workers` 设为几。

## 本地终止期限

在 coordinator 和 worker 各自的 `config.properties` 中配置。下面是默认值。

```properties
task.termination-timeout=1m
```

采用 Trino 时长语法，支持 `ns`、`us`、`ms`、`s`、`m`、`h`、`d`。最小值是 `1ms`，换算到毫秒之前就会拒绝 `0.9ms`。用 `bin/launcher run --etc-dir DIR --print-config` 和启动日志核对各角色的生效值。旧程序可能拒绝显式设置该键，回退前核对对应版本的支持矩阵。

- coordinator 在失败或取消之后限制本地等待。计时从最早胜出的原因开始，已有更早的清理截止点或排空期限就取早。远端清理的重试窗口由 `query.remote-task.max-error-duration` 给出，增加本地等待时间不能延长已开始的远端清理。到点可以归还原许可，未退出的工作由原任务或回收器继续处理。
- 已成功结算的语句在残余已交接且进入本地清理后才开始计时。超期的本地 GC 不改写成功结果。正常分页、慢客户端产生的背压和单纯的远端等待不触发这项计时。
- worker 分别观察停止中的 Task 和节点执行。父项只等待同一个子项时，分离只计子项。到点仍未停止的工作记为已分离，排空不再等待该项。原槽和资源仍可被占用，真实退出前不会据超时生成退休或收敛回执。

`query.max-run-time` 仍决定语句的执行期限，默认 `100d`。`query.client.timeout` 仍限制客户端空闲时间。缩短本地终止期限不会让正常查询更早超时，也不会强制停止线程或撤回已交接的外部操作。出现分离时按[指标与原查询日志](metrics-migration.md#按查询定位)核对实际影响。

## 内部连接与文件描述符

Data 和 Control 使用各自的监听与运行时。连接绑定到准确的进程、端点、方向和通信类别。
握手和首个认证请求受原期限保护。长订阅与短观察分开拨号，同代并发拨号共享结果。
每个实际参与的 worker 进程使用独立的状态订阅。coordinator 对每个 worker 进程固定使用
4 条连接承载长订阅，轮流分配，不限制每条连接上的订阅数。断开其中一条约影响四分之一的订阅，
它们会自动重连。估算文件描述符及认证开销时，还要计入连接换代时新旧连接的重叠。
读取最终 Task 信息、[网页点开的 Task](web-ui.md#打开一个-task) 和参与的运行时过滤器信息走短观察连接。

FE 打开状态流最多等 5 秒。开流后，每次等下一帧最多 5 秒，写者处理上一帧所用的时间不计入静默。
超时后从已应用的书签续接。状态订阅的连续失败窗口由 `query.remote-task.max-error-duration` 设置。
读取查询结果时，断连、超时或暂时不可用会重取同一段，用同一个窗口判断何时放弃。读取超时后换一条连接再试。
建议 BE 的 `task.client.timeout` 明显长于这个窗口，默认是两倍，最小为 `5s`。它与 `task.info.max-age` 没有大小要求，后者只决定结束的 Task 在网页上还能点开多久。两端独立计时，放弃顺序取决于各自观察到的进展。

HTTP/2 保活间隔和超时固定为各 20 秒。间隔与超时之和需要小于
`query.remote-task.max-error-duration`，坏连接才能在 coordinator 放弃查询之前断开并重连。
把该参数调到 40 秒以下时，连接失联可能来不及恢复，查询会失败。
BE 检测到断网后才开始计算无订阅时间。
同一连接的其他查询、连接 PING 和已替换订阅的迟到退出都不能刷新这次参与的活性。
对通过身份和授权核对的访问，worker 记录到达时间。即使更新随后被拒绝，该次访问仍计入。
排队本身不延长期限。检查放弃前，worker 先处理本轮已收到的恢复订阅。
连接、流和实际响应数据各自保留到退出。部署同版角色即可获得 Root 支持，放置仍核对身份、
版本和目录清单。准备线程数、Root 存储及消息设置由实际使用方管理。

部署者按峰值并发、长期订阅、连接换代、目录和存储文件的实际使用设置进程 `RLIMIT_NOFILE`。
服务不提高或预留描述符，也不再按角色核对固定启动下限。监听遇到 `EMFILE` 或 `ENFILE` 后
等待 100 ms 再尝试接受连接，关闭可以打断等待。核对进程和系统的打开文件数以及各连接的
实际寿命，释放占用后用新连接验证恢复。已失败的发起请求仍按原期限和结果处理。

## 内部通信入口容量与观测

每个抓取目标由 `novarocks_node_info{role="coordinator"}` 或
`novarocks_node_info{role="worker"}` 提供本地角色，样本值为 1。共同的测量使用同一指标族。
可按抓取目标的 `job,instance` 关联角色并保留各端的原始样本。

```promql
novarocks_rpc_lane_streams{direction="outgoing",dimension="used"}
  * on (job, instance) group_left(role) novarocks_node_info
```

coordinator 的 `novarocks_worker_registrations` 计全部已登记 Control 地址，
`novarocks_eligible_workers` 单独报告可放置数。按 [指标迁移表](metrics-migration.md) 更新抓取、告警和仪表盘查询。

在 worker 管理端口读取 `/metrics` 或 `/metrics?type=json`。创建或更新变慢时，按请求经过的阶段排查。

1. 在 **RPC 入口**查看 `novarocks_rpc_lane_streams` 的 `incoming` 方向和
   `novarocks_rpc_ingress_slots{class,phase,dimension}` 中的 `control`、`exchange_control` 和 `root_result`。
   对照 `novarocks_rpc_ingress_last_progress_unixtime_seconds`、`novarocks_rpc_ingress_rejections_total`、
   `novarocks_rpc_async_first_poll_lag_seconds` 与 `novarocks_rpc_blocking_queue_wait_seconds`，
   区分入口期限、报文超限、首次调度和阻塞作业等待。`novarocks_rpc_response_backings` 分开统计响应体和底层 DATA 引用。
   `novarocks_rpc_data_jobs` 记录占用位置的数据作业，`novarocks_rpc_data_job_events_total` 的 `full` 只针对
   [受数据作业限制的方法](../configuration/roles.md#配置-worker)。Task 创建和更新不受这项限制。
2. 排查**节点执行队列**时，先确认 `novarocks_worker_node_snapshot_available=1`，再查看 `novarocks_worker_node_resources{resource}`。
   `queued_messages`、`queued_body_bytes` 汇总各节点执行队列内的消息数和正文字节数。
   `oldest_message_millis` 是最老消息已等待的毫秒数，`oldest_update_millis` 是耗时最长的在途更新已用的毫秒数。
   对照 `requests`、`node_executions`、`active_tasks`、`preparing_tasks` 和 `preparing_bytes` 判断影响范围。
   这些读数只供诊断，队列积压不会触发创建或更新回忙。
3. 排查 **Task 准备**时，先确认 `novarocks_task_preparation_snapshot_available=1`，再查看
   `novarocks_task_preparation{resource,dimension}`。在 `dimension="used"` 下，
   `waiting` 和 `queued_positions` 都是排队数，`oldest_wait_millis` 是队首等待的毫秒数。
   比较 `workers` 的 `used` 和 `limit`，判断[准备线程](../configuration/runtime-keys.md#novarocksruntimetask-preparation-max-workers)是否全部忙碌。
   `positions`、`bytes` 包含排队、正在准备和准备失败后仍在回滚的工作。取消尚在排队的准备会立即归还位置和字节。
   `withdrawn` 和 `exited` 使用 `dimension="total"`，分别记录累计撤回数和退出数。

**等待清理时**，按[分离工作](metrics-migration.md#查询停止后仍在运行的工作)核对仍在运行的工作。
`novarocks_execution_quiescence{resource}` 分列执行活动与节点、Root 记录，
`novarocks_root_ownership{resource}` 观察通道与实际持有的引用。Task 终态和节点记录数都不能证明作业已退出。
有 DEBUG 日志时，按同一 Task 核对 `Task drivers stopped`、`Task execution retired` 和
`Task execution job exited`，分别判断 Driver 组是否停止、资源是否退休和执行作业是否退出。
节点写者失效时，按节点身份查看 ERROR 日志中的未退出作业数和受影响 Task 的阶段。

`novarocks_protocol_retention{owner,resource}` 按来源显示保留的协议记录。

- `node_execution` 的 `compact_node_executions` 统计已退休资源的节点记录，`decided_task_records` 统计其中的 Task 记录。
  `failed_custodians` 统计写者失效的节点执行，可能与前者重叠。
- `control` 的 `directory_records` 与 `coordinator_fences` 分别统计控制目录记录和协调者围栏。
- `inbound` 统计入站授权与关闭记录。

`metadata_bytes_estimate` 估算上述记录的内联结构大小，未覆盖间接引用、容器节点和分配器开销。
`indirect_backing_bytes_available=0` 表示间接存储字节数未知。估算溢出时
`metadata_bytes_estimate_available=0` 并省略对应值。估算值不代表进程驻留量，也不决定准入或提前淘汰。
按 `novarocks_protocol_retention_snapshot_available{owner}` 检查各来源是否可用。
各类快照独立采集，缺失时应保留未知状态，避免沿用上次读数或补零。

`novarocks_saturation_source_available` 对尚未接入此读数面的 Exchange slot
与内存账本报告 unavailable（值为零），不能把它解释成这些资源空闲。

## 内存分配归属与残留诊断

每个 worker 的 management 端口导出本进程的内存读数。Server 全局 allocator 记录不同尺寸的请求。Work 裁决使用原资金和实际交付的承诺，query 和 residual 读数是独立的物理字节采样。普通小对象可能进入进程盲区。

| 指标 | 口径与有界标签 |
|---|---|
| `novarocks_process_counted_live_bytes{band}` | small/tagged 的存活请求字节。tagged 含 8 B token，普通混合扩容含 24 B 尾部。 |
| `novarocks_process_counted_operations_total{band,kind}` | alloc/dealloc/realloc/failure 事件，跨段是一次 realloc |
| `novarocks_process_counted_requested_bytes_total{band,flow}` | 请求字节流量；含完整块跨段迁移，不是只有 process delta |
| `novarocks_memory_attributed_bytes{band,class}` | tagged/r1_small × query/residual/service 的 signed 独立事实采样 |
| `novarocks_memory_unattributed_bytes` | 无有效 owner 的 tagged 请求 |
| `novarocks_memory_ledger_blind_spot_bytes` | small 进程请求减 R1 small；普通环境小对象无查询来源 |
| `novarocks_memory_attribution_reconcile_bytes` | tagged 进程请求减全部 tagged lane（含 unattributed） |
| `novarocks_memory_lane_records{class,production}` | 四类责任 × producing/sealed/stopped 的记录数 |
| `novarocks_memory_lane_record_capacity`, `_high_water`, `novarocks_memory_lane_records_draining` | 固定记录容量、采样扫描前缀与待回收数 |
| `novarocks_memory_lane_record_segment_requested_bytes`, `novarocks_memory_observation_metadata_bytes` | segment 请求 backing 与本 authority 观测控制估计；不等于 resident，不加入 S1 的资金 C |
| `novarocks_memory_batch_threshold_bytes`, `_pinned_slots`, `_slot_balance_estimate_bytes` | Q=1 MiB、独立采样 pins 与 Q×pins，排除在途项 |
| `novarocks_memory_attribution_faults_total{kind}` | 七类固定故障计数；观测不拒绝 SQL |
| `novarocks_memory_attribution_sample_unixtime_seconds`, `_sequence_sum` | 采样时间与独立序号的 wrapping sum；不是一致快照或结清收据 |

`band`、`class`、`production`、`kind`、`flow` 均为固定枚举，不增加 query/account/origin 标签。纯 small 路径不读 TLS，≥512 B 请求的尾部保存下标/代次；free 按原来源扣回。R1 allocator-api 零尺寸没有物理事实，tagged 与 R1 small 对同一块只发布一份。

作用域完成后每槽余额 <Q，但在途分配无先验上界，Q×sampled pins 不能证明瞬时物理峰值或已结清。signed 盲区/对账可以暂时为负，不能 clamp 为零；孤立的对账非零也不能判为缺陷。停止 lane 生产仍保留执行中 Query；真正 Work teardown 才转 Residual。U=ΣC_query 不包含来源诊断，root C/N 不因重分类下降，真实释放和闲置授权归还另计。RSS/cgroup/jemalloc 读数保持独立，不能和请求/责任事实相加。

以下 Prometheus 规则是故障提示示例，阈值与路由由部署 owner 决定；先按 instance 看原值、采样进展和退出证据。残留增长只记诊断，不能据此自动 kill 已退出查询。

```yaml
groups:
  - name: novarocks-memory-attribution
    rules:
      - alert: NovaRocksResidualMemoryGrowth
        expr: increase(novarocks_memory_attribution_faults_total{kind="residual_growth"}[5m]) > 0
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Residual allocation growth on {{ $labels.instance }}"
      - alert: NovaRocksAttributionCoverageFailure
        expr: increase(novarocks_memory_attribution_faults_total{kind=~"binding_failure|record_exhaustion|generation_exhaustion|scope_refusal"}[5m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "Allocation attribution coverage degraded on {{ $labels.instance }}"
      - alert: NovaRocksAttributionLifetimeFault
        expr: increase(novarocks_memory_attribution_faults_total{kind=~"orphan|reclaim_nonzero"}[5m]) > 0
        labels:
          severity: critical
        annotations:
          summary: "Allocation attribution lifetime fault on {{ $labels.instance }}"
```

unsafe 的地址、别名和生命周期要求继续由模型/Miri 与静态复核承担；指标可读、分布式场景通过或 smoke 不代替它们。当前阶段仅维护功能与数据正确性，旧内存测量入口已退出，不作 Linux 性能达标结论。详见 [memory 核心边界](../../developer-guide/development/memory-boundary.md) 与 [memory tests](../../../../../novarocks/resource/memory/tests/README.md)。

[由角色配置复算节点池](../deployment/sizing.md)包含单机共享与四机部署的输入、预检和指标。

## 按拒绝原因复核内存

先留终页原文、查询 ID、节点 UUID 和时间窗。每次只沿一类原因查，避免因同名错误直接提高单条查询预算。

| 看到的证据 | 先查什么 | 如何确认恢复 |
| --- | --- | --- |
| 131079，`Query exceeded per-node memory limit` | 单个 BE 上同一查询的 Task 合计。对照部署值、语句覆盖、Allocated、Delta 和 Top Consumers | 撤销低限额，在相同输入上复核结果，观察其他查询是否正常。已[实跑等值 Join](../performance/join-memory.md) |
| 131079，`Worker process reached its memory limit` | 同机所有负载、进程界限和回收后的驻留量。即便单查询还没触顶也可能被选中 | 先减轻同机压力，复查驻留、回收与保护次数。参见[进程保护场景](../../../../../tests/system-test-runner/src/scenarios/execution_failure/process_memory.rs) |
| 131073，`EXCEEDED_GLOBAL_MEMORY_LIMIT` | 比较同一查询跨 BE 的用户、总量两条线。核对 FE 部署和语句覆盖，保留错误所指的具体项 | 在原并发和原投影复核两条总量与结果 |
| 131076，`CLUSTER_OUT_OF_MEMORY` | 查 FE 看到的 Worker 报告时间、满池与有效容量，以及并发查询消耗 | 节点报告齐全、压力解除且原工作负载能推进。与上一行分别见[集群限额与压力场景](../../../../../tests/system-test-runner/src/scenarios/execution_failure/cluster_memory.rs) |

后三类据现有实现和原生场景说明，本轮没有主动触发。错误信息不足时按原 ID 查阶段、任务、进程和同窗监控，暂不确定责任层。

## Worker 内存配置

Worker 用进程内存上界 P 解释 `memory.heap-headroom-per-node` 与
`query.max-memory-per-node` 的百分比。两项默认各为 P 的 30%，节点池默认容量为
P 的 70%。两项也支持固定字节数。节点池容量为 P 减去 headroom。单查询上限须为正且不能超过节点池容量。
coordinator 保留进程内存观测，并以条数和最小寿命约束查询历史。节点查询限制由 Worker 执行。FE 请省略 `query.max-memory-per-node`，显式填写会被拒绝，见[按角色预检](../configuration/lookup.md#声明角色和允许设置的角色)。

内存监控改用池容量、已计、残留和 Query 汇总指标，旧 Work 与结清指标的对照见
[指标迁移](metrics-migration.md#worker-池指标迁移)。会话属性 `query_max_memory_per_node` 可降低本条语句在每个 Worker 上的上限。
同一节点内，属于同一 QueryId 的 Task 共用这个上限。越限返回
`EXCEEDED_LOCAL_MEMORY_LIMIT`，客户端可从错误的 `Top Consumers` 和查询详情中核对 stage。
见 [ADR-0318](../../../../adr/ADR-0318-account-worker-memory-by-trino-query-hierarchy.md)。

Worker 为接管 Task、重连后补发状态和处理晚到请求保留控制记录。这些记录及其索引由进程预留的
headroom 覆盖，不计入单查询上限，也不单列在 `Top Consumers` 中。Task 很多时，即使查询已计内存
没有明显增长，池外用量也可能压低有效池容量。排查时同时查看下方的进程压力指标。
执行数据和输出缓冲仍按原归属计入查询。见 [ADR-0373](../../../../adr/ADR-0373-cover-worker-task-control-metadata-with-process-headroom.md)。

在 Worker 的 `config.properties` 中设置 `task.max-local-exchange-buffer-size=128MB` 可使用默认水位。
每个本地交换实例按排队批次的 Arrow 存储估算和队列项大小统计留存，所有分区共用一份水位。
Handoff 的多个消费者从同一队列领取整批，UNION ALL 与 Writer 的各条汇聚队列独立计量。
已获准的批次可完整入队，因此并发生产或单个大批次可能暂时越过水位。
出队后消费者仍可持有数据，判断查询内存压力时要检查实际分配。

## Worker 压力与进程保护

FE、BE 按配对版本整体切换。上面的池容量是布局预算 B。
`novarocks_memory_layout_bytes{component="pool"}` 报 B，
`novarocks_memory_pool_capacity_bytes` 报有效容量 E。每份 Worker 报告按本份的已计与 E 判满。
E 可降至零。池满时仍在增长且已用完小额保证的 Task 可以停放，已接数据和收尾仍能推进。
原查询上限不随 E 改写。

Worker 每 100 ms 检查一次。jemalloc 活跃页扣除估算查询实占后，
超出 headroom 的部分等量缩池。相邻两次都恢复才扩池。驻留量达到 P 的 90% 时先回收，
回收成功后新驻留量仍达到 P 时可中止本机估算实占最大的合格查询。连续提交至少相隔 500 ms。
`EXCEEDED_LOCAL_MEMORY_LIMIT`（131079）也可能来自进程保护，查看
`Worker process reached its memory limit`、进程上界与回收后驻留量。
进程保护与 FE 仲裁可能分别选中不同查询。等待、发起、首因获准和真实释放分开计数。

Linux 默认构建让同一 jemalloc 接管可绑定的普通 C 分配。升级前分别保存 FE、BE 的
`_RJEM_MALLOC_CONF` 和 `MALLOC_CONF` 原值与未设置状态，检查服务管理器、容器及启动脚本是否已设置后者。
先处理冲突，将原前缀键中需要保留的配置迁移到 `MALLOC_CONF`，逐角色重启并核对
`process allocator configured` 日志里的实际衰减参数、后台线程及统计。回退时恢复两端原程序和两键原状，
重新核对日志。macOS 仍用 `_RJEM_MALLOC_CONF`。System 诊断构建不提供 jemalloc 校正、回收或进程保护。

绑定到同一堆的 C 分配进入进程统计，未必有 Rust 查询归属。RSS、cgroup 匿名页另作诊断。
独立堆、直接映射和采样间突增仍可能引起系统 OOM。参见 [ADR-0345](../../../../adr/ADR-0345-park-growing-tasks-and-protect-the-worker-process.md)。

## 集群查询内存

只在 coordinator 的 `config.properties` 配置以下属性。Worker 保留原有节点上限和头部预留。

| 属性 | 默认值 | 行为 |
| --- | --- | --- |
| `query.max-memory` | `20GB` | 整个逻辑查询的用户内存上限 |
| `query.max-total-memory` | 用户上限的两倍，默认 `40GB` | 部署值不能低于用户上限，目前没有可撤销内存 |
| `query.low-memory-killer.policy` | `total-reservation-on-blocked-nodes` | 默认按满池节点合计，`total-reservation` 按所有可用节点合计。忽略大小写，拒绝 `none` |

两项上限使用绝对 DataSize。隐藏会话属性 `query_max_memory` 与 `query_max_total_memory` 可以独立降低限制。每项按语句取部署值与会话值中的较小者，RESET 恢复部署基线。越限返回 `EXCEEDED_GLOBAL_MEMORY_LIMIT`（131073），先检查用户上限。新越限请求获准的这一轮跳过压力选择。新报告的满池有可终止的正占用时，协调者才按策略选一个查询，压力失败为 `CLUSTER_OUT_OF_MEMORY`（131076）。

协调者每秒汇总当前活跃及排空中 Worker 的完整池报告，单次 Control 读取从建连到最终状态共用 10 秒。双方的 `novarocks.properties` 使用 `novarocks.runtime.internal-communication-ingress.control-response-max-bytes`，默认 64 MiB。2048 B 仍然合法，但高并发时完整报告可能超出双方上限中的较小值。按峰值并发实测核心报告编码长度，检查两端限制和 `novarocks_cluster_memory_missing_members`。超限会记录实际和允许字节数。进程保护诊断只在本机保留，完整报告超限时整份缺测。

持续缺测会低估全局占用。最近失败的节点不参与越限和排名，最后成功读数仍可用于等待上一压力目标释放。业务压力失败后仍有正占用，超过 60 秒记疑似泄漏。该诊断不会退款，也不会自行触发下一次终止。详见 [ADR-0341](../../../../adr/ADR-0341-arbitrate-cluster-memory-on-the-original-query.md)。

## 文件系统缓存

Iceberg 默认由 FE 在内存中复用已授权的不可变元数据，BE 直读。要让两端在本机磁盘上保留文件页，请先在 FE 和每台 BE 的 `config.properties` 中指定管理器文件。

```properties
cache-manager.config-files=etc/cache-manager.properties
```

在每个角色的配置目录创建 `cache-manager.properties`，下例中的本地目录应由对应进程独占。同机多进程要分别指定不同的路径。

```properties
cache-manager.name=alluxio
fs.cache.directories=/data/nvme0/iceberg
fs.cache.max-sizes=50GB
fs.cache.page-size=1MB
fs.cache.ttl=7d
```

在所有角色上为需要缓存的 Iceberg 目录添加以下属性，然后重启。缺少管理器的角色无法安装该目录。配置预览可核实选择和容量，正式启动还要取得目录的独占锁。所有启用磁盘的目录共用本机额度。

```properties
fs.cache.enabled=true
```

磁盘选择优先于 `iceberg.metadata-cache.enabled`。将磁盘开关关闭后，FE 按后者选择内存或直读，BE 恢复直读。没有按会话切换的参数。仅把磁盘 TTL 设为 `0s` 仍保留磁盘选择，读取时跳过缓存。管理器设置及覆盖规则见[配置参考](../configuration/http-keys.md#cache-managerconfig-files)。

首次读取可能为填满页而多读。一次只需要 64 KiB、页大小 1 MiB 时，如没有其他预取、合并或文件尾截断，首次冷读可回源 1 MiB，随后同机全热读回源 0。两次的物理扫描量都是 64 KiB。不同 BE 各自预热。按[每台节点的指标](metrics-migration.md#文件系统缓存指标)和原查询详情分别核查。

恢复目录时先盘点再使用。每次查页仍需当前读取授权和文件代次。只有能证明跨启动访问身份等价的页可以复用，静态凭据和临时凭据绑定在重新安装后重新预热。权限被拒或读取条件冲突会终止读取。本地页损坏时按原条件回源，磁盘写满时可放弃填充。查询池不为磁盘额度预留内存，内存压力会使索引收缩。

## Root 保留与大快照

coordinator 按需投影并保留快照批次，记录实际在用字节和峰值。列举大量名称时同时检查
计划、报文长度和实际内存。客户端分页只能减慢后续拉取，无法缩小已构造的快照。

每个 worker 上的 Root 和远端交换分别使用 `sink.max-buffer-size` 作为输出水位，默认 32 MiB。
Root 按未确认段的实际容量累计。达到水位时暂停新输入和下一段，已有输入可交出首段。
末页发布后，Root Task 即可成功退出，无须等待 FE 确认末页。
节点继续保管通道，FE 可以读取并确认结果。收到确认后，队列扣除已确认前缀。发送方还持有的引用继续占用实际内存，直到最后一个引用释放。
节点释放也不等在途响应。响应写完前仍占用原查询的内存，可用 `novarocks_root_ownership{resource="deliveries"}` 观察。
输入、编码和在建段计入原 Task 的内存。单段正文仍受协议的 1 MiB 限制。

大名称列举和取消演练使用相同的 worker 配置，核对 257 个名称共 16777217 字节的完整结果、取消与实际退出。
