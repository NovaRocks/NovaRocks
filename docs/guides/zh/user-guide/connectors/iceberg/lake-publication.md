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

# Iceberg 写入冲突与提交结果核对

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

**刚遇到写入超时或断连？** 暂停重提，保留原响应，先看[不确定提交](#不确定提交)。若只是两次写入同时修改表，先查下节，区分服务端处理冲突与客户端重新执行。

## Glue 条件更新

快照过期、清单重写、统计和行级变更都携带同一次读取的版本号。服务端明确拒绝旧版本时，允许重试的操作会重新准备。失答时，当前元数据路径或同一表的历史日志必须能确认本轮候选，才能开始过期文件回收。结果仍未知时请保留候选并按[提交失答](recovery.md#glue-提交失答)核对。

Native Glue 的条件更新已限定实际前驱，即使后续提交淘汰了旧元数据文件，也能按成功轮的清单重新核对当前可达文件。REST 仍需审计实际前驱，前驱缺失时停止清理。两者都会核对表 UUID 和 GC 设置。

FE 从同一次 GetTable 取得版本号和原元数据路径。写入新的独占文件后，UpdateTable 携带原版本号和新旧两个指针。缺少版本号时不能更新。文件名必须能解析出 Iceberg 版本号。表名、所有者和原存储位置随本次观察保留，列和注释按缓存设置重新投影。请勿依赖其他工具在 Glue 参数中附加的私有键，更新时这些键可能消失。

传输重试保持版本条件和候选路径不变。只有确证原操作发生冲突且写集仍可用时，追加才能在原提交预算内重新准备。列和属性变更仅发布一次。遇到[结果未知](recovery.md#glue-提交失答)时请保留文件。

## 冲突与重新准备

写操作先固定目标表、目标引用、起始快照和源输出。每次尝试都会重新加载表元数据、验证依赖并准备完整请求，然后发送一次。Catalog **确定拒绝**的并发冲突可能触发下一次尝试。服务端会重新检查原操作是否仍然成立，客户端无需补发 SQL。

普通 INSERT 可以在同一目标表与目标 ref 的新 head 上重新准备。提交时原子核对写出所用的默认
分区规范，规范变化时拒绝提交。Schema 变化时重新核对原文件的字段 ID、类型、可空性和缺列默认值。提交时校验本轮通过检查的 Schema ID。零行 INSERT 跳过提交。

[`add_files`](dml.md#登记已有-parquet-文件) 在输入校验后核对候选路径是否在 `main` 存活。提交重试时
同一快照可复用路径检查结果，换快照须复核本批候选。即使快照相同，Schema 也可能变化。此时需按每份文件实际绑定的字段重新检查兼容性，提交时核对本轮的 Schema ID 和默认分区规范。对整份无 ID 的文件，每轮也检查映射中的已绑定路径和未命中路径。缺少映射时，按本轮 Schema 与追加一起安装。其他写者已安装等价映射时直接复用。若原有映射被删除、路径改指或原先忽略的列变为命中，本次登记失败。

**协调外部写者。** 将登记与单独改写映射属性、改列、替表、移动引用错开。标准 REST 不能要求属性保持原值。最后一次读取之后，外部写者仍可能在 Schema 和快照不变时把 `a` 从字段 1 改到字段 2，使文件里的 7 出现在错误列，或使并发新增的别名被覆盖。

确定冲突后按 `commit.retry.*` 刷新并重试。已发生竞争且次数或重试总时限耗尽时报 `TRANSACTION_CONFLICT`。语句期限先到则保留语句超时。请求已发送但失去回复时先核对原快照和操作标记，结论仍未知时保留可能生效的文件，不要自动重发。
普通 DELETE、UPDATE、MERGE 按隔离级别验证准入观察与连续快照窗口。OPTIMIZE 和主分支 TRUNCATE
按各自协议在本轮基准核对。MV 全量刷新和重分区仍要求目标 ref 与输出基线相同，一次提交只新增一份结果快照。只增文件用 `append`，只移除用 `delete`，同时增删用 `overwrite`。聚合状态和结果分表提交，状态可能先成功。

结果快照同时保存 Iceberg 草案的 `refresh-state` 和私有发布记录。公开记录包含目标视图 UUID、版本、刷新开始时刻和去重的来源。固定快照、标签与时间选择没有 `ref`，空主表省略快照 ID。私有记录按定义位置保存端点，并单独保存策略依赖。整理产生的 `replace` 快照即使带记录副本，核验时也沿父边找到首份非整理快照。两种记录仅剩一份时按损坏处理。草案仍可能变化，旧私有格式没有升级路径，测试旧对象请保留定义并重建。

操作提交循环使用以下 Iceberg 表属性；未设置时采用表中缺省值：

| 属性 | 缺省值 | 含义 |
|---|---:|---|
| `commit.retry.num-retries` | 4 | 首次 attempt 之后的最多重试次数；至多 5 次派发，依赖和时间检查可提前结束 |
| `commit.retry.min-wait-ms` | 100 | 首次冲突后的退避时间 |
| `commit.retry.max-wait-ms` | 60000 | 指数退避上限 |
| `commit.retry.total-timeout-ms` | 1800000 | 整个提交重试窗口，另受语句 deadline 限制 |

数值必须合法，重试次数非负，最小等待不得超过最大等待，总窗口必须大于零。
退避和重新准备都响应取消；已经派发的请求等待实际结果，取消不会把它变成确定未提交。
数据提交与统计沿各自的操作循环。普通写语句使用原查询或会话期限。原语句未提供 deadline 时，
Connector 请求从现有查询选项获得有限期限，缺省为 300 秒。旧的统一发布期限与扫描年龄配置已退役。

[建表位置](dml.md)决定普通新表何时可见。已知位置时先暂存，定义和首个快照一起提交。位置由 REST 服务分配时，普通新表可能先以空表可见。**建表成功不代表装载成功**。检查服务返回的表 UUID 和后续追加的快照，避免 `IF NOT EXISTS` 跳过未完成的装载。即使装载失败也不要直接删表，期间可能已有其他写者提交。

`CREATE OR REPLACE TABLE` 在缺表时始终暂存。目标已存在时按原 UUID 和主快照提交新定义与新根，查询可以读取替换前的表。若其他写者先移动主快照，需重新核对来源，不能将过期的结果直接覆盖到最新版本。详见 [ADR-0468](../../../../../adr/ADR-0468-publish-iceberg-replacements-against-the-original-table.md)。写入文件的清理边界见
[ADR-0262](../../../../../adr/ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md)。

ANALYZE 只在准备时检查测得统计的快照存在，发布统计时不做目标 ref CAS。检查后快照被并发过期，
统计仍可成功，留下的条目不参与不存在快照的读取。

## 发布结果与清理结果

`add_files`、`TRUNCATE TABLE`、整分支 `DELETE` 和按条件直接提交的元数据删除都在原语句中核对提交结果。
例如，删除 `dev` 分支全部数据时，如果 Catalog 明确拒绝提交，语句报告确定未提交并保留拒绝原因。
如果提交响应丢失，语句可通过表 UUID、预期快照和完整操作标记确认已提交。此时即使分支又有新提交，
语句也可以确认原操作。无法确认时仍报告提交结果未知。再次执行 SQL 会发起新的操作。

Catalog 发布证据与后续清理分别报告。已知提交的后续清理失败保留已知提交的事实。确定未提交时，
原作者只清理账本中本操作拥有的产物。CTAS 封存后的清理由建表 operation 接管，同目录下其他
操作的文件继续受到保护。`add_files` 的外部源文件由原持有者管理。已提交后，operation 仅清理
成功请求未引用且已获删除权的残留。

| 清理结果 | 含义 |
|---|---|
| Complete | 本轮允许清理的 owned 产物已完成清理 |
| Partial | 报告剩余对象和原因：预算用尽、实际 DELETE 失败，或桥接中断导致清理未能开始/继续 |
| NotAttempted | 提交结果未知，全部对象保留，未尝试清理 |

桥接中断不是每个剩余对象都执行过失败的 DELETE。剩余集合来自实际 owned ledger，并排除已提交
请求仍引用的对象。同一个 Puffin 的一个 DV 被替换，也不授权删除其中仍被引用的其他 blob。
超过清理时间/对象预算的残留保留在报告中；未知结果的 crash 隔离机制仍是后续工作。

## 不确定提交

向 `sales` 追加订单 3，Catalog 已提交，客户端却没有收到成功响应。此时再执行同一条 INSERT 可能写入第二份订单。**立即暂停自动重试和清理**，保留原请求、响应和可能仍被引用的文件。不要用一次新的写入、取消请求、删除分支或清理暂存对象来试探结果。

| 原请求证据 | 可以采取的动作 |
|---|---|
| 已确认提交，后续清理出错 | 先按已提交对账，只处理有明确归属的残留 |
| 已确认未提交 | 查明拒绝原因，检查同一语句有无其他已发生的外部效果，再评估是否重新执行 |
| 只有断连、超时、取消，或错误含 `[CommitUnknown]` | 保留未知状态。按下文只读检查，能取回原始终页时也要核对其中的错误与外部效果 |

### 先保留原请求

1. 记下客户端的查询 ID、时间范围、Catalog、Schema、表名、目标分支、操作种类和业务批次。可取得时保存**写入前**的表 UUID 和目标快照号，使用无损整数。
2. 保留完整的错误名、错误消息和外部效果说明，移除凭据、签名地址和客户数据。某些错误附有发布标识，不能假定每次都有。查询 ID 用来定位[语句记录](../../administration/queries.md)，不能直接当成快照号或写入会话标记。
3. [HTTP 取页](../../clients/http.md)仍可重取时只沿原查询取页。超过保留时间或权限不足就交给可查原始记录的管理员。提交结论与业务批次是否已经被其他人补写需要分别核对。

### 只读检查一次追加

用[快照练习](snapshot-audit.md#对比新增行存活文件和结果)里第二次追加完成、尚未整理的表。排查真实故障时只替换表名和目标引用，**跳过练习的建表、写入和清理**。

```sql
SELECT name, type, snapshot_id
FROM lake.demo_shop."sales$refs" ORDER BY name;
SELECT snapshot_id, parent_id, operation,
       element_at(summary, 'novarocks.write.session.v1') AS write_session
FROM lake.demo_shop."sales$snapshots"
ORDER BY committed_at, snapshot_id;
SELECT snapshot_id, parent_id, is_current_ancestor
FROM lake.demo_shop."sales$history" ORDER BY made_current_at, snapshot_id;
```

`summary` 是映射。用 `element_at` 按精确键取值，缺键返回 NULL。下表将两次追加的快照号和写入标记各自缩写，实际核对要保留完整值。

| 快照 | 父快照 | 操作 | 写入会话 | 哪个引用指向它 |
|---|---|---|---|---|
| S1 | NULL | append | W1 | base_300 |
| S2 | S1 | append | W2 | main |

从 `main` 的头 S2 沿 `parent_id` 找到 S1。如果又有一次追加 S3，继续从 S3 往前查。`$history` 中的 `is_current_ancestor` 用于当前历史，排查其他分支必须从那个分支的头开始。并发变更时三次查询可能读到不同版本，先让管理员取得同一份元数据再做判断。

### 为什么不能用发布 ID 查写入会话

一次隔离演练中，REST Catalog 收到第二次追加并返回成功，测试环境截断了响应，且在原请求期间阻止回读。客户端最终看到以下字段。标识仅保留前八位，便于对照。

```text
ICEBERG_COMMIT_ERROR
[CommitUnknown]
lake publication id=01a28f1b… family=write disposition=CommitUnknown do_not_retry=true
```

恢复读取后，S2 的 `write_session` 是 `deab58a3…`，合计已经是 600。**同一次追加的发布 ID 和写入会话 ID 不同**。用前者去匹配后者会漏掉已经提交的变化。FE 日志中的 `publication_id` 和 `disposition` 能帮助定位原请求的结论，单凭这两个字段无法取得 W2。此次能确认写入发生，是因为隔离环境还保留了 Catalog 接收原请求并成功提交的证据。生产环境只有上述错误和查询结果时，先保持未知。

### 如何决定是否已发布

- **先核表身份。** 请管理员用同一 REST Catalog 的 LoadTable 读取 `metadata.table-uuid`、`refs` 和 `snapshots`，与原表 UUID 比较。`$refs` 只告诉你引用指向哪个快照。同名重建后不能拿新表的结果给旧请求定性。
- **再核原操作。** 对普通追加，取得原写入会话的准确标记后，与 `novarocks.write.session.v1` 的值逐字比较。必须能唯一对应到原请求。只有订单 3 已存在、时间接近、最近一次是 append 或总额从 300 变成 600，都不能单独排除另一个写入者。
- **最后核可达性。** 对照目标引用和父链，确认匹配快照仍在所查历史中。查不到、匹配多个、历史过期、目标已换、标记或原始身份缺失时，都不能断言“没有提交”。保留 Unknown，将脱敏结果和原请求一起交给平台核实。操作已提交后又被其他写入覆盖时，还须按当前行单独对账。

### 其他操作要看什么

| 操作 | 可核对的事实和限制 |
|---|---|
| 暂存创建、已有表替换 | 核对目标 UUID、候选快照 ID 和快照摘要中的 `novarocks.ctas.operation-id`。主快照已变化时仍应查历史。新根的父快照为空。零行 CTAS 的 `added-records` 为 0 |
| REST 立即创建再追加 | 分开核对建表响应与后续提交。只有创建标记或同名表不能证明装载完成。核对已创建表的 UUID 和本次追加的快照。普通定义建表也需要空追加。无法归因时保留未知 |
| ANALYZE | 请管理员对照原操作记录和 LoadTable 返回的 `metadata.statistics`，核对 `snapshot-id` 与 `statistics-path` 指向的 Puffin。统计发布不会创建新的数据快照。仅凭当前行数或对象存在无法确认 |
| 物化视图全量刷新或重分区 | 核实对应存储表、带标记的追加及其删除父快照，结合[刷新结果](materialized-views.md)判断 |
| 元数据维护和文件清理 | 按[具体过程](maintenance.md)查表元数据、引用及已经删除的对象。普通追加的标记不能证明这些操作成功 |

只有负责核验的一方能把结果明确归到原请求后，才按已提交或已确认未提交处理。没有足够证据时保留现状，避免对同一业务批次重复写入。
