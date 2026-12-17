---
id: ADR-0343
title: "Reconcile MV rewrite candidates from Iceberg"
domain: [frontend-mv, provider-spi, configuration]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0338
    scope: "Background discovery and the duration of cold misses after restart. Query verification, local writes and stateless deployment remain in force."
    link: "ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md"
date: 2026-12-17
provenance:
  - "discussion: 2026-12-17 periodic discovery, partial coverage and exact REST identities"
code-anchors:
  - "novarocks/server/coordinator/src/mv/reconciliation/round.rs (Sources::reconcile)"
  - "novarocks/server/coordinator/src/mv/reconciliation/schedule.rs (Schedule::next)"
  - "novarocks/maintenance/mv/src/rewrite_index.rs (RewriteRound::publish)"
  - "novarocks/connector/iceberg/src/rest_protocol/binding.rs (SessionBinding::namespace_url)"
  - "novarocks/server/coordinator/src/server.rs (CoordinatorRoleProducts)"
---

## 问题

多个 FE 独立服务同一座湖时，重启或外部 DDL 之后怎样重新发现可供改写核验的 MV，同时保留查询、并发修改和删除各自需要的证据？

## 背景与执行事实

公开视图 V 指向结果表 S。当前绑定 B 给出来源，适用发布 P 有自己的绑定和端点。即使 P 还不存在或引用历史 B，也能从当前 B 提取候选。反向索引只回答哪些公开名值得查。查询仍按 ADR-0338 从当前准入分区选取至多 16 个名字，按 ADR-0305 核对本句权限、定义、发布与新鲜度。按名操作直接取湖上事实。FE 无需本地库。

| 观察 | 可以据此决定的事 |
|---|---|
| 角色本地期望目录及实际准入 | 按 ADR-0292 取当前绑定。目录名相同甚至 CatalogHandle 相同也可能已换运行时实例。 |
| 同一实例的完整清单 | 从覆盖范围移除缺席的旧候选。列举到名字但读不完对象，只能保留该名旧值。 |
| 本 FE 确认的修改或查询确证失效 | 依原身份更新线上索引，推进名字修订。查询仅可移除自己持有的同一条目。 |
| 表或视图删除 | 按 ADR-0294 核对原对象、真实引用、私有表归属及本地在途活动。索引空缺不能证明可删除。 |

## 考虑过的选项

- **设计否决**　仅靠本地准入通知能快速响应新目录，但看不到另一个 FE 在已准入目录中的变更。把列举失败当作空集会误删整个范围的候选。
- **成本否决**　每句枚举全湖能更早发现新对象，却让无关视图数决定查询的额外工作。
- **采用**　参考 Dremio 的 `CacheRefresher` 从轮末计时，以及 `MetadataSynchronizer` 在列举完成后判断缺席的做法。Iceberg 依 namespace 列举视图，像 Trino 的 `TrinoRestCatalog` 一样区分列举错误。为了让其他 namespace 继续受益，额外记录未覆盖的范围，不为每个对象创建重试任务。
- **待评估**　按目录轮转或分别发布可缩短慢目录对其他目录的影响，需要更多调度状态和发布判断。

## 裁决

1. **就绪后串行发现**。FE 在读取名单前订阅准入，READY 后立即开首轮。每轮常规扫描结束后再等配置间隔。FE 的 `novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms` 默认 600000 毫秒，参照 StarRocks 外部元数据刷新间隔作为起点。这里要列举远端视图，不能据此承诺发现时延。值须为正以免空转，且能由单调时钟表示。到期的常规轮优先，合并已到期的重试和待扫名字。补扫不改变常规到期时间。原子取走一批名字后重新查准入，过期通知至此消费完毕，后来的通知留给下一批。
2. **按失败范围重读**。能力探测或 namespace 列举失败，保留整个目录，按原实例从轮末统一退避。沿用目录安装的 100 ms 初值，基准 d 逐次翻倍至常规间隔，等待 d 加上 [0,d) 的抖动。到期不早于下一常规轮时由常规轮承接。成功或退役清除对应阶段。静态能力缺失跳过，暂未准入等通知或常规轮。视图清单失败保留整个 namespace，单项失败保留原名，随下一次覆盖再读。
3. **逐页发现，完整查删**。后台逐页取 namespace 和视图，首请求带空 pageToken 和 pageSize，后续沿用原令牌。每次后台请求有独立的 300 秒期限。前台仍受本句期限约束。删除前的完整清单省略两个分页参数，收到续页即拒绝变更。查 S 的引用和查 T 的所有者须覆盖原始层级和原名。按 Iceberg Java RESTUtil 的语义逐段编码，空格用 `+`，字面加号用 `%2B`，层间用 `%1F`。请求体保留原名，重放沿用原请求。无法准确表达的身份明确拒绝。
4. **按实例和名字合并**。锁外构造正反向映射并复核准入，一次锁内交换各可用分区。轮初和线上已有分区都要匹配扫描实例，轮内改动的名字保留最后线上值或空位。仅权威删除或准入后继能回收仍匹配轮初的分区。换代冲突放弃该目录的替换集，合并一次对当前实例的补扫。已失败的后继遵循原退避。旧重试不得转交新实例。
5. **以原对象解决交错**。本地 DROP 先确认时，即使空位也推进修订。扫描先安装时，确认 DROP 只移除原公开名下相同 V UUID 的条目。未知结果与无变更不改索引。改名同时推进两端修订，锁外按新名重读。迟到重读期间的同名更新优先。
6. **以任务停止源判断退出**。复用同代 REST 会话，初始化发起者的取消可能传给其他等待者。任务未停止时按读取范围处理 Cancelled。进程停止或监听失败应唤醒等待、取消在途读取。停止先于交换则放弃本轮。沿原关闭期限等待同一任务实际退出后才关闭 catalog，超时保留原等待责任，异常退出交给 FE 监督方。

## 接受的妥协（诚实记录）

重启时仍从空索引开始。查询无需等首轮，两轮间可能漏改写，迟到的改名重读也可能留下旧候选。后续查询按原身份复核。完整轮要等所有选中目录的清单到达末页或明确失败且对象读取结束。持续合法续页可以拖住其他目录。每个 FE 独立读取，重试从第一页开始。内存中会同时存在旧索引、替换集与本轮临时状态。查询的 16 个名额和句柄的载荷上限都不能据以截断清单。

## 何时重新评估

出现慢目录长期阻塞发布、重复前缀请求过多、合并锁等待或内存峰值影响前台时，按目录的请求量、耗时、失败位置和冲突名数评估轮转与分目录发布。若 catalog 提供可靠的变更序列或查询必须立即发现外部 DDL，再比较增量订阅和查询内发现的代价。
