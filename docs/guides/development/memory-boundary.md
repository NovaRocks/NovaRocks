# Memory 核心边界

`novarocks/resource/memory`（`novarocks-memory`）承载不依赖执行载体的内存责任、容量与生命周期事实。核心的 normal dependency closure 为空。Arrow、SQL、query context、调度器与 async runtime 均由各自应用或适配 owner 持有。

## 分层责任与支付

Worker 的 `LocalMemoryManager` 维护唯一节点池、QueryId 弱注册表和冻结的节点上限。
Query 汇总各 Task 与具名子级。一次 Participation 给所属 Task 和 RuntimeFilter 提供本次尝试的
首因槽。driver 每轮及异步 future 每次 poll 安装原 Task scope。真实绑定切换、作用域退出或达到
1 MiB 量子时，上报当前线程的净增量。步界比较已计与本线程增量，只有越限才触发实际正上报。

正上报原子更新 Query 余额。更新后超过上限的报告可争取登记首因。第一个成功登记的报告保留
上报前用量和本次增量。其他读者见到发布中状态便结束本轮，待下一安全点重读。
所有状态读取使用 64 位以内的原子。剩余可预付空间不足时，原请求沿池下降通知重试。
普通分配仍依据原分配器工作，越限在安全点以类型化失败交付。

`FundingDomain` 与 `WorkBackingCredit` 在过渡期保留。原出资者向具名子级及池预付，
实物使用原信用，未使用额度和真实释放沿原 owner 退款。查询收到一个实际结果发送别名时，
它继续持有原输出和信用。即使已经 ACK，持有到最后一个别名实际退出。

## 稳定归属与残留

分配尾标的 `RecordRef` 只有记录下标与代次。稳定 64 B 记录通过强引用、
真实 allocation count 与线程 slot pin 保活。关闭 scope 先封住旧路由，待已进入的
发布完成后，把仍存活的字节从 Query 转到节点残留。这个转账保持池总量。
之后异线程 free 同时减少残留和池。Task 终态与最后输出 holder 的退出分别取证。

## 分配归属与进程观测

Server 的 `GLOBAL` 已安装 `AttributingAllocator<Jemalloc>`；`--no-default-features` 使用同一协议的 `AttributingAllocator<System>` 诊断构建。`CountingAllocator` 保留为进程计数对照，`AllocatorSnapshot` 原字段继续有效。选择在链接期固定，jemalloc 配置、RSS/cgroup 和读数质量由 [ADR-0163](../../adr/ADR-0163-jemalloc-process-allocator-and-cgroup-memory-bound.md) 保持独立。

请求 <512 B 只计进程 small 段，不读 TLS。≥512 B 保持原对齐，在用户请求尾部增加 8 B token。已交付普通 backing 在另一个交付组中成功扩容时，24 B 尾部记录原来源、新增长来源及两段边界。tagged 请求事实包含实际尾部。底层 allocate/free/realloc 使用匹配的 Layout，失败保留旧块和原事实。普通小对象跨入 tagged 时依序使用 explicit、当前交付组、ambient、unattributed。

TLS 是无需析构的 const `Cell`，线程只有一个 Q=1 MiB 槽。切槽、同步作用域退出、没有 outer ambient 的显式 helper 退出及达到 Q 时直接发布或 flush。hook 返回后余额 <Q；在途的一笔操作没有先验大小上界。`Q × sampled pins` 排除了在途项，又是独立采样，不能当作瞬时物理峰值上界或结清证明。字节/序号先发布，count/unpin 合成最后一次状态更新。

`Account::create_lane_shards` 总返回 owner 句柄：覆盖态带 16 条 lane，未覆盖态带原因。所有记录、成员节点与 Arc 外壳在账户 gate 外准备，在同一段路径共享 gate 内检查关闭并整组发布；发布段不分配。关闭/退役只看到整组或空组。观测不足经有预算追赶仍不足时报告缺口，不挤占资金区。真实分配（含 R1 small）、slot pin 或强句柄都能保留记录；不能从零 tagged 字节推断可回收。

`LaneShards::run` 只暴露同步闭包；线程首次使用顺序取号模 16，之后固定选片，TLS 不可用才按栈选片。私有同线程 guard 在正常返回及 unwind flush 并恢复 outer。未覆盖或所选分片封口时，owner scope 遮蔽外层 ambient，带来源分配落到本线程角色的未归属；合法 explicit 仍优先，遮蔽本身不进槽、不解析、不 pin。资金域 `Lane::run` 保留原有失败回落语义，应用须把它组合在同一 owner 的外层作用域内。资金 writer 仍独占。

`AttributedFuture::new(owner, make)` 在 owner 作用域调用构造闭包；每次 poll 与内部 future 就地 Drop 也安装 owner。Pending/Ready/unwind 后恢复外层，已 pin 的 future 不移动、不重复析构；取消和从未 poll 的 Drop 同样覆盖。spawn 不隐式继承。不能用跨 await 的公开 TLS guard。

`LaneShards::explicit_owner` 产生 R1 容器的显式 owner。覆盖态保留当前线程选择的 lane；未覆盖态遮蔽显式层，大块落到按角色的未归属且不发布 R1 small 事实。成功 small 分配后补一份事实，tagged 只由 wrapper 发布；grow/grow_zeroed/shrink 底层不能递归调用同一 helper。失败不变，跨阈值的强 owner 保活整个两段发布，allocator-api 零尺寸没有物理块、不发布。对同一份 L 另取 A 是授权，不是第二份分配。

角色名由应用在控制面登记静态字符串并显式冻结，unknown 编号 0，总容量 16；空名、重名、满表和冻结后登记均拒绝。线程启动时写入数字角色，hook 在选择 explicit/ambient 的同一次 TLS 读取中取得角色，不访问角色表。机制交付不代表生产角色已登记或线程已标记。

进程 small/tagged 计数、三类 tagged/R1 small、按角色的 unattributed、有符号盲区和对账、metadata 估计及绑定线程数分列。按资金/观测区另报容量、active、residual retained、pending reclaim，残留保留记录上的 tagged 与 R1 small 字节分别展示。RSS/cgroup/jemalloc 与请求/责任事实不能相加。池、Query 和残留 gauge 读取实时计数。

完整合同见 [ADR-0167](../../adr/ADR-0167-size-banded-allocation-attribution.md) 与其部分替代 [ADR-0197](../../adr/ADR-0197-observation-owner-shards-and-coverage-shadow.md)，验证入口见 [memory tests](../../../novarocks/resource/memory/tests/README.md)。当前阶段仅维护功能与数据正确性，归属/资金测量载体已退出；历史 Linux 成本结论仍只能按其原输入和版本解释，不能补为当前通过。Loom/Miri 与 unsafe 地址、别名和生命周期要求保留；本地 smoke、模型完成及文档检查不代替 Miri 地址验证。分片的争用收益尚未测量，线程选片正确不证明性能收益。

## 执行结构的独立持有

递归类型、schema 与投影的构造责任由实际 BE 作者承担，FE 保持纯构造。独立 FVT/child/field/schema 的小型 storage hold 只保活自己的有限结构；它不是资金 writer、不授予下一次分配权，也不能把整个 query 或构造主账挂在晚到引用上。共享不可变对象不重计 payload，真实最后引用退出才释放相应责任。此接缝与 allocator 归属、RSS 和 M07 result window 分别成立。

使用方式见 [执行类型与构造责任](typed-execution-types.md)，长期裁决见 [ADR-0176](../../adr/ADR-0176-recursive-execution-types-and-independent-storage-ownership.md)。文档不代替实际 producer/consumer、原拒绝和最后引用退出的功能验证。

## 依赖方向的 review

改动 manifest 时，review 同时检查声明边与传递 normal closure；声明边包括默认 feature 未启用的 optional 与 target-specific 依赖：

- `novarocks-memory` 的 normal closure 和 normal 声明表保持为空。
- 核心 dev closure 不引入 `novarocks-*`、`arrow*` 或 `tokio`，中立测试工具可以进入；从 dev 根边进入后继续审查 helper 的 normal 传递闭包及可选能力。
- byte-oriented `novarocks-state-store` 的 normal 声明与传递闭包不包含内存核心。
- build dependency 只取得构建宿主能力；不要将它与产品 normal 能力或 dev 隔离混为一谈。

边界由 crate 结构与 review 维持，CI 不做依赖边界检查。图本身也不能判断一个只用算术实现的策略是否属于核心，更不能代替生命周期、并发和地址安全验证。依赖治理的职责与取舍见 [ADR-0190](../../adr/ADR-0190-dependency-direction-by-structure-and-review.md)；crate 隔离原则见 [ADR-0058](../../adr/ADR-0058-crate-boundaries-enforce-isolation-not-source-shape-guards.md)。
