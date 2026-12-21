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

# Memory 核心边界

`novarocks/resource/memory`（`novarocks-memory`）承载不依赖执行载体的内存责任、容量与生命周期事实。核心的 normal dependency closure 为空。Arrow、SQL、调度器与 async runtime 均由各自应用或适配 owner 持有。

## 分层责任与增长

Worker 的 `LocalMemoryManager` 维护唯一节点池、QueryId 弱注册表和冻结的节点上限。
Query 汇总各 Task 与具名子级。一次 NodeExecution 给所属 Task 和 RuntimeFilter 提供本次尝试的
首因槽。`QueryContext::open_memory_context` 打开可跨轮持有的 `MemoryTrackingContext`。
`OperatorMemoryContext::context` 按需创建实例子上下文，后续调用复用第一次的结果。
测量行通过 `observe()` 取得 `MemoryTrackingObservation`，可在实例退出后读取峰值。
多个实例取最大峰值，缺少实例映射时保留缺失。

driver 通过 `run_with_boundaries` 借用 `MemoryContextGuard`，在步界读取本线程的增长。
守卫退出时恢复先前绑定。`TaskAttributedFuture` 持有原上下文，构造、每次 poll 和析构
各自尝试绑定，守卫不跨 await。真实绑定切换、作用域退出或达到
1 MiB 量子时，上报当前线程的净增量。步界比较已计与本线程增量，只有越限才触发实际正上报。

正上报原子更新 Query 余额。更新后超过上限的报告可争取登记首因。第一个成功登记的报告保留
上报前用量和本次增量。内存层完成首因发布，安全点只看 `Open` 或完整的 `Exceeded`。
普通分配沿原分配器执行，越限在安全点以类型化失败交付。

`MemoryTrackingContext::growth` 返回本次操作独有的 `MemoryGrowth`。
`set_bytes` 提高余额前核对完整目标及差额，
`try_set_bytes` 额外检查池余量。真实分配在原同步范围内抵扣，退出退余，释放按原来源退款。
节点与 Query 的未兑现汇总已包含在已计中。Exchange 授信和 Root 发送位置只控制协议窗口。
即使已经 ACK，存活的发送别名仍持有真实分配。见 [ADR-0337](../../../../adr/ADR-0337-account-query-growth-before-allocation.md)。

例如旧表占 64 KiB，新表登记 96 KiB 后峰值为 160 KiB。实际分配 80 KiB，
操作结束退回剩余 16 KiB，已计为 144 KiB。旧表释放后剩下 80 KiB。
见 [增长与嵌套绑定测试](../../../../../novarocks/resource/memory/tests/it/query_context.rs)、
[异步绑定测试](../../../../../novarocks/resource/memory/tests/it/attribution_future_scope.rs)、
[实例峰值测试](../../../../../novarocks/execution/kernel/src/runtime/task_measurements/instance_tests.rs)
与 [ADR-0339](../../../../adr/ADR-0339-name-memory-contexts-by-lifetime.md)。

## 池满与物理压力

`MemoryPool` 的有效容量可以降低到零。完整已计达到有效容量时，当前步净增为正且
Task 子树达到 1 MiB 的 driver 停止新摄取。登记后复查余量、保证与原停止条件，
解绑后复核首因。原通知泵合并退款和扩容，在仅有 Task 重获保证时只唤醒相应等待者。
源头可以推进已有工作、空队列结束和原尾批，不能趁排空接收新输入。

`AggregationOperator` 在状态列新块的唯一登记后、分配前可以让出。
`drive` 从原列的初始化长度继续，保留组号、求值结果和原输入。同步键表仍在步界检查。
聚合取消时销毁已初始化部分，退回未用余额。已发送的 Exchange 或 Root 数据按原引用退款。

`pressure::decide` 从进程布局和同阶段样本推导有效容量。仅校正和本地保护扣除未兑现余额。
Worker 抓取读取最近完成周期的分配器样本及原时间，实时池和缓存指标各自取样。
系统分配器下保留池等待和 FE 仲裁，缺少 jemalloc 物理校正、回收及进程兜底。
见 [ADR-0345](../../../../adr/ADR-0345-park-growing-tasks-and-protect-the-worker-process.md)。

## 稳定归属与残留

分配尾标的 `RecordRef` 只有记录下标与代次。稳定 64 B 记录通过强引用、
真实 allocation count 与线程 slot pin 保活。内存上下文关闭时先封住旧路由，待已进入的
发布完成后，把仍存活的字节从 Query 转到节点残留。这个转账保持池总量。
之后异线程 free 同时减少残留和池。Task 终态与最后输出 holder 的退出分别取证。

## 分配归属与进程观测

Server 的 `GLOBAL` 已安装 `AttributingAllocator<Jemalloc>`；`--no-default-features` 使用同一协议的 `AttributingAllocator<System>` 诊断构建。`CountingAllocator` 保留为进程计数对照，`AllocatorSnapshot` 原字段继续有效。选择在链接期固定，jemalloc 配置、RSS/cgroup 和读数质量由 [ADR-0163](../../../../adr/ADR-0163-jemalloc-process-allocator-and-cgroup-memory-bound.md) 保持独立。

请求 <512 B 只计进程 small 段，不读 TLS。≥512 B 保持原对齐，在用户请求尾部增加 8 B token。tagged 请求事实包含实际尾部。底层 allocate/free/realloc 使用匹配的 Layout，失败保留旧块和原事实。普通小对象跨入 tagged 时依序使用 explicit、ambient、unattributed。

TLS 是无需析构的 const `Cell`，线程只有一个 Q=1 MiB 槽。切槽、同步作用域退出、没有 outer ambient 的显式 helper 退出及达到 Q 时直接发布或 flush。hook 返回后余额 <Q；在途的一笔操作没有先验大小上界。`Q × sampled pins` 排除了在途项，又是独立采样，不能当作瞬时物理峰值上界或结清证明。字节/序号先发布，count/unpin 合成最后一次状态更新。

`LocalMemoryManager::create_service_observation` 从观测区准备 16 条分片，整组返回作用域句柄。记录紧缺时先做有界回收，仍无法准备整组时返回带原因的未覆盖句柄。Service 的分片只做归属观测，开销由进程 headroom 承担。真实分配（含 R1 small）、slot pin 或强句柄都能保留记录。回收同时核对记录拥有者、实际分配计数与 pin。

`LaneShards::run` 只暴露同步闭包；线程首次使用顺序取号模 16，之后固定选片，TLS 不可用才按栈选片。私有同线程 guard 在正常返回及 unwind flush 并恢复 outer。未覆盖或所选分片封口时，owner scope 遮蔽外层 ambient，带来源分配落到本线程角色的未归属；合法 explicit 仍优先，遮蔽本身不进槽、不解析、不 pin。

`AttributedFuture::new(owner, make)` 在 owner 作用域调用构造闭包；每次 poll 与内部 future 就地 Drop 也安装 owner。Pending/Ready/unwind 后恢复外层，已 pin 的 future 不移动、不重复析构；取消和从未 poll 的 Drop 同样覆盖。spawn 不隐式继承。不能用跨 await 的公开 TLS guard。

`LaneShards::explicit_owner` 产生 R1 容器的显式 owner。覆盖态保留当前线程选择的 lane；未覆盖态遮蔽显式层，大块落到按角色的未归属且不发布 R1 small 事实。成功 small 分配后补一份事实，tagged 只由 wrapper 发布；grow/grow_zeroed/shrink 底层不能递归调用同一 helper。失败不变，跨阈值的强 owner 保活整个两段发布，allocator-api 零尺寸没有物理块、不发布。

角色名由应用在控制面登记静态字符串并显式冻结，unknown 编号 0，总容量 16；空名、重名、满表和冻结后登记均拒绝。线程启动时写入数字角色，hook 在选择 explicit/ambient 的同一次 TLS 读取中取得角色，不访问角色表。机制交付不代表生产角色已登记或线程已标记。

进程 small/tagged 计数、三类 tagged/R1 small、按角色的 unattributed、有符号盲区和对账、metadata 估计及绑定线程数分列。按查询/服务观测区另报容量、active、residual retained、pending reclaim，残留保留记录上的 tagged 与 R1 small 字节分别展示。RSS/cgroup/jemalloc 与请求/责任事实不能相加。池、Query 和残留 gauge 读取实时计数。

完整合同见 [ADR-0167](../../../../adr/ADR-0167-size-banded-allocation-attribution.md) 与其部分替代 [ADR-0197](../../../../adr/ADR-0197-observation-owner-shards-and-coverage-shadow.md)，验证入口见 [memory tests](../../../../../novarocks/resource/memory/tests/README.md)。当前阶段仅维护功能与数据正确性，归属/资金测量载体已退出；历史 Linux 成本结论仍只能按其原输入和版本解释，不能补为当前通过。Loom/Miri 与 unsafe 地址、别名和生命周期要求保留；本地 smoke、模型完成及文档检查不代替 Miri 地址验证。分片的争用收益尚未测量，线程选片正确不证明性能收益。

## 执行结构的独立持有

递归类型、schema 与投影的构造责任由实际 BE 作者承担，FE 保持纯构造。独立 FVT/child/field/schema 的小型 storage hold 只保活自己的有限结构；它不授予下一次分配权，也不能把整个 query 或构造主账挂在晚到引用上。共享不可变对象不重计 payload，真实最后引用退出才释放相应责任。此接缝与 allocator 归属、RSS 和 M07 result window 分别成立。

使用方式见 [执行类型与构造责任](typed-execution-types.md)，长期裁决见 [ADR-0176](../../../../adr/ADR-0176-recursive-execution-types-and-independent-storage-ownership.md)。文档不代替实际 producer/consumer、原拒绝和最后引用退出的功能验证。

## 容量检查与工具链升级

修改容量检查前，先找出额度是谁给的。调用方明确给出的上限要按原单位执行。按输入行数、有效位和偏移推算的大小用于操作预留，库内缓冲区可能更大。检查显式追加量、布局可表示性与真实申请失败，保留取消检查。不要从依赖版本推测库内头部、扩容方式或闭包大小。

以 Arrow 复制为例，临时索引和描述符表在操作结束后退出。交付前按基址排除原输入和索引已持有的存储，累计新增缓冲区的公开容量和随结果存活的守卫。宿主已单独登记的块只计一次。例如留存增长 80 字节，操作还剩 64 字节，只向同一宿主申请 16 字节。若申请被拒绝，保留原余额和原错误，清理本次结果。若已有余额足够，单个缓冲区超出估计也可以交付。见 [留存结算](../../../../../novarocks/scalar/functions/src/opaque_memory.rs)和 [ADR-0362](../../../../adr/ADR-0362-settle-retained-storage-from-public-capacities.md)。

升级时在工作树根目录核对 `rustup show active-toolchain`、`rustc -Vv` 和 `cargo -Vv`，复验容量边界、原错误、别名与释放。版本和来源由 Cargo 清单、锁文件与依赖政策管理，本地路径替换还需评审根 `[patch]`。资源代码、构建脚本和测试不嵌入或监听工作区锁文件。工具链身份保留在构建记录中，见 [ADR-0342](../../../../adr/ADR-0342-base-resource-limits-on-public-inputs.md)。

## 依赖方向的 review

改动 manifest 时，review 同时检查声明边与传递 normal closure；声明边包括默认 feature 未启用的 optional 与 target-specific 依赖：

- `novarocks-memory` 的 normal closure 和 normal 声明表保持为空。
- 核心 dev closure 不引入 `novarocks-*`、`arrow*` 或 `tokio`，中立测试工具可以进入；从 dev 根边进入后继续审查 helper 的 normal 传递闭包及可选能力。
- build dependency 只取得构建宿主能力；不要将它与产品 normal 能力或 dev 隔离混为一谈。

边界由 crate 结构与 review 维持，CI 不做依赖边界检查。图本身也不能判断一个只用算术实现的策略是否属于核心，更不能代替生命周期、并发和地址安全验证。依赖治理的职责与取舍见 [ADR-0190](../../../../adr/ADR-0190-dependency-direction-by-structure-and-review.md)；crate 隔离原则见 [ADR-0058](../../../../adr/ADR-0058-crate-boundaries-enforce-isolation-not-source-shape-guards.md)。
