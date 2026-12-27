---
id: ADR-0345
title: "Park growing Tasks and protect the Worker process using allocator samples"
domain: [memory-governance]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - {id: ADR-0163, scope: "Linux jemalloc symbol prefix and Worker allocator sampling"}
date: 2026-12-17
provenance:
  - "discussion: 2026-12-17 Worker pool pressure, physical accounting and process protection"
code-anchors:
  - "novarocks/resource/memory/src/pressure.rs (decide)"
  - "novarocks/execution/kernel/src/exec/pipeline/driver_step.rs (wait_for_growth)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_aggregate.rs (grow_states)"
  - "novarocks/execution/kernel/src/runtime/node_memory/pool.rs (PoolNotificationPump)"
  - "novarocks/worker/src/coordination/process_memory.rs (WorkerTaskControl::protect_process_memory)"
  - "novarocks-server/library/src/roles/worker/memory_pressure.rs (Controller::tick)"
---

## 问题

Worker 怎样让已经记账的查询在池满时释放执行线程，同时为池外开销留出空间，并在回收后仍逼近进程上限时保住其他查询？

## 背景与执行事实

| 责任 | 读数与用途 |
|---|---|
| Worker 查询池 | Q 是含残留和增长余额的池已计，F 是尚未兑现的增长余额。节点限额与 FE 仲裁采用完整已计。 |
| 执行 | Task 子树与当前步净增长用于判断是否暂停。原算子持有输入、进度和增长余额。 |
| 物理校正 | P 是启动时解析的进程上界，H 是头部预留，C 是文件缓存预算，B = P − H − C。E 是当前有效容量，初值 B。 |
| 分配器与缓存 | jemalloc 活跃页 A 用于校正，驻留量 J 决定回收和保护。缓存服务的有符号标记字节 K 随真实引用变化，索引权重只说明可命中的范围。 |

三条查询各持有 3 GiB、各登记 1.5 GiB，10 GiB 的池已有 13.5 GiB 已计，实物估算只有 9 GiB。即使没有触及进程线，也可能全部在等。反过来，C 库和分配器元数据可以让进程先到上限。两类压力各有解除途径。

## 考虑过的选项

- **采用步界限制与可续算登记。** 参考 Trino 484 的 Task 小额保证、池余量和分组让出。残留转移会只降低 Task 已计，增加一次跨线提示可避免无期限等待下一次池退款。
- **设计否决，同步分配内等待。** 覆盖面大，但调用者可能持有借用、共享锁或其他 driver 需要的执行线程，无法保证释放路径还能运行。
- **设计否决，单靠本地进程保护解堵。** 简化集群协调，却无法解除尚未兑现的增长互等。保留 ADR-0341 对关闭仲裁配置的拒绝。
- **成本否决，将所有内部扩表改为分段续算。** 可继续降低瞬时峰值，代价是改写键表迁移、借用和首错协议。优先选择已有独立存储边界的状态列。
- **采用分项采样和回收复核。** RisingWave 与 ClickHouse 提供百毫秒检查和提前回收的量级参照。仅按 A 超出预留就回收会反复处理无法清除的活跃页。仅用 J 缩池会持续计入脏页。Doris 的回收周期为 500 ms 量级，估算取消后的待释放量能减少连续中止，但慢退出时会低估当前压力。
- **采用 ADR-0163 的选项 6。** Linux 取消 jemalloc 符号前缀，使绑定到同一堆的普通 C 分配也进入物理读数。保留前缀便于隔离库，但只靠 cgroup 匿名页无法为 A、J 补回未覆盖的堆。macOS 保留前缀，System 构建用于诊断。

## 裁决

1. **先交付原失败。** 按 ADR-0318、0337、0339 归属和登记，必需增长可使余量为负，可选尝试仍可恰好用完。检查原停止、期限、限额与解绑后首因。只有本步净增为正、Task 至少 1 MiB 且 Q ≥ E 才新增限制。Task 保证与线程上报量子独立。
2. **只停新摄取与待分配的必需块。** 按 ADR-0307、0313 保留原步界、时间片与已接输入。原边可以排空，结束、关闭和已授信的传输继续。聚合按原列、已初始化长度和唯一余额续算，空输入收尾同样可让出。退款或扩池恢复余量时由原泵唤醒池等待者，只有某个 Task 降至 1 MiB 以下时定向唤醒。登记前后复查，醒后仍需核对条件。
3. **从布局校正。** 沿 ADR-0336、0342 使用原预算。每 100 ms 串行刷新，跳过错过的周期。初读 J ≥ 0.9P 时回收全部 arena 一次并重采。选定样本算 T = max(0, B − max(0, A − max(0, Q − F) − clamp(K, 0, C) − H))。E 取本次与上次 T 的较小值，首次以上次 B 计。缺少校正输入时保持 E，以 E 重置确认历史。回收后缺 A 仍可按新 J 保护，缺 J 仍可按完整的其他输入校正。抓取指标不刷新 Worker epoch。
4. **只按回收后的实际驻留量保护。** 回收成功且新 J ≥ P 时，在本进程仍可中止的原尝试中按正的 Qᵢ − Fᵢ 选最大查询，每轮最多一次，两次实际提交至少相隔 500 ms。不预扣预计释放，不积压。按 ADR-0218、0329、0335 保留原 Task、原逻辑执行与原语句的首因和累计效果。Process 与 Query 同为 131079，详情按范围区分。FE 继续用原完整报告的 E 与 Q，按实际参评者检查限额和压力。版本配对部署。
5. **关闭沿用原期限。** 按 ADR-0340 停止新周期和提交，先上报原截止点并立即排空。阻塞调用与宿主并行交回退出结果，窗口只收紧。超时仍由独立进程监督处理，迟归不能发起新动作。

## 接受的妥协（诚实记录）

采样、归属和真实释放有时差。相邻两次确认会推迟扩池。持续回收可能增加 CPU 与尾延迟，慢退出可能多停一条查询。普通 C 分配即使进入 A、J 也没有自动取得 Rust 查询归属。线程栈、独立堆和直接映射仍可能遗漏。RSS 与 cgroup 匿名页仅用于诊断。采样间突增仍可能发生系统 OOM。唯一满池节点持续缺测时，FE 可能无法解堵。

## 何时重新评估

实测键表换代主导峰值且迁移可分段时，再评估扩表续算。若连续回收拖慢尾部请求、重复中止明显或真实释放时间偏离 500 ms，依据回收后样本与退出时间复核节奏。出现 C 库绑定冲突、驻留估算长时间偏离匿名页，或有可替代的实物读数时，复核链接方式和校正来源。
