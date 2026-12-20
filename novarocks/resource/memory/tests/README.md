# Memory 行为与验证入口

| 测试位置 | 当前职责 |
|---|---|
| `tests/it/query_context.rs`、`availability.rs` | 原 QueryId 和尝试、增长抵扣、真实越限与条件放弃、池下降和残留退款 |
| `tests/it/attribution_*.rs`、`lane_observation.rs`、`owner_lifetime.rs` | 批量、跨线程释放、真实尾标、显式来源、遮蔽、退出与 unwind |
| `tests/it/counting.rs`、`tests/it/attribution/format.rs` | 局部分配器的重分配差额、失败、布局、对齐与清零 |
| `tests/it/isolated/`、`src/query_pool/tests.rs` | 独立进程核实全局对账、角色冻结和完整观测区耗尽。私有记录库验证查询区耗尽，均核实隔离与回收 |
| `tests/allocator_observation/` | 安装 CountingAllocator，核实进程分配、释放和真实快照 |
| `tests/attributing_allocator/` | 安装 AttributingAllocator，覆盖启动时的分配、显式归属与共享索引增长 |
| `tests/hook_contract/`、`tests/attribution_hook_contract/` | 分别安装 HookHeapProbe 和 MetadataProbe，核实钩子堆调用和首次访问线程局部状态时的分配 |
| `src/lane/tests/loom.rs`、`src/query_pool/` | 代次、槽固定、同池竞争、首因、观察与关闭、最后远端释放的交错 |

直接并行运行 libtest 时，全局对账、角色、观测区耗尽、依赖线程分片顺序及全进程故障计数的用例会启动自身。
子进程只执行所选测试。父进程核对入口标记及退出状态。

`tools/ci/memory-model-checks.sh --all` 运行 Loom 和 System 分配器的 Miri 验证。
Miri 为需要独立状态的用例分别启动解释器，其他公开契约一次选择多个主题。脚本核对每组实际通过的用例。
Unix 通知与完整服务区耗尽由原生测试覆盖。旧账户的预领、成员维护、债务与结清票据已退役。
执行层验证 driver 的通知和原输入保留，Worker 与适配层验证窗口和原失败投影。
用例清单不代表特定版本已经通过。
