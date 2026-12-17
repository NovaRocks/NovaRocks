# Memory 行为与验证入口

| 测试位置 | 当前职责 |
|---|---|
| `tests/it/query_context.rs`、`availability.rs` | 原 QueryId 和尝试、增长抵扣、真实越限与条件放弃、池下降和残留退款 |
| `tests/it/attribution_*.rs`、`lane_observation.rs`、`owner_lifetime.rs` | 批量、跨线程释放、真实尾标、显式来源、遮蔽、退出与 unwind |
| `tests/attribution_*.rs`、`allocator_observation.rs`、`hook_contract.rs` | 分配器、进程级对账与角色登记，以及钩子本身不调用堆 |
| `tests/lane_region_exhaustion.rs`、`src/query_pool/tests.rs` | 独立进程耗尽完整服务区，私有记录库耗尽查询区，核对隔离与回收 |
| `src/lane/tests/loom.rs`、`src/query_pool/` | 代次、槽固定、同池竞争、首因、观察与关闭、最后远端释放的交错 |

`tools/ci/memory-model-checks.sh --all` 运行 Loom 和 System 分配器的 Miri 验证。
Unix 通知与完整服务区耗尽由原生测试覆盖。旧账户的预领、成员维护、债务与结清票据已退役。
执行层验证 driver 的通知和原输入保留，Worker 与适配层验证窗口和原失败投影。
用例清单不代表特定版本已经通过。
