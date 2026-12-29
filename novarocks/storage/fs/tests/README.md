# Filesystem conformance coverage

Use `cargo test --locked -p novarocks-fs --test it` for the shared tests. Pass a
module filter such as `dictionary_representation::` after `--test it` for a
single behavior. The workspace development runner also selects this target
with `package(=novarocks-fs)`.

| Module | Behavior protected |
| --- | --- |
| `it::access_path` | Local, object-store and HDFS path parsing, plus rejection of empty and overflowing read ranges. |
| `it::access_binding` | Bound local file reads, relative side files confined to the authorized root, unsupported and mixed schemes, secret redaction, and the file identity cache tail. |
| `it::native_oss` | A loopback HTTP service checks signed list and ordinary write requests. The client checks unsupported presigning and distinguishes the two 409 responses and the 429 response. |
| `it::lifecycle` | Cancellation, deadlines, close, and prevention of I/O after termination. |
| `it::reader` | Parquet projection, row group/page selection, absolute positions, and existing cache behavior; ORC root projection, stripe ownership, decoded values and synchronous refusal. |
| `it::async_reader` | Sync/async equivalence for decoded rows, absolute positions, and authorized range I/O. |
| `it::parquet_policy` | Standard and Arrow-hinted schemas use their own interpretation cache entries. |
| `it::reader_sizing` | Exact fixed-width batch sizing, the zero-byte target, zero-column batches, empty selections, and absolute positions. |
| `it::dictionary_representation` | Dictionary value object identity, fallback pages, absent statistics, compact string views, and policy-aware prepared/cold readers. |
| `it::parquet_probe` | OpenDAL reads a local Parquet file directly. The Parquet reader checks for three rows in one row group. |
| `it::writer_corpus` (UEA-4A-2 I00) | Frozen Spark/parquet-mr, PyArrow, Trino, and Flink files read through the current production FS reader with row-value and absolute-position oracles. |
| `it::parquet_session` (UEA-4A-2 I02) | One identity-bound footer across runs, incremental index capability, projected column/page planning without a decoder, small-file one-read reuse, and absolute positions. |

The [ORC corpus](data/writer-corpus/orc/README.md) has independent wire and writer oracles.
`it::reader` checks original file facts and error kinds, `it::async_reader` observes
actual GET ranges, coalescing, cache hits and interrupted reads. `it::reader_sizing`
checks dictionary expansion. `it::lifecycle` covers authorization, deadlines and
later compressed block failures. These tests require no external services.

Add public filesystem checks to the corresponding module in `tests/it`.
Iceberg and Worker tests cover run, runtime-filter, delete and split-claim
behavior. The system-test runner verifies 1FE+3BE behavior.

## UEA-4A-2 I01 停止信号实现者

| 来源 | 实际 owner 与投影 | 定向验证 |
| --- | --- | --- |
| BE Task | `WorkerTaskExecutionHost` 在准备前创建 Task `StopSource`；`BackendRunnableTask` 的首次 stand-down 和准备失败回滚发布停止。 | Worker Execution `execution_host::tests`；Worker Task registry 既有状态转移测试。 |
| FE 查询与统计任务 | FE 从 `QueryCancellationView::stop_token()` 取得只读 `StopToken`。原请求释放后，克隆与外部效果后的上下文仍能观察同一次停止。 | Frontend connector application、statistics、execution 定向测试。 |
| FE 维护尝试 | 独立维护 fence 使用 `StopSource`；请求视图与 fence 以 `any_of` 组合，保留原绝对 deadline。 | Frontend maintenance 定向测试。 |
| Connector 读写 | Iceberg、Paimon 的生产请求检查消费同一具体视图；Paimon 文件控制保留请求视图。StarRocks 参考实现的测试也使用该契约。 | 各 Connector 的取消与生命周期测试。 |
| FS source / range operation | `FileCancellation` 将请求视图、source 子树和原 deadline 交给文件操作；`FileRangeOperation` 分开发布结果与真实 Task 退出回执。 | FS `runtime::tests`、`range_operation::tests` 和 `it::lifecycle`。 |

## UEA-4A-2 I02 文件读取接点

`it::parquet_session` 验证准确文件身份和授权域、footer 跨 run 复用、按需补页索引、元数据阶段范围规划、小文件单次整文件读取以及绝对行位置。`it::reader` 验证单投影 push decoder 的列值、行组/页选择和既有缓存语义。`physical_reader::range_io::tests` 验证合并范围与原请求的准确映射；`range_operation::tests` 验证固定目标分段读取及结果与真实退出的分离。后续 G2/G3 的公平并发和后继窗口不由 I02 的串行 G1 测试宣称通过。
