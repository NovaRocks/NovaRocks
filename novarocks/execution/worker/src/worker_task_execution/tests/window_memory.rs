// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Exercise the real Worker allocator inside a Driver turn. A sorted
//! synthetic source keeps the sort's own working set out of the comparison.
use super::super::{
    CompiledTaskOptions, ProjectMetadataHost, ProjectMetadataJournal, TypeMaterializationHost,
    TypeMaterializationJournal, compile_rpc_package_with_metadata_hosts_for_test,
    execution_host::tests::{compiled_package_host::window_fixture, test_execution_runtime},
};
use super::node_fixture::RpcNodePreparation;
use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, StringArray, StringViewArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use novarocks_execution::{
    exec::{
        chunk::{Chunk, ChunkSchema, ChunkSchemaRef},
        operators::prepare_window_factory_for_test,
        pipeline::{
            driver::{Driver, DriverState},
            driver_step::DriverStep,
            input::PreparedInput,
            operator::{
                InputEncodingPolicy, OperatorLifecycle,
                input_construction::try_runtime_input_construction_factory,
            },
            operator_factory::OperatorFactory,
            pipeline::representation_construction_profile,
            shape::{SinkKernel, SinkStep, Source, SourceKernel, SourceStart, Transform},
            step::{NextStep, StepResult},
        },
    },
    runtime::{
        layout_probe::LayoutProbe, query_memory::QueryMemoryBinding,
        scalar_memory::test_support::task_state_for_test, task::ExecutionResult,
    },
};
use novarocks_execution_types::{
    AttemptId, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
    failure::{FailureClass, FailureProjection},
};
use novarocks_functions::{
    FunctionKind,
    testkit::{bundle_metadata, installed_functions},
};
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::{
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const MIB: u64 = 1 << 20;
const WIDTH: usize = 8192;
const ROWS: usize = 128;
const BATCHES: usize = 24;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Frame {
    Prefix,
    Peer,
    Partition,
}

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

fn program(frame: Frame, task: TaskIdentity, binding: &QueryMemoryBinding) -> Arc<LocalProgram> {
    let spec = match frame {
        Frame::Prefix => "ORDER BY k ROWS UNBOUNDED PRECEDING",
        Frame::Peer => "ORDER BY k RANGE UNBOUNDED PRECEDING",
        Frame::Partition => "",
    };
    let sql = format!(
        "SELECT k,payload,count(*) OVER ({spec}) FROM (VALUES (1,'a'),(2,'b')) t(k,payload)"
    );
    let definitions = bundle_metadata(&[&novarocks_aggregate_functions::AggregateFunctions]);
    let functions = Arc::new(installed_functions(|builder| {
        builder.register(
            definitions
                .definition("count", FunctionKind::Aggregate)
                .unwrap()
                .clone(),
        )
    }));
    let bytes = window_fixture(&sql, functions.clone());
    let interpreter = crate::execution_fixture::interpreter_with_functions(functions);
    let owner = RpcNodePreparation::new(task);
    let loan = owner.loan();
    let mut types = TypeMaterializationJournal::default();
    let mut projections = ProjectMetadataJournal::default();
    let compiled = binding
        .run_attributed(|| {
            compile_rpc_package_with_metadata_hosts_for_test(
                &interpreter,
                &bytes,
                CompiledTaskOptions {
                    pipeline_dop: NonZeroUsize::MIN,
                },
                &Control,
                &mut TypeMaterializationHost::new(&loan, &mut types),
                &mut ProjectMetadataHost::new(&loan, &mut projections),
            )
            .unwrap()
        })
        .unwrap();
    Arc::new(compiled.into_local_program_for_test())
}

#[derive(Default)]
struct Progress {
    generated: AtomicUsize,
    delivered: AtomicUsize,
    last: Mutex<Option<ArrayRef>>,
}

struct Ordered {
    schema: ChunkSchemaRef,
    progress: Arc<Progress>,
}

impl OperatorLifecycle for Ordered {
    fn name(&self) -> &str {
        "OrderedWindowInput"
    }
}
impl SourceKernel for Ordered {
    fn start(&self) -> SourceStart {
        SourceStart::Ready
    }
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let batch = self.progress.generated.fetch_add(1, Ordering::Relaxed);
        assert!(batch < BATCHES);
        // Allocate each batch independently, after Task attribution. No
        // prebuilt strings or shared buffers can supply the retained input.
        let text = format!("{batch:0>WIDTH$}");
        let columns =
            self.schema
                .slots()
                .iter()
                .map(|slot| -> ArrayRef {
                    match slot.field().data_type() {
                        DataType::Int32 => Arc::new(Int32Array::from(vec![1; ROWS])),
                        DataType::Int64 => Arc::new(Int64Array::from(vec![1; ROWS])),
                        DataType::Utf8 => Arc::new(StringArray::from_iter_values(
                            std::iter::repeat_n(text.as_str(), ROWS),
                        )),
                        DataType::Utf8View => Arc::new(StringViewArray::from_iter_values(
                            std::iter::repeat_n(text.as_str(), ROWS),
                        )),
                        ty => panic!("unexpected fixture type: {ty}"),
                    }
                })
                .collect();
        let batch_data = RecordBatch::try_new(self.schema.arrow_schema_ref(), columns).unwrap();
        let chunk = Chunk::try_new_with_chunk_schema(batch_data, self.schema.clone()).unwrap();
        let next = if batch + 1 == BATCHES {
            NextStep::Finished
        } else {
            NextStep::Runnable
        };
        Ok(StepResult::new(Some(chunk), next, 0))
    }
}

struct Consume {
    frame: Frame,
    progress: Arc<Progress>,
}

impl OperatorLifecycle for Consume {
    fn name(&self) -> &str {
        "WindowCountConsumer"
    }
}
impl InputEncodingPolicy for Consume {}
impl SinkKernel for Consume {
    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_chunk();
        let start = self
            .progress
            .delivered
            .fetch_add(chunk.len(), Ordering::Relaxed);
        let values = chunk
            .columns()
            .last()
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let payload = chunk
            .columns()
            .iter()
            .find(|c| matches!(c.data_type(), DataType::Utf8 | DataType::Utf8View))
            .unwrap();
        for i in 0..chunk.len() {
            let expected = if self.frame == Frame::Prefix {
                start + i + 1
            } else {
                ROWS * BATCHES
            };
            assert!(!values.is_null(i));
            assert_eq!(values.value(i), expected as i64);
            let text = if let Some(strings) = payload.as_any().downcast_ref::<StringArray>() {
                strings.value(i)
            } else {
                payload
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .value(i)
            };
            assert_eq!(text.len(), WIDTH);
            assert_eq!(text.parse::<usize>().unwrap(), (start + i) / ROWS);
        }
        if start + chunk.len() == ROWS * BATCHES {
            *self.progress.last.lock().unwrap() = Some(payload.clone());
        }
        Ok(SinkStep::new(NextStep::NeedInput, chunk.len() as u64))
    }
}

fn exercise(frame: Frame, limit: u64, should_exceed: bool) -> u64 {
    let manager = Arc::new(LocalMemoryManager::for_worker(128 * MIB, 64 * MIB, limit).unwrap());
    let query = manager.open_query(ExternalRef::new(37, 4), None).unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(37, 4), AttemptId::new(1).unwrap()).unwrap();
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let binding =
        QueryMemoryBinding::for_worker_context(execution, &manager, scope.clone()).unwrap();
    let runtime = test_execution_runtime(manager.clone());
    let _pump = runtime
        .node_memory()
        .attach_pool(manager.pool_handle().unwrap())
        .unwrap();
    let progress = Arc::new(Progress::default());
    let mut observed = None;
    let mut peak_at = (0, 0, 0);
    {
        let compiled = program(frame, task, &binding);
        let nodes = compiled.graph().nodes();
        let (index, input) = nodes
            .iter()
            .enumerate()
            .find_map(|(i, node)| match node.kind() {
                ProgramNodeKind::Analytic { input, .. } => Some((i, *input)),
                _ => None,
            })
            .unwrap();
        let schema =
            ChunkSchema::from_compiled_layout(nodes[input.index()].output_layout()).unwrap();
        let state = task_state_for_test(runtime.clone(), task, Some(binding)).unwrap();
        let factory = prepare_window_factory_for_test(
            compiled.clone(),
            ProgramNodeId::new(index),
            state.error_state(),
        )
        .unwrap();
        let mut window = factory.create(1, 0);
        let creation = try_runtime_input_construction_factory(
            representation_construction_profile().unwrap(),
            LayoutProbe::new("window Worker construction"),
            state.error_state(),
        )
        .unwrap();
        window.set_construction_factory(creation);
        window.prepare().unwrap();
        window.bind_runtime_state(&state).unwrap();
        let mut driver = Driver::new(
            1,
            vec![
                Box::new(Source::new(Ordered {
                    schema,
                    progress: progress.clone(),
                })),
                window,
                Box::new(Transform::hydrating(Consume {
                    frame,
                    progress: progress.clone(),
                })),
            ],
            None,
            Vec::new(),
            state,
            None,
        );
        let baseline = query.accounted_bytes();
        let mut consumers = Vec::new();
        loop {
            let step = driver.process(Duration::ZERO);
            let generated = progress.generated.load(Ordering::Relaxed);
            let delivered = progress.delivered.load(Ordering::Relaxed);
            if query.peak_bytes() > peak_at.0 {
                peak_at = (query.peak_bytes(), generated, delivered);
                consumers = query.top_consumers();
            }
            match step {
                DriverState::Ready => continue,
                DriverState::Finished => break,
                DriverState::Failed(failure) => {
                    observed = Some(failure);
                    break;
                }
                other => panic!("unexpected window state: {other:?}"),
            }
        }
        eprintln!(
            "Window {frame:?} limit={limit} baseline={baseline} peak={peak_at:?} consumers={consumers:?} failure={observed:?}"
        );
        assert!(peak_at.0 > baseline.max(0) as u64);
        assert!(!consumers.is_empty());
    }
    let delivered = progress.delivered.load(Ordering::Relaxed);
    let generated = progress.generated.load(Ordering::Relaxed);
    if should_exceed {
        let failure = observed
            .take()
            .expect("retaining the whole input must exceed the query limit");
        let first = scope.check_limit().unwrap_err();
        assert_eq!(failure.failure_fact().class(), FailureClass::Resource);
        assert_eq!(
            failure.failure_fact(),
            novarocks_memory_failure::ExceededMemoryLimitFailure(first).failure_fact()
        );
        assert_eq!(first.limit_bytes, limit);
        assert!(generated > 1 && generated < BATCHES);
        assert_eq!(delivered, 0);
        let detail = failure.safe_detail();
        let consumers =
            novarocks_execution_types::local_memory::LocalMemoryConsumers::decode(detail.as_str())
                .expect("expected the original local memory consumer snapshot");
        assert!(!consumers.is_empty());
        eprintln!(
            "Window {frame:?} original refusal {first:?}, generated={generated}, consumers={consumers:?}"
        );
    } else {
        assert!(observed.is_none(), "{observed:?}");
        assert_eq!(delivered, BATCHES * ROWS);
        assert_eq!(generated, BATCHES);
        let held = query.accounted_bytes();
        let last = progress.last.lock().unwrap().take().unwrap();
        assert!(!last.is_empty());
        drop(last);
        eprintln!(
            "Window {frame:?} held={held} released={}",
            query.accounted_bytes()
        );
        assert!(held > query.accounted_bytes());
    }
    runtime.shutdown_driver_execution().unwrap();
    runtime.shutdown_sink_io().unwrap();
    assert_eq!(query.accounted_bytes(), 0);
    peak_at.0
}

#[test]
fn window_only_retains_the_wide_input_until_its_frame_closes() {
    let limit = 12 * MIB;
    for frame in [Frame::Prefix, Frame::Peer, Frame::Partition] {
        let whole = frame != Frame::Prefix;
        let peak = exercise(frame, 64 * MIB, false);
        assert_eq!(peak > limit, whole);
        exercise(frame, limit, whole);
    }
}
