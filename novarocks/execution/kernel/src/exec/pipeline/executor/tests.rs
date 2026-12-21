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

mod preparation;

use crate::exec::chunk::Chunk;
use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, mpsc};
use std::time::{Duration, Instant};

use arrow::array::{Array, Int32Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::exec::operators::{ResultSinkBuffer, ResultSinkFactory};
use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::exec::pipeline::driver::Driver;
use crate::exec::pipeline::global_driver_executor::{
    DriverBatch, DriverGroupCompletion, DriverRunner,
};
use crate::exec::pipeline::operator::Operator;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::task_context::TaskContext;

use crate::runtime::query_options::QueryOptions;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::{ExecutionRuntime, ExecutionRuntimeConfig};
use novarocks_execution_types::QueryId;
use novarocks_local_program::SlotId;

use super::{
    PreparedPipelineExecution, prepare_compiled_program_pipeline_execution_with_profiler,
    test_driver_executor,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;

fn test_execution_runtime() -> Arc<ExecutionRuntime> {
    static RUNTIME: OnceLock<Arc<ExecutionRuntime>> = OnceLock::new();
    Arc::clone(RUNTIME.get_or_init(|| {
        Arc::new(
            ExecutionRuntime::new(
                ExecutionRuntimeConfig {
                    driver_threads: 1,
                    driver_time_slice: crate::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                    exchange_send_buffer_bytes: 1024,
                    partitioning_buffer_bytes:
                        crate::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                    operator_buffer_chunks: 1,
                    local_exchange_buffer_mem_limit_per_driver: 1024,
                    local_exchange_max_buffered_rows: 1024,
                    runtime_filter_scan_wait_time_ms_override: None,
                    runtime_filter_wait_timeout_ms_override: None,
                    sink_io_worker_threads: 1,
                    sink_io_max_blocking_threads: 1,
                },
                crate::runtime::execution_runtime::test_execution_function_set(),
                crate::runtime::execution_runtime::test_memory_manager(),
            )
            .expect("test execution runtime"),
        )
    }))
}

fn test_runtime_state() -> Arc<RuntimeState> {
    Arc::new(RuntimeState::for_local_execution(
        None,
        None,
        None,
        None,
        None,
        Some(test_execution_runtime()),
    ))
}

fn test_runtime_state_with_construction_owner(_label: &'static str) -> Arc<RuntimeState> {
    Arc::new(RuntimeState::for_local_execution(
        None,
        None,
        None,
        None,
        None,
        Some(test_execution_runtime()),
    ))
}

struct ParkedSourceOperator {
    observable: Arc<Observable>,
    ready: Arc<AtomicBool>,
    cancel_calls: Arc<AtomicUsize>,
}

struct PanicOperator;

struct ActivationProbe {
    activations: Arc<AtomicUsize>,
    cancels: Arc<AtomicUsize>,
}

impl OperatorLifecycle for ActivationProbe {
    fn name(&self) -> &str {
        "ActivationProbe"
    }

    fn activate(&mut self, _state: &RuntimeState) -> ExecutionResult<()> {
        self.activations.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn cancel(&mut self) {
        self.cancels.fetch_add(1, Ordering::SeqCst);
    }
}

impl crate::exec::pipeline::shape::SourceKernel for ActivationProbe {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        unreachable!("a rejected driver cannot run work")
    }
}
impl OperatorLifecycle for ParkedSourceOperator {
    fn name(&self) -> &str {
        "ParkedSourceOperator"
    }

    fn cancel(&mut self) {
        self.cancel_calls.fetch_add(1, Ordering::SeqCst);
    }
}

impl crate::exec::pipeline::shape::SourceKernel for ParkedSourceOperator {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        let generation = self.observable.generation();
        assert!(
            !self.ready.load(Ordering::Acquire),
            "never-ready source must not produce output"
        );
        Ok(crate::exec::pipeline::step::StepResult::new(
            None,
            crate::exec::pipeline::step::NextStep::Wait(crate::exec::pipeline::step::WaitFact {
                reason: crate::exec::pipeline::step::WaitReason::Input,
                observable: self.observable.clone(),
                observed_generation: generation,
                deadline: None,
            }),
            0,
        ))
    }
}

impl OperatorLifecycle for PanicOperator {
    fn name(&self) -> &str {
        "PanicOperator"
    }
}

impl crate::exec::pipeline::shape::SourceKernel for PanicOperator {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        panic!("injected pipeline panic")
    }
}

fn manually_prepared_execution(
    driver: Driver,
    runtime_state: Arc<RuntimeState>,
    query_id: Option<QueryId>,
) -> PreparedPipelineExecution {
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        None,
        query_id,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new_prepared(1, runtime_state.error_state());
    let task = DriverRunner::new(
        driver,
        Arc::clone(&completion),
        Arc::clone(&task_ctx),
        Duration::from_millis(10),
    );
    PreparedPipelineExecution {
        tasks: DriverBatch::new(vec![task]),
        completion,
        task_ctx,
        runtime_state,
        task_profiler: None,
    }
}

struct TypedFailureSource {
    error: ExecutionFailure,
    during_activation: bool,
    failure_signals: Arc<AtomicUsize>,
}
impl OperatorLifecycle for TypedFailureSource {
    fn name(&self) -> &str {
        "TypedFailureSource"
    }
    fn activate(&mut self, _: &RuntimeState) -> ExecutionResult<()> {
        if self.during_activation {
            Err(self.error.clone())
        } else {
            Ok(())
        }
    }
    fn on_driver_failure(&mut self) {
        self.failure_signals.fetch_add(1, Ordering::SeqCst);
    }
}
impl crate::exec::pipeline::shape::SourceKernel for TypedFailureSource {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        Err(self.error.clone())
    }
}
fn run_typed_failure_source(error: ExecutionFailure, during_activation: bool) -> ExecutionFailure {
    use crate::exec::operators::NoopSinkOperatorFactory;
    use crate::exec::pipeline::operator_factory::OperatorFactory;
    let runtime_state = test_runtime_state();
    let failure_signals = Arc::new(AtomicUsize::new(0));
    let driver = Driver::new(
        7,
        vec![
            Box::new(crate::exec::pipeline::shape::Source::new(
                TypedFailureSource {
                    error: error.clone(),
                    during_activation,
                    failure_signals: Arc::clone(&failure_signals),
                },
            )),
            NoopSinkOperatorFactory::new().create(1, 7),
        ],
        None,
        vec![],
        Arc::clone(&runtime_state),
        None,
    );
    let running = manually_prepared_execution(driver, Arc::clone(&runtime_state), None).start();
    let original = running.join().expect_err("the actual operator failed");
    assert_eq!(original.cause(), error.cause());
    assert_eq!(failure_signals.load(Ordering::SeqCst), 1);
    assert_eq!(running.conclusion(), Some(Err(original.clone())));
    assert_eq!(
        running
            .stopped_fact()
            .expect("all actual drivers stopped")
            .conclusion(),
        Err(original.clone())
    );
    assert_eq!(
        runtime_state.error().expect("same runtime latch").cause(),
        error.cause()
    );
    let previous = running.conclusion().unwrap().unwrap_err();
    running.fail(novarocks_functions::KernelFailure::Internal(
        novarocks_functions::KernelDiagnostic::new("later identical-looking failure"),
    ));
    assert!(
        running
            .conclusion()
            .unwrap()
            .unwrap_err()
            .same_occurrence(&previous)
    );
    assert_eq!(running.join(), Err(original.clone()));
    assert_eq!(failure_signals.load(Ordering::SeqCst), 1);
    original
}
#[test]
fn initial_failure_start_does_not_read_its_own_submission() {
    for refuse in [false, true] {
        check_deferred_initial_failure(refuse);
    }
}

fn check_deferred_initial_failure(refuse: bool) {
    use novarocks_execution_types::{TaskConclusionPort, TaskFailurePhase};
    let owner = crate::runtime::task_control::test_support::DeferredOwner::new();
    let control = Arc::new(owner.view(TaskFailurePhase::Execution));
    let runtime_state = Arc::new(RuntimeState::new(
        None,
        None,
        None,
        None,
        None,
        Some(test_execution_runtime()),
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::for_task(
            control.clone(),
        )),
    ));
    let cancels = Arc::new(AtomicUsize::new(0));
    let driver = Driver::new(
        1,
        vec![Box::new(crate::exec::pipeline::shape::Source::new(
            ParkedSourceOperator {
                observable: Arc::new(Observable::new()),
                ready: Arc::new(AtomicBool::new(false)),
                cancel_calls: cancels.clone(),
            },
        ))],
        None,
        Vec::new(),
        runtime_state.clone(),
        None,
    );
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    let mut prepared = manually_prepared_execution(driver, runtime_state.clone(), None);
    if refuse {
        prepared.refuse_ready_reservation();
    }
    let running = prepared.start_failed(original.clone());
    assert_eq!(running.submitted_driver_count(), usize::from(!refuse));
    assert!(
        owner.accepted().is_none(),
        "handoff returns before any adjudication"
    );
    assert!(!control.is_stopped());
    owner.advance_all();
    let deadline = Instant::now() + Duration::from_secs(2);
    while running.stopped_fact().is_none() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(
        running.stopped_fact().is_some(),
        "a normally returned handoff releases start work and permits actual driver exit"
    );
    assert!(running.join().unwrap_err().same_occurrence(&original));
    assert_eq!(cancels.load(Ordering::SeqCst), 1);
    owner.advance_all();
    assert!(
        owner
            .accepted()
            .unwrap()
            .originating_failure()
            .unwrap()
            .same_occurrence(&original)
    );
    assert!(
        runtime_state
            .error_state()
            .exit_health_reporter()
            .failure()
            .is_none()
    );
}
#[test]
fn typed_failure_all_kernel_causes_survive_activation_pull_completion_and_runtime_latches() {
    use novarocks_functions::{KernelDiagnostic, KernelFailure};
    let diagnostic = || KernelDiagnostic::new("ResourceExhausted: identical diagnostic text");
    for error in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
        KernelFailure::InvalidProgram(diagnostic()),
        KernelFailure::Internal(diagnostic()),
        KernelFailure::Operational(diagnostic()),
        KernelFailure::InstanceFailed,
    ] {
        for activation in [true, false] {
            let result = run_typed_failure_source(error.clone().into(), activation);
            assert_eq!(
                std::error::Error::source(&result)
                    .unwrap()
                    .downcast_ref::<KernelFailure>(),
                Some(&error)
            );
            if !activation {
                assert_eq!(
                    result.site(),
                    Some(crate::runtime::task::OperatorFailureSite {
                        operator_ordinal: 0,
                        operation: crate::runtime::task::PipelineOperation::Pull,
                    })
                );
            }
        }
    }
}
#[test]
fn typed_failure_required_root_preserves_original_sparse_row_journal_and_typed_site() {
    use crate::exec::expr::fixtures::{RandArgument, program};
    use crate::runtime::task::ExecutionFailureCause;
    use novarocks_expression::RequiredExpressionRowError;
    use novarocks_functions::{RowDataError, Selection};
    use novarocks_local_program::ProgramNodeKind;
    let program = program(RandArgument::Input, false);
    let (node, site) = program
        .graph()
        .nodes()
        .iter()
        .find_map(|node| {
            let ProgramNodeKind::Project { exprs, .. } = node.kind() else {
                return None;
            };
            exprs.first().map(|site| (node.local_id(), *site))
        })
        .expect("the actual fixture contains a Project root");
    let error = RowDataError::new(1, "required row error is not a successful SQL NULL");
    let selection = Selection::try_sparse(101, &[0, 50, 100]).unwrap();
    let required =
        RequiredExpressionRowError::try_new(site.root, selection, error.clone()).unwrap();
    assert_eq!(required.batch_row(), 50);
    assert_eq!(required.root(), site.root);
    assert_eq!(required.error(), &error);
    let failure = run_typed_failure_source(
        ExecutionFailure::from(required.clone()).at_expression_node(node),
        false,
    );
    assert_eq!(failure.expression_node(), Some(node));
    assert_eq!(
        failure.cause(),
        &ExecutionFailureCause::RequiredRow(required)
    );
    assert!(matches!(
        RequiredExpressionRowError::try_new(site.root, selection, RowDataError::new(3, "outside")),
        Err(novarocks_functions::KernelFailure::Internal(_))
    ));
}

struct PrepareFailureFactory {
    error: ExecutionFailure,
    in_bind: bool,
}
impl crate::exec::pipeline::operator_factory::OperatorFactory for PrepareFailureFactory {
    fn name(&self) -> &str {
        "PrepareFailureFactory"
    }
    fn is_source(&self) -> bool {
        true
    }
    fn create(&self, _: i32, _: i32) -> Box<dyn Operator> {
        Box::new(crate::exec::pipeline::shape::Source::new(Self {
            error: self.error.clone(),
            in_bind: self.in_bind,
        }))
    }
}
impl OperatorLifecycle for PrepareFailureFactory {
    fn name(&self) -> &str {
        "PrepareFailureOperator"
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if self.in_bind {
            Ok(())
        } else {
            Err(self.error.clone())
        }
    }
    fn bind_runtime_state(&mut self, _: &RuntimeState) -> ExecutionResult<()> {
        Err(self.error.clone())
    }
}
impl crate::exec::pipeline::shape::SourceKernel for PrepareFailureFactory {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        panic!("preparation failure must prevent data work")
    }
}
#[test]
fn typed_failure_real_pipeline_preparation_and_binding_preserve_original_kernel_cause() {
    use crate::exec::pipeline::pipeline::DriverFactory;
    for in_bind in [false, true] {
        let original: ExecutionFailure =
            novarocks_functions::KernelFailure::ResourceExhausted.into();
        let context = Arc::new(TaskContext::new(
            None,
            test_runtime_state(),
            None,
            None,
            None,
            None,
        ));
        let driver_factory = DriverFactory::new(
            41,
            vec![Box::new(PrepareFailureFactory {
                error: original.clone(),
                in_bind,
            })],
            1,
        );
        let error = driver_factory
            .instantiate_drivers(&context)
            .err()
            .expect("actual preparation failed");
        assert_eq!(error, original);
        assert_eq!(error.site(), None);
    }
}

fn single_values_program() -> Arc<novarocks_local_program::LocalProgram> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![7]))]).unwrap();
    let chunk = crate::exec::chunk::typed_fixture::chunk(
        batch,
        &[SlotId::new(1)],
        &[novarocks_functions::FunctionValueType::new(
            DataType::Int32,
            false,
        )],
    );
    crate::exec::pipeline::builder::values_chunk_program(
        &chunk,
        novarocks_physical_plan::FragmentSink::Result,
    )
}

struct ScanHolderExitState {
    claims: AtomicUsize,
    terminations: AtomicUsize,
    closed: AtomicBool,
    armed: AtomicBool,
    end_of_stream: bool,
    data_waker: std::sync::Mutex<Option<std::task::Waker>>,
    exit_waker: std::sync::Mutex<Option<std::task::Waker>>,
    drop_entered: mpsc::Sender<()>,
    drop_release: std::sync::Mutex<mpsc::Receiver<()>>,
}
impl ScanHolderExitState {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let data = self.data_waker.lock().unwrap().take();
        let exit = self.exit_waker.lock().unwrap().take();
        for waker in [data, exit].into_iter().flatten() {
            waker.wake();
        }
    }
}

struct ScanHolderDropRelease(Option<mpsc::Sender<()>>);
impl ScanHolderDropRelease {
    fn release(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}
impl Drop for ScanHolderDropRelease {
    fn drop(&mut self) {
        self.release();
    }
}

struct ScanHolderStaticSource {
    state: Arc<ScanHolderExitState>,
    payload: std::sync::Mutex<Option<Chunk>>,
}
impl crate::exec::node::scan::ScanSource for ScanHolderStaticSource {
    fn bind(
        &self,
        _: crate::exec::node::scan::BoundScanRanges,
    ) -> ExecutionResult<Arc<dyn crate::exec::node::scan::ScanOp>> {
        let payload = self
            .payload
            .lock()
            .unwrap()
            .take()
            .expect("one original bound scan owner");
        Ok(Arc::new(ScanHolderBoundOp {
            state: self.state.clone(),
            payload: Some(payload),
        }))
    }
}

struct ScanHolderBoundOp {
    state: Arc<ScanHolderExitState>,
    payload: Option<Chunk>,
}
impl Drop for ScanHolderBoundOp {
    fn drop(&mut self) {
        if self.state.armed.load(Ordering::Acquire) {
            let _ = self.state.drop_entered.send(());
            let _ = self.state.drop_release.lock().unwrap().recv();
        }
        drop(self.payload.take());
    }
}
impl crate::exec::node::scan::ScanOp for ScanHolderBoundOp {
    fn stream_source(&self) -> Arc<dyn crate::exec::node::scan::ScanStreamSource> {
        Arc::new(ScanHolderStreamSource(self.state.clone()))
    }
    fn terminate(&self) -> ExecutionResult<()> {
        self.state.terminations.fetch_add(1, Ordering::SeqCst);
        self.state.close();
        Ok(())
    }
}

struct ScanHolderStreamSource(Arc<ScanHolderExitState>);
impl crate::exec::node::scan::ScanStreamSource for ScanHolderStreamSource {
    fn claim(
        &self,
        _: novarocks_connector_api::connector::read_stack::ConnectorTurn,
        _: Option<crate::runtime::profile::RuntimeProfile>,
        _: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) -> ExecutionResult<crate::exec::node::scan::ScanOutputStream> {
        self.0.claims.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(ScanHolderMetadataStream(self.0.clone())))
    }
}

// This stream has no async reader job or data: its bound Op owns the real
// Chunk. Only final Op destruction can release that actual Arrow payload.
struct ScanHolderMetadataStream(Arc<ScanHolderExitState>);
impl futures::Stream for ScanHolderMetadataStream {
    type Item = ExecutionResult<Chunk>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let mut waker = self.0.data_waker.lock().unwrap();
        *waker = Some(cx.waker().clone());
        if self.0.end_of_stream || self.0.closed.load(Ordering::Acquire) {
            std::task::Poll::Ready(None)
        } else {
            std::task::Poll::Pending
        }
    }
}
impl crate::exec::node::scan::ScanChunkStream for ScanHolderMetadataStream {
    fn take_exit_observation(
        self: std::pin::Pin<&mut Self>,
        _: Arc<dyn crate::runtime::task::ExecutionFailureReporter>,
    ) -> ExecutionResult<crate::exec::node::scan::ScanExitObservation> {
        let state = self.0.clone();
        Ok(crate::exec::node::scan::ScanExitObservation {
            body_proof: crate::exec::node::scan::ScanExitBodyProof::Included,
            actual_exit: Box::pin(futures::future::poll_fn(move |cx| {
                let mut waker = state.exit_waker.lock().unwrap();
                *waker = Some(cx.waker().clone());
                if state.closed.load(Ordering::Acquire) {
                    std::task::Poll::Ready(crate::exec::node::scan::ScanExitProof::Exited)
                } else {
                    std::task::Poll::Pending
                }
            })),
        })
    }
    fn close(
        self: std::pin::Pin<Box<Self>>,
        _: Arc<dyn crate::runtime::task::ExecutionFailureReporter>,
    ) -> futures::future::BoxFuture<'static, ExecutionResult<()>> {
        self.0.close();
        Box::pin(async { Ok(()) })
    }
}

type ScanHolderFixture = (
    Arc<novarocks_local_program::LocalProgram>,
    Arc<ScanHolderStaticSource>,
    Arc<ScanHolderExitState>,
    std::sync::Weak<dyn Array>,
    mpsc::Receiver<()>,
    ScanHolderDropRelease,
);

fn scan_holder_fixture(end_of_stream: bool) -> ScanHolderFixture {
    let (entered_send, entered) = mpsc::channel();
    let (release, release_recv) = mpsc::channel();
    let state = Arc::new(ScanHolderExitState {
        claims: AtomicUsize::new(0),
        terminations: AtomicUsize::new(0),
        closed: AtomicBool::new(false),
        armed: AtomicBool::new(false),
        end_of_stream,
        data_waker: std::sync::Mutex::new(None),
        exit_waker: std::sync::Mutex::new(None),
        drop_entered: entered_send,
        drop_release: std::sync::Mutex::new(release_recv),
    });
    let program = crate::runtime::task::scan::compiled_fixture::scan_program(1, false);
    let chunk = crate::runtime::task::scan::compiled_fixture::scan_chunk(
        &program,
        &[7, 11, 19],
        &[7, 11, 19],
    );
    let payload = Arc::downgrade(&chunk.columns()[0]);
    let source = Arc::new(ScanHolderStaticSource {
        state: state.clone(),
        payload: std::sync::Mutex::new(Some(chunk)),
    });
    (
        program,
        source,
        state,
        payload,
        entered,
        ScanHolderDropRelease(Some(release)),
    )
}

fn prepare_bound_scan_holder(
    program: Arc<novarocks_local_program::LocalProgram>,
    source: &ScanHolderStaticSource,
) -> PreparedPipelineExecution {
    let op = crate::exec::node::scan::ScanSource::bind(
        source,
        crate::exec::node::scan::BoundScanRanges::None,
    )
    .unwrap();
    let mut bindings = ScanBindings::default();
    bindings.insert(crate::runtime::task::scan::compiled_fixture::SCAN_NODE, op);
    prepare_compiled_program_pipeline_execution_with_profiler(
        program,
        Box::new(crate::exec::operators::NoopSinkOperatorFactory::new()),
        ExchangeBindings::default(),
        bindings,
        crate::runtime::task::CompiledWriterBindings::default(),
        None,
        None,
        1,
        test_runtime_state_with_construction_owner("scan-holder-exit"),
        Arc::new(crate::runtime::task::io::NoopTaskEventSink),
    )
    .unwrap()
}

#[test]
fn bound_scan_control_cancel_joins_its_final_capture_while_running_handle_survives() {
    let (plan, source, state, payload, entered, mut release) = scan_holder_fixture(false);
    let prepared = prepare_bound_scan_holder(plan, &source);
    state.armed.store(true, Ordering::Release);
    let running = prepared.start();
    let deadline = Instant::now() + Duration::from_secs(2);
    while state.claims.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let claimed_before_cancel = state.claims.load(Ordering::SeqCst);
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    running.cancel(original.clone());
    running.cancel(original.clone());
    let drop_started = entered.recv_timeout(Duration::from_secs(2)).is_ok();
    let stopped_before_drop_return = running.stopped_fact();
    let real_data_still_held = payload.upgrade().is_some();
    release.release();
    let result = running.join();
    let data_retired_before_handle_drop = payload.upgrade().is_none();
    drop(running);
    assert_eq!(claimed_before_cancel, 1);
    assert!(
        drop_started,
        "the original driver must own the final bound scan Drop"
    );
    assert!(stopped_before_drop_return.is_none());
    assert!(real_data_still_held);
    assert!(
        data_retired_before_handle_drop,
        "a retained Running handle owns no scan data"
    );
    assert_eq!(state.terminations.load(Ordering::SeqCst), 1);
    assert!(result.unwrap_err().same_occurrence(&original));
}

#[test]
fn bound_scan_normal_eos_joins_its_final_capture_without_canceling_the_source() {
    let (plan, source, state, payload, entered, mut release) = scan_holder_fixture(true);
    let prepared = prepare_bound_scan_holder(plan, &source);
    state.armed.store(true, Ordering::Release);
    let running = prepared.start();
    let drop_started = entered.recv_timeout(Duration::from_secs(2)).is_ok();
    let stopped_before_drop_return = running.stopped_fact();
    let real_data_still_held = payload.upgrade().is_some();
    release.release();
    let result = running.join();
    let data_retired_before_handle_drop = payload.upgrade().is_none();
    drop(running);
    assert!(drop_started);
    assert!(stopped_before_drop_return.is_none());
    assert!(real_data_still_held);
    assert!(data_retired_before_handle_drop);
    assert_eq!(state.claims.load(Ordering::SeqCst), 1);
    assert_eq!(state.terminations.load(Ordering::SeqCst), 0);
    result.unwrap();
}

#[test]
fn stopped_dormant_scan_joins_unclaimed_data_through_its_original_driver() {
    use crate::exec::fragment::program::{FragmentContractVersion, FragmentNodeId};
    use crate::runtime::task::{
        CompiledTaskSubmission, ExchangeInputAssignments, InstanceOrdinal, LocalTaskOutcome,
        LocalTaskPrepareContext, PreparedTaskExecution, ScanAssignments, TaskInstanceSpec, TaskKey,
        TaskRuntimeOptions, TaskSinkAssignment,
    };
    use std::collections::BTreeMap;
    use std::num::NonZeroUsize;
    let (program, source, state, payload, entered, mut release) = scan_holder_fixture(false);
    let scan = *program.scan_inputs().keys().next().unwrap();
    let physical_scan = crate::runtime::task::scan::compiled_fixture::SCAN_NODE;
    let sources = BTreeMap::from([(scan, source as Arc<dyn crate::exec::node::scan::ScanSource>)]);
    let owner = crate::runtime::task_control::test_support::Owner::new();
    let control = Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Preparation));
    let identity = control.identity();
    let instance = TaskInstanceSpec::new(
        FragmentContractVersion::CURRENT,
        identity.query_execution_id().query_id(),
        TaskKey::new(novarocks_cluster_types::UniqueId::new(98_711, 1)),
        ScanAssignments::try_new(BTreeMap::from([(
            FragmentNodeId::new(physical_scan),
            crate::exec::node::scan::BoundScanRanges::None,
        )]))
        .unwrap(),
        ExchangeInputAssignments::default(),
        TaskSinkAssignment::None,
        TaskRuntimeOptions::new(QueryOptions::default(), false),
        NonZeroUsize::MIN,
        InstanceOrdinal::try_new(1).unwrap(),
    );
    let submission = CompiledTaskSubmission::try_new(program, sources, instance).unwrap();
    let context = LocalTaskPrepareContext::default()
        .with_execution_runtime(test_execution_runtime())
        .with_task_control(control.clone())
        .with_result_identity(identity)
        .with_completion_work(owner.issue_fixture_completion_work());
    let dormant = crate::runtime::task::prepare_compiled_task(submission, context).unwrap();
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    control.report_failure(original.clone());
    let _ = control.accepted().unwrap();
    state.armed.store(true, Ordering::Release);
    let mut slot = Some(dormant);
    let running = PreparedTaskExecution::try_drain_stopped(&mut slot).unwrap();
    let drop_started = entered.recv_timeout(Duration::from_secs(2)).is_ok();
    let terminal_before_drop_return = running.stopped_fact();
    let real_data_still_held = payload.upgrade().is_some();
    release.release();
    let terminal = running.join();
    let data_retired_before_handle_drop = payload.upgrade().is_none();
    drop(running);
    assert!(slot.is_none());
    assert!(drop_started);
    assert!(terminal_before_drop_return.is_none());
    assert!(real_data_still_held);
    assert!(data_retired_before_handle_drop);
    assert_eq!(state.claims.load(Ordering::SeqCst), 0);
    assert_eq!(state.terminations.load(Ordering::SeqCst), 1);
    match terminal.outcome() {
        LocalTaskOutcome::Failed(error) => assert!(error.cause().same_occurrence(&original)),
        other => panic!("the original preparation failure must remain selected: {other:?}"),
    }
}

#[test]
fn prepared_pipeline_defers_submission_until_start_then_joins() {
    let handle = ResultSinkBuffer::new();
    let prepared = super::prepare_compiled_program_pipeline_execution(
        single_values_program(),
        Box::new(ResultSinkFactory::new(handle.clone())),
        ExchangeBindings::default(),
        None,
        1,
        test_runtime_state_with_construction_owner("compiled deferred driver fixture"),
        Arc::new(crate::runtime::task::io::NoopTaskEventSink),
    )
    .expect("prepare pipeline without submitting drivers");

    assert_eq!(prepared.driver_count(), 1);
    assert_eq!(prepared.submitted_driver_count(), 0);
    assert!(handle.take_chunks().is_empty());

    let running = prepared.start();
    assert_eq!(running.submitted_driver_count(), 1);
    running
        .join()
        .expect("started pipeline must finish locally");

    assert_eq!(
        handle.take_chunks().iter().map(Chunk::len).sum::<usize>(),
        1
    );
}

// This is a test-only pipeline lifecycle stimulus, not an SQL SLEEP
// implementation. The normal receiver owns accepted/prepared input while
// the driver blocks in the exact RuntimeErrorState interruptible waiter.
struct CancellableWaitFactory;
impl OperatorFactory for CancellableWaitFactory {
    fn name(&self) -> &str {
        "CancellableWait"
    }
    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        Box::new(crate::exec::pipeline::shape::Transform::hydrating(
            CancellableWait {
                runtime_error: None,
            },
        ))
    }
}
struct CancellableWait {
    runtime_error: Option<Arc<crate::runtime::runtime_state::RuntimeErrorState>>,
}
impl OperatorLifecycle for CancellableWait {
    fn name(&self) -> &str {
        "CancellableWait"
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.runtime_error = Some(state.error_state());
        Ok(())
    }
}
impl crate::exec::pipeline::operator::InputEncodingPolicy for CancellableWait {}
impl crate::exec::pipeline::shape::TransformKernel for CancellableWait {
    fn apply(
        &mut self,
        _ctx: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        input: crate::exec::pipeline::input::PreparedInput,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        let chunk = input.into_uncovered_chunk()?;
        let runtime_error = self.runtime_error.as_ref().ok_or_else(|| {
            ExecutionFailure::from_domain(
                crate::runtime::runtime_state::RuntimeBindingFailure::MissingExecutionRuntime,
            )
        })?;
        // Keep the original 60-second wait. Only cancellation can let this
        // fixture meet the two-second physical-join deadline below.
        runtime_error.wait_interruptibly(Duration::from_secs(60))?;
        let rows = u64::try_from(chunk.len()).expect("fixture rows fit u64");
        Ok(crate::exec::pipeline::step::StepResult::new(
            Some(chunk),
            crate::exec::pipeline::step::NextStep::NeedInput,
            rows,
        ))
    }
}

#[test]
fn cancelled_sleep_physically_joins_before_the_next_single_thread_pipeline() {
    // The historical test name is retained as a tracking key. The
    // stimulus is now CancellableWait, not compiled SLEEP capability;
    // both use this same real runtime waiting/cancellation owner.
    // This dedicated executor has exactly one physical execution thread.
    let runtime = Arc::new(
        ExecutionRuntime::new(
            test_execution_runtime().config().clone(),
            crate::runtime::execution_runtime::test_execution_function_set(),
            crate::runtime::execution_runtime::test_memory_manager(),
        )
        .unwrap(),
    );
    assert_eq!(runtime.config().driver_threads, 1);
    let slot = SlotId::new(1);
    let input_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&input_schema),
        vec![Arc::new(Int64Array::from(vec![1; 4096]))],
    )
    .unwrap();
    let input_type = novarocks_functions::FunctionValueType::new(DataType::Int64, false);
    let chunk = crate::exec::chunk::typed_fixture::chunk(batch, &[slot], &[input_type]);
    let prepare = |factories: Vec<Box<dyn OperatorFactory>>| {
        let state = Arc::new(RuntimeState::new(
            None,
            None,
            None,
            None,
            None,
            Some(Arc::clone(&runtime)),
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        ));
        let output = ResultSinkBuffer::new();
        let graph = super::PipelineGraph {
            root_id: 0,
            work_pages: crate::exec::pipeline::driver_step::WorkPages::ENGINE,
            pipelines: vec![crate::exec::pipeline::builder::PipelinePlan {
                id: 0,
                factories,
                dop: 1,
                needs_sink: true,
            }],
        };
        let prepared = super::prepare_pipeline_execution_from_graph(
            graph,
            Box::new(ResultSinkFactory::new(output.clone())),
            None,
            None,
            1,
            Arc::clone(&state),
            None,
            None,
            None,
            Arc::new(crate::runtime::task::io::NoopTaskEventSink),
            true,
            None,
        )
        .unwrap();
        (prepared, state, output)
    };
    let (prepared, state, output) = prepare(vec![
        Box::new(crate::exec::operators::ValuesSourceFactory::new(chunk, 1)),
        Box::new(CancellableWaitFactory),
    ]);
    let running = prepared.start();
    let deadline = Instant::now() + Duration::from_secs(2);
    while state.error_state().waiting_count() == 0 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let entered_wait = state.error_state().waiting_count() == 1;
    let original_cancel: ExecutionFailure =
        crate::runtime::task::TaskCancelDetail::new("cancel actual SLEEP".to_string()).into();
    running.cancel(original_cancel.clone());
    assert!(state.error().unwrap().same_occurrence(&original_cancel));
    let cancellation = state.error().expect("cancel installed its actual cause");
    let (tx, rx) = mpsc::channel();
    let join = std::thread::spawn(move || {
        let result = running.join();
        let stopped = running
            .stopped_fact()
            .expect("join proves physical driver exit");
        assert_eq!(stopped.conclusion(), result);
        assert_eq!(running.conclusion(), Some(result.clone()));
        tx.send(result).unwrap();
    });
    let result = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("cancel must drain the physical waiting driver");
    join.join().unwrap();
    assert!(
        entered_wait,
        "the single execution thread must enter its actual wait before cancellation"
    );
    assert!(result.as_ref().unwrap_err().same_occurrence(&cancellation));
    assert_eq!(
        result.map_err(|source| source.detail().to_owned()),
        Err("cancel actual SLEEP".to_owned())
    );
    assert_eq!(state.error_state().waiting_count(), 0);
    assert!(
        output.take_chunks().is_empty(),
        "cancelled transform must publish no partial chunk"
    );

    let next_type = novarocks_functions::FunctionValueType::new(DataType::Int32, false);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![7]))],
    )
    .unwrap();
    let next = crate::exec::chunk::typed_fixture::chunk(batch, &[slot], &[next_type]);
    let (prepared, _, output) = prepare(vec![Box::new(
        crate::exec::operators::ValuesSourceFactory::new(next, 1),
    )]);
    let running = prepared.start();
    let (tx, rx) = mpsc::channel();
    let join = std::thread::spawn(move || {
        let result = running.join();
        let stopped = running
            .stopped_fact()
            .expect("join proves physical driver exit");
        assert_eq!(stopped.conclusion(), result);
        assert_eq!(running.conclusion(), Some(result.clone()));
        tx.send(result).unwrap();
    });
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2))
            .expect("the freed single execution thread must run the next pipeline"),
        Ok(())
    );
    join.join().unwrap();
    assert_eq!(
        output.take_chunks().iter().map(Chunk::len).sum::<usize>(),
        1
    );
}

#[test]
fn failed_start_cleans_prepared_driver_without_activation() {
    check_start_without_activation(false);
}

#[test]
fn refused_ready_storage_reports_original_resource_failure_without_activation() {
    check_start_without_activation(true);
}

fn check_start_without_activation(refuse: bool) {
    let runtime_state = test_runtime_state();
    let activations = Arc::new(AtomicUsize::new(0));
    let cancels = Arc::new(AtomicUsize::new(0));
    let driver = Driver::new(
        1,
        vec![Box::new(crate::exec::pipeline::shape::Source::new(
            ActivationProbe {
                activations: Arc::clone(&activations),
                cancels: Arc::clone(&cancels),
            },
        ))],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        None,
    );

    let mut prepared = manually_prepared_execution(driver, runtime_state.clone(), None);
    if refuse {
        use crate::runtime::task::ExecutionFailureCause;
        use novarocks_functions::allocation_failure::AllocationRefusal;
        use std::collections::TryReserveError;

        prepared.refuse_ready_reservation();
        let running = prepared.start();
        assert_eq!(running.submitted_driver_count(), 0);
        let failure = running.join().unwrap_err();
        let ExecutionFailureCause::Domain(source) = failure.cause() else {
            panic!("expected allocation failure")
        };
        let refusal = source
            .downcast_ref::<AllocationRefusal<TryReserveError>>()
            .unwrap();
        assert_eq!(
            refusal.original(),
            &Vec::<u8>::new().try_reserve(usize::MAX).unwrap_err()
        );
    } else {
        let running = prepared.start_failed(novarocks_functions::KernelFailure::Internal(
            novarocks_functions::KernelDiagnostic::new("injected prestart failure"),
        ));
        assert_eq!(
            running.join().map_err(|source| source.detail().to_owned()),
            Err("injected prestart failure".to_owned())
        );
    }
    assert_eq!(activations.load(Ordering::SeqCst), 0);
    assert_eq!(cancels.load(Ordering::SeqCst), 1);
}

#[test]
fn running_pipeline_cancel_wakes_local_driver_and_drains() {
    let runtime_state = test_runtime_state();
    let observable = Arc::new(Observable::try_bounded(1).unwrap());
    let ready = Arc::new(AtomicBool::new(false));
    let cancel_calls = Arc::new(AtomicUsize::new(0));
    let driver = Driver::new(
        1,
        vec![Box::new(crate::exec::pipeline::shape::Source::new(
            ParkedSourceOperator {
                observable: Arc::clone(&observable),
                ready,
                cancel_calls: Arc::clone(&cancel_calls),
            },
        ))],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        None,
    );
    let schedule_state = driver.schedule_state();
    let running = manually_prepared_execution(driver, Arc::clone(&runtime_state), None).start();

    let deadline = Instant::now() + Duration::from_secs(1);
    while !schedule_state.is_in_blocked() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        schedule_state.is_in_blocked(),
        "test driver must be genuinely parked before cancellation: parked={} observers={} conclusion={:?} error={:?}",
        schedule_state.is_in_blocked(),
        observable.num_observers(),
        running.conclusion(),
        runtime_state.error()
    );
    assert!(
        matches!(
            observable.try_subscribe(Arc::new(|| {})),
            Err(crate::runtime::observable::ObservableCapacityError::CapacityExceeded)
        ),
        "the parked driver owns the source's only scoped wake slot"
    );

    running.cancel(crate::runtime::task::TaskCancelDetail::new(
        "local cancel".to_string(),
    ));
    assert_eq!(
        running.join().map_err(|source| source.detail().to_owned()),
        Err("local cancel".to_owned()),
        "cancel must remain a fragment-local terminal result after the submitted driver drains"
    );
    assert_eq!(
        cancel_calls.load(Ordering::SeqCst),
        1,
        "an externally cancelled parked driver must cancel its operators before drop"
    );
    let _released = observable
        .try_subscribe(Arc::new(|| {}))
        .expect("actual driver exit releases the source slot");
}

#[test]
fn query_deadline_wakes_driver_even_without_join() {
    assert_query_deadline_wakes_driver(false, true);
}

#[test]
fn replay_shortens_the_deadline_of_an_already_parked_driver() {
    assert_query_deadline_wakes_driver(true, true);
}

#[test]
fn inherited_root_deadline_wakes_driver_with_synthetic_options() {
    assert_query_deadline_wakes_driver(false, false);
}

fn assert_query_deadline_wakes_driver(replay: bool, carries_session_run_time: bool) {
    let initial = Duration::from_secs(if replay { 60 } else { 1 });
    let query_max_run_time_ms = carries_session_run_time.then_some(initial.as_secs() * 1_000);
    let deadline =
        crate::runtime::query_options::InstalledQueryDeadline::new(Instant::now() + initial);
    let runtime_state = Arc::new(RuntimeState::for_local_execution(
        Some(QueryOptions {
            query_max_run_time_ms,
            query_deadline: Some(deadline.clone()),
            ..Default::default()
        }),
        None,
        None,
        None,
        None,
        None,
    ));
    let observable = Arc::new(Observable::try_bounded(1).unwrap());
    let ready = Arc::new(AtomicBool::new(false));
    let cancel_calls = Arc::new(AtomicUsize::new(0));
    let driver = Driver::new(
        3,
        vec![Box::new(crate::exec::pipeline::shape::Source::new(
            ParkedSourceOperator {
                observable: Arc::clone(&observable),
                ready: Arc::clone(&ready),
                cancel_calls,
            },
        ))],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        None,
    );
    let schedule_state = driver.schedule_state();
    let running = manually_prepared_execution(driver, Arc::clone(&runtime_state), None).start();

    let park_deadline = Instant::now() + Duration::from_secs(1);
    while !schedule_state.is_in_blocked() && Instant::now() < park_deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        schedule_state.is_in_blocked(),
        "driver must be parked before the deadline: parked={} observers={} conclusion={:?} error={:?}",
        schedule_state.is_in_blocked(),
        observable.num_observers(),
        running.conclusion(),
        runtime_state.error()
    );
    assert!(
        matches!(
            observable.try_subscribe(Arc::new(|| {})),
            Err(crate::runtime::observable::ObservableCapacityError::CapacityExceeded)
        ),
        "the parked driver owns the source's only scoped wake slot"
    );

    if replay {
        let expired = Instant::now();
        assert!(deadline.shorten(expired));
        assert!(!deadline.shorten(expired + initial));
        test_driver_executor().query_deadline_shortened(&deadline);
    }
    let observe_by = Instant::now() + Duration::from_secs(2);
    while running.stopped_fact().is_none() && Instant::now() < observe_by {
        std::thread::sleep(Duration::from_millis(1));
    }
    let stopped = running.stopped_fact();
    if stopped.is_none() {
        running.cancel(crate::runtime::task::TaskCancelDetail::new(
            "test cleanup after deadline".to_owned(),
        ));
        ready.store(true, Ordering::Release);
        observable.notify_observers();
    }

    let fact = stopped.expect("the deadline must wake the driver and obtain actual exit");
    let result = running.join();
    assert_eq!(fact.conclusion(), result);
    let detail = query_max_run_time_ms
        .map(|timeout_ms| format!("query timed out after {timeout_ms} ms"))
        .unwrap_or_else(|| "query deadline elapsed".to_owned());
    assert_eq!(
        result.map_err(|source| source.detail().to_owned()),
        Err(detail)
    );
    assert!(
        !schedule_state.is_in_blocked(),
        "timeout join must return only after the parked driver drains"
    );
    let _released = observable
        .try_subscribe(Arc::new(|| {}))
        .expect("timeout drain releases the source slot");
}

#[test]
fn driver_panic_is_a_local_error_and_does_not_cancel_the_query() {
    let query_id = QueryId::new(92_001, 92_002);
    let runtime_state = Arc::new(RuntimeState::for_local_execution(
        None,
        None,
        Some(query_id),
        None,
        None,
        Some(test_execution_runtime()),
    ));
    let driver = Driver::new(
        2,
        vec![Box::new(crate::exec::pipeline::shape::Source::new(
            PanicOperator,
        ))],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        None,
    );

    let error = manually_prepared_execution(driver, runtime_state, Some(query_id))
        .start()
        .join()
        .expect_err("driver panic must become a fragment-local error");
    assert!(
        error
            .detail()
            .contains("panic in driver execution: injected pipeline panic")
    );
    assert!(error.detail().contains("injected pipeline panic"));
}
#[derive(Debug)]
struct StartSourceStorage {
    bytes: Vec<u8>,
    dropped: Arc<AtomicUsize>,
}
impl Drop for StartSourceStorage {
    fn drop(&mut self) {
        assert_eq!(self.bytes.len(), 4096);
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}
struct StartSecondary {
    _storage: Arc<StartSourceStorage>,
}
struct StartPrimary {
    storage: Option<Arc<StartSourceStorage>>,
    control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
}
impl Drop for StartPrimary {
    fn drop(&mut self) {
        assert!(self.control.local_exit_fault().is_some());
        std::panic::panic_any(StartSecondary {
            _storage: self.storage.take().unwrap(),
        });
    }
}
#[derive(Debug)]
struct StartSourceProbe {
    storage: Option<Arc<StartSourceStorage>>,
    entered: Arc<AtomicBool>,
    gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    unknown: bool,
    control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
}
impl std::fmt::Display for StartSourceProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("test source with actual retained storage")
    }
}
impl std::error::Error for StartSourceProbe {}
impl novarocks_failure_types::FailureProjection for StartSourceProbe {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Unexpected,
            novarocks_failure_types::FailureReason::new(
                novarocks_failure_types::domain::EXECUTION,
                std::num::NonZeroU16::new(65000).unwrap(),
            ),
        )
    }
}
impl Drop for StartSourceProbe {
    fn drop(&mut self) {
        self.entered.store(true, Ordering::SeqCst);
        if self.unknown {
            std::panic::panic_any(StartPrimary {
                storage: self.storage.take(),
                control: self.control.clone(),
            });
        }
        let (lock, cv) = &*self.gate;
        let mut open = lock.lock().unwrap();
        while !*open {
            open = cv.wait(open).unwrap();
        }
        drop(open);
        drop(self.storage.take());
    }
}
struct StartKernelProbe {
    polls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
}
impl Drop for StartKernelProbe {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}
impl OperatorLifecycle for StartKernelProbe {
    fn name(&self) -> &str {
        "start_actual_storage_probe"
    }
}
impl crate::exec::pipeline::shape::SourceKernel for StartKernelProbe {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        Ok(crate::exec::pipeline::step::StepResult::new(
            None,
            crate::exec::pipeline::step::NextStep::Finished,
            0,
        ))
    }
}
type StartSourceProbeFixture = (
    PreparedPipelineExecution,
    ExecutionFailure,
    Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    Arc<AtomicBool>,
    Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    std::sync::Weak<StartSourceStorage>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
);

fn start_source_probe(unknown: bool) -> StartSourceProbeFixture {
    let runtime = Arc::new(RuntimeState::default());
    let control = runtime.error_state();
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    control.set_error(original);
    let polls = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let driver = Driver::new(
        912,
        vec![Box::new(crate::exec::pipeline::shape::Source::new(
            StartKernelProbe {
                polls: polls.clone(),
                drops: drops.clone(),
            },
        ))],
        None,
        Vec::new(),
        runtime.clone(),
        None,
    );
    let prepared = manually_prepared_execution(driver, runtime, None);
    let entered = Arc::new(AtomicBool::new(false));
    let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let data_drops = Arc::new(AtomicUsize::new(0));
    let storage = Arc::new(StartSourceStorage {
        bytes: vec![7; 4096],
        dropped: data_drops.clone(),
    });
    let weak = Arc::downgrade(&storage);
    let source = ExecutionFailure::from_domain(StartSourceProbe {
        storage: Some(storage),
        entered: entered.clone(),
        gate: gate.clone(),
        unknown,
        control: control.clone(),
    });
    (
        prepared, source, control, entered, gate, weak, data_drops, polls, drops,
    )
}
#[test]
fn original_failure_source_drop_exits_before_prepared_driver_handoff() {
    let (prepared, source, control, entered, gate, storage, data_drops, polls, drops) =
        start_source_probe(false);
    let original = control.error().unwrap();
    let starter = std::thread::spawn(move || prepared.start_failed(source));
    let end = Instant::now() + Duration::from_secs(3);
    while !entered.load(Ordering::SeqCst) && Instant::now() < end {
        std::thread::yield_now();
    }
    let entered = entered.load(Ordering::SeqCst);
    let original_custody = storage.upgrade().is_some()
        && data_drops.load(Ordering::SeqCst) == 0
        && drops.load(Ordering::SeqCst) == 0
        && polls.load(Ordering::SeqCst) == 0;
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    let running = starter
        .join()
        .expect("real start body returned after source gate");
    let result = running.join();
    assert!(entered && original_custody);
    assert!(result.unwrap_err().same_occurrence(&original));
    assert_eq!(data_drops.load(Ordering::SeqCst), 1);
    assert!(storage.upgrade().is_none());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(polls.load(Ordering::SeqCst), 0);
}
#[test]
fn unknown_original_failure_capture_does_not_mint_stopped_after_real_driver_drop() {
    let (prepared, source, control, entered, _gate, storage, data_drops, polls, drops) =
        start_source_probe(true);
    let original = control.error().unwrap();
    let running = prepared.start_failed(source);
    let end = Instant::now() + Duration::from_secs(3);
    while drops.load(Ordering::SeqCst) != 1 && Instant::now() < end {
        std::thread::yield_now();
    }
    assert!(entered.load(Ordering::SeqCst));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert!(storage.upgrade().is_some());
    assert_eq!(data_drops.load(Ordering::SeqCst), 0);
    assert!(
        running.stopped_fact().is_none(),
        "real driver receipt is retained behind source-capture exit"
    );
    assert!(control.error().unwrap().same_occurrence(&original));
    assert_eq!(
        control.local_exit_fault().unwrap().fact().reason(),
        novarocks_failure_types::FailureReason::new(
            novarocks_failure_types::domain::EXECUTION,
            crate::runtime::task::ExecutionReason::DriverStartInitialFailureCaptureDrop.code()
        )
    );
}
