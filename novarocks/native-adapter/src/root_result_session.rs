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

//! A finite BE root producer; publication and consumption have separate owners.

use novarocks_execution::runtime::task::{ExecutionFailure, ExecutionResult};
use std::alloc::Layout;
use std::mem::ManuallyDrop;
#[cfg(novarocks_dev_controls)]
use std::sync::OnceLock;
#[cfg(test)]
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

#[cfg(novarocks_dev_controls)]
use novarocks_execution::runtime::exchange::TestEventObserver;

use novarocks_execution::exec::chunk::Chunk;
use novarocks_execution::exec::chunk::{RootArrayStorageLimits, borrowed_root_chunk_storage};
use novarocks_execution::runtime::observable::{Observable, ObserverSubscription};
use novarocks_execution::runtime::task::io::{
    ResultAbort, ResultWriteAdmission, ResultWriteCredit, RootFailureObservation,
    RootInputAdmission, RootInputAuthority, RootInputPermit, RootInputReservationAdmission,
    RootProducerState, RootResultSession, RootResultWriteSpec, RootWorkExitProgress, TaskIoError,
    TaskIoErrorKind, TaskIoOperation,
};
use novarocks_execution_types::root_lifetime::RootRetentionClose;
use novarocks_memory::LaneShards;
use novarocks_result_render::{
    BoundedClientRowEncoder, ClientRowEncoder, RenderTurn, RenderTurnStatus,
};
use novarocks_result_types::{
    DeleteVerificationCounts, FrozenRootOutput, InternalResultDomain, RootContractError,
    RootOutputKind, RootProfileV1,
};
use novarocks_worker::root_result_channel::{
    RootMetadataReservation, RootProducerExit, RootResultChannel, RootSegmentBuilder,
};

use crate::root_producer_pool::{
    RootCleanupPlan, RootCleanupPredecessors, RootCleanupProgress, RootExitOwner,
    RootProducerExitObservation, RootProducerExitStatus, RootProducerJob, RootProducerRegistration,
    RootProducerReserveFailure, RootProducerTurn, RootProducerWake, root_exit_metadata_bytes,
    weak_core_backing_bytes,
};
pub use crate::root_producer_pool::{RootProducerLimits, RootProducerPool};

use crate::root_statistics_codec::{
    StatisticsArtifactEncoder, StatisticsCodecStatus, StatisticsCodecTotals,
};
use crate::root_write_commit_codec::{WriteCommitEncoder, WriteCommitTotals};

#[derive(Debug)]
enum RootSessionFailure {
    StatePoisoned,
    StatisticsScratch,
    WriteScratch,
    RendererScratch,
    NoInputCursor,
    InputClosed,
    ForeignPermit,
    InputNotAccepting,
    ProducerClosed,
    ObservedStop,
    RowCountWidth {
        requested: usize,
        source: std::num::TryFromIntError,
    },
}
impl std::fmt::Display for RootSessionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StatePoisoned => f.write_str("root producer state was poisoned"),
            Self::StatisticsScratch => {
                f.write_str("statistics cursor scratch exceeds its pregrant")
            }
            Self::WriteScratch => f.write_str("write commit cursor scratch exceeds its pregrant"),
            Self::RendererScratch => f.write_str("root renderer scratch exceeds its pregrant"),
            Self::NoInputCursor => f.write_str("root purpose has no input cursor"),
            Self::InputClosed => f.write_str("root input is closed"),
            Self::ForeignPermit => {
                f.write_str("root input permit belongs to a different issuer or generation")
            }
            Self::InputNotAccepting => f.write_str("root input position is not accepting"),
            Self::ProducerClosed => f.write_str("root producer is closed"),
            Self::ObservedStop => f.write_str("root producer was stopped by its host"),
            Self::RowCountWidth { requested, .. } => {
                write!(f, "root row count exceeds its u64 carrier: {requested}")
            }
        }
    }
}
impl std::error::Error for RootSessionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::RowCountWidth { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for RootSessionFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let (class, code) = match self {
            Self::StatePoisoned => (FailureClass::Unexpected, 500),
            Self::StatisticsScratch => (FailureClass::Invariant, 501),
            Self::WriteScratch => (FailureClass::Invariant, 502),
            Self::RendererScratch => (FailureClass::Invariant, 504),
            Self::NoInputCursor => (FailureClass::Invariant, 505),
            Self::InputClosed => (FailureClass::Control, 512),
            Self::ForeignPermit => (FailureClass::Invariant, 513),
            Self::InputNotAccepting => (FailureClass::Invariant, 514),
            Self::ProducerClosed => (FailureClass::Control, 515),
            Self::ObservedStop => (FailureClass::Control, 516),
            Self::RowCountWidth { .. } => (FailureClass::Representation, 522),
        };
        let fact = FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        );
        if matches!(
            self,
            Self::InputClosed | Self::ProducerClosed | Self::ObservedStop
        ) {
            return FailureFact::stop_observation(fact.reason());
        }
        if matches!(self, Self::RowCountWidth { .. }) {
            fact.with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::MinimumUnit,
                layout: RepresentationLayout {
                    domain: domain::WORKER,
                    code: std::num::NonZeroU16::new(1).unwrap(),
                },
                required: None,
                extent_limit: Some(u64::MAX),
                representable_prefix: None,
            })
        } else {
            fact
        }
    }
}
impl From<RootSessionFailure> for ExecutionFailure {
    fn from(cause: RootSessionFailure) -> Self {
        Self::from_domain(cause)
    }
}
enum InputEncoder {
    Client(Box<ClientRowEncoder>),
    Statistics(Box<StatisticsArtifactEncoder>),
    WriteCommit(Box<WriteCommitEncoder>),
    DeleteVerification([u8; DeleteVerificationCounts::RECEIPT_BYTES]),
}
impl InputEncoder {
    fn step(&mut self, output: &mut [u8]) -> ExecutionResult<RenderTurn> {
        match self {
            Self::Client(encoder) => encoder.step(output).map_err(ExecutionFailure::from_domain),
            Self::WriteCommit(encoder) => {
                encoder.step(output).map_err(ExecutionFailure::from_domain)
            }
            Self::DeleteVerification(record) => {
                let target = output.get_mut(..record.len()).ok_or_else(|| {
                    ExecutionFailure::from_domain(RootContractError::InvalidPayload)
                })?;
                target.copy_from_slice(record);
                Ok(RenderTurn {
                    emitted_bytes: record.len(),
                    examined_bytes: record.len(),
                    visited_cells: 4,
                    completed_rows: 1,
                    status: RenderTurnStatus::InputComplete,
                })
            }
            Self::Statistics(encoder) => encoder
                .step(output)
                .map(|turn| RenderTurn {
                    emitted_bytes: turn.emitted_bytes,
                    examined_bytes: turn.examined_bytes,
                    visited_cells: turn.work,
                    completed_rows: turn.completed_rows,
                    status: match turn.status {
                        StatisticsCodecStatus::Yielded => RenderTurnStatus::Yielded,
                        StatisticsCodecStatus::NeedsOutput => RenderTurnStatus::NeedsOutput,
                        StatisticsCodecStatus::InputComplete => RenderTurnStatus::InputComplete,
                    },
                })
                .map_err(ExecutionFailure::from_domain),
        }
    }
    fn statistics_totals(&self) -> Option<StatisticsCodecTotals> {
        match self {
            Self::Statistics(encoder) => Some(encoder.totals()),
            _ => None,
        }
    }
    fn write_commit_totals(&self) -> Option<WriteCommitTotals> {
        match self {
            Self::WriteCommit(encoder) => Some(encoder.totals()),
            _ => None,
        }
    }
}

fn deletion_verification_receipt(
    chunk: &Chunk,
) -> Result<[u8; DeleteVerificationCounts::RECEIPT_BYTES], RootContractError> {
    use arrow::array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array};
    let invalid = RootContractError::InvalidPayload;
    let [requested, matched, insufficient, fingerprint] = chunk.columns() else {
        return Err(invalid);
    };
    if chunk.len() != 1 {
        return Err(invalid);
    }
    let count = |column: &ArrayRef| {
        column
            .as_any()
            .downcast_ref::<Int64Array>()
            .filter(|column| column.null_count() == 0)
            .map(|column| column.value(0))
            .ok_or(invalid)
    };
    let fingerprint = fingerprint
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .filter(|column| column.value_length() == 16 && column.null_count() == 0)
        .ok_or(invalid)?;
    DeleteVerificationCounts::try_from_wire(
        count(requested)?,
        count(matched)?,
        count(insufficient)?,
        fingerprint.value(0).try_into().map_err(|_| invalid)?,
    )
    .map(DeleteVerificationCounts::encode_receipt)
    .map_err(|_| invalid)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InputExitPhase {
    Encoder,
    Chunk,
    Scratch,
    Permit,
}
impl InputExitPhase {
    const ALL: [Self; 4] = [Self::Encoder, Self::Chunk, Self::Scratch, Self::Permit];
    fn index(self) -> usize {
        match self {
            Self::Encoder => 0,
            Self::Chunk => 1,
            Self::Scratch => 2,
            Self::Permit => 3,
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InputOwnerExit {
    NotStarted,
    Started,
    Exited,
    Unresolved,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InputExecution {
    Idle,
    Constructing,
    Rendering,
}
struct Input {
    encoder: Option<std::mem::ManuallyDrop<InputEncoder>>,
    scratch: Option<std::mem::ManuallyDrop<ResultWriteCredit>>,
    chunk: Option<std::mem::ManuallyDrop<novarocks_execution::exec::chunk::Chunk>>,
    _permit:
        Option<std::mem::ManuallyDrop<novarocks_execution::runtime::task::io::RootInputPermit>>,
    retiring: bool,
    execution: InputExecution,
    exits: [InputOwnerExit; 4],
}
impl Input {
    fn new(submitted: novarocks_execution::runtime::task::io::RootResultInput) -> Self {
        let (chunk, permit) = submitted.into_cleanup_parts();
        Self {
            encoder: None,
            scratch: None,
            chunk: Some(std::mem::ManuallyDrop::new(chunk)),
            _permit: Some(std::mem::ManuallyDrop::new(permit)),
            retiring: false,
            execution: InputExecution::Idle,
            exits: [InputOwnerExit::NotStarted; 4],
        }
    }
    fn chunk(&self) -> &novarocks_execution::exec::chunk::Chunk {
        self.chunk
            .as_ref()
            .expect("live input retains original backing")
    }
    fn data_exited(&self) -> bool {
        self.execution == InputExecution::Idle
            && self.exits[0] == InputOwnerExit::Exited
            && self.exits[1] == InputOwnerExit::Exited
    }
    fn fully_exited(&self) -> bool {
        self.exits
            .iter()
            .all(|state| *state == InputOwnerExit::Exited)
    }
    /// Called only while the original ProducerState mutex is held. Record
    /// Started before taking a single field. The action is executed after
    /// unlocking; a destructor unwind cannot implicitly drop another field.
    fn take_exit_action(&mut self, phase: InputExitPhase) -> Option<InputExitAction> {
        self.retiring = true;
        // A cursor/normalizer outside the lock still touches original data.
        // Empty local fields do not establish that this work has exited.
        if self.execution != InputExecution::Idle {
            return None;
        }
        if self.exits[phase.index()] != InputOwnerExit::NotStarted {
            return None;
        }
        if matches!(phase, InputExitPhase::Scratch | InputExitPhase::Permit) && !self.data_exited()
        {
            // These are protection responsibilities for the unknown data
            // holder, not independent siblings eligible for early cleanup.
            return None;
        }
        self.exits[phase.index()] = InputOwnerExit::Started;
        Some(match phase {
            InputExitPhase::Encoder => InputExitAction::Encoder(self.encoder.take()),
            InputExitPhase::Chunk => InputExitAction::Chunk(self.chunk.take()),
            InputExitPhase::Scratch => InputExitAction::Scratch(self.scratch.take()),
            InputExitPhase::Permit => InputExitAction::Permit(self._permit.take()),
        })
    }
    fn note_exit(&mut self, phase: InputExitPhase) {
        assert_eq!(self.exits[phase.index()], InputOwnerExit::Started);
        self.exits[phase.index()] = InputOwnerExit::Exited;
    }
}
enum InputExitAction {
    Encoder(Option<std::mem::ManuallyDrop<InputEncoder>>),
    Chunk(Option<std::mem::ManuallyDrop<novarocks_execution::exec::chunk::Chunk>>),
    Scratch(Option<std::mem::ManuallyDrop<ResultWriteCredit>>),
    Permit(Option<std::mem::ManuallyDrop<novarocks_execution::runtime::task::io::RootInputPermit>>),
}
enum InputExitOutcome {
    Exited,
    RetainedPermit(std::mem::ManuallyDrop<RootInputPermit>),
}
impl InputExitAction {
    fn run(self) -> InputExitOutcome {
        match self {
            Self::Encoder(owner) => drop(owner.map(std::mem::ManuallyDrop::into_inner)),
            Self::Chunk(owner) => drop(owner.map(std::mem::ManuallyDrop::into_inner)),
            Self::Scratch(owner) => drop(owner.map(std::mem::ManuallyDrop::into_inner)),
            Self::Permit(Some(mut owner)) => match owner.retire() {
                RootWorkExitProgress::Exited => drop(std::mem::ManuallyDrop::into_inner(owner)),
                RootWorkExitProgress::Unresolved => return InputExitOutcome::RetainedPermit(owner),
                RootWorkExitProgress::Pending => {
                    unreachable!("synchronous grant exit has a final exact receipt")
                }
            },
            Self::Permit(None) => {}
        }
        InputExitOutcome::Exited
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FailureSourcePhase {
    Pending,
    Started,
    Transferred,
    Disposed,
    Unresolved,
}
/// One first-wins record. Neutral metadata survives the original source's
/// transfer; taking that source never turns a failure into normal completion.
struct RootFailureRecord {
    observation: Option<RootFailureObservation>,
    live_source: Option<ManuallyDrop<ExecutionFailure>>,
    phase: FailureSourcePhase,
}
impl RootFailureRecord {
    fn new(source: ExecutionFailure) -> Self {
        Self {
            observation: None,
            live_source: Some(ManuallyDrop::new(source)),
            phase: FailureSourcePhase::Pending,
        }
    }
    fn begin_action(&mut self) -> Result<Option<ManuallyDrop<ExecutionFailure>>, ()> {
        match self.phase {
            FailureSourcePhase::Transferred | FailureSourcePhase::Disposed => Ok(None),
            FailureSourcePhase::Started | FailureSourcePhase::Unresolved => Err(()),
            FailureSourcePhase::Pending => {
                let Some(source) = self.live_source.take() else {
                    self.phase = FailureSourcePhase::Unresolved;
                    return Err(());
                };
                self.phase = FailureSourcePhase::Started;
                Ok(Some(source))
            }
        }
    }
    fn finish_action(&mut self, phase: FailureSourcePhase) {
        assert_eq!(
            self.phase,
            FailureSourcePhase::Started,
            "one original source action"
        );
        assert!(
            self.live_source.is_none(),
            "source responsibility has moved"
        );
        self.phase = phase;
    }
    fn restore_unresolved(&mut self, source: Option<ManuallyDrop<ExecutionFailure>>) {
        // Only Started holds this source slot; other state writers cannot
        // replace the first record or install a second source during its call.
        if let Some(source) = source {
            self.live_source = Some(source);
        }
        self.phase = FailureSourcePhase::Unresolved;
    }
    fn producer_state(&self) -> RootProducerState {
        self.observation
            .as_ref()
            .map_or(RootProducerState::AwaitTerminalControl, |observation| {
                RootProducerState::Failed(observation.clone())
            })
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FailureRecordKind {
    Primary,
    Cleanup,
}
/// The original synchronous producer owns this action. Unwind restores an
/// untransferred opaque to its same fixed record and leaves unknown custody;
/// it never implicitly destroys the source under a metadata lock.
struct FailureSourceAction<'a> {
    owner: &'a RootSessionState,
    kind: FailureRecordKind,
    source: Option<ManuallyDrop<ExecutionFailure>>,
    completed: bool,
}
impl FailureSourceAction<'_> {
    fn source(&self) -> &ExecutionFailure {
        self.source.as_deref().expect("original source action")
    }
    fn take_source(&mut self) -> ExecutionFailure {
        ManuallyDrop::into_inner(self.source.take().expect("one source transfer"))
    }
    fn publish_observation(&self, observation: RootFailureObservation) {
        let mut state = self.owner.state.lock().unwrap_or_else(|p| p.into_inner());
        let record = state
            .failure_record_mut(self.kind)
            .expect("original source record");
        record.observation = Some(observation);
    }
    fn finish(mut self, phase: FailureSourcePhase) {
        let mut state = self.owner.state.lock().unwrap_or_else(|p| p.into_inner());
        state
            .failure_record_mut(self.kind)
            .expect("original source record")
            .finish_action(phase);
        self.completed = true;
    }
}
impl Drop for FailureSourceAction<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let mut state = self.owner.state.lock().unwrap_or_else(|p| p.into_inner());
        let record = state
            .failure_record_mut(self.kind)
            .expect("original source record");
        // A consumed source may already belong to the Task owner; this empty
        // field does not convert its unknown handoff into positive exit.
        record.restore_unresolved(self.source.take());
    }
}

struct ProducerState {
    input: Option<Input>,
    /// Reuse a proof only for the same immutable typed input owner. The cursor
    /// also retains the proof; no whole input or query is kept by this cache.
    client_types: Option<novarocks_result_render::ValidatedClientInput>,
    builder: Option<RootSegmentBuilder>,
    used: usize,
    statistics_totals: StatisticsCodecTotals,
    /// PreparedWriteCommitV1 records completed across every input batch.
    write_totals: WriteCommitTotals,
    /// Accepted rows for a root with a single-record contract.
    single_record_rows: u8,
    sealed: bool,
    channel_sealed: bool,
    /// The producer published its normal End. Its terminal is final: a later
    /// cancel (for example a pool shutdown racing the job's removal) cannot
    /// turn a completed producer into a failed one.
    completed: bool,
    /// The original pool has entered cleanup, including cold cancellation.
    /// This seals further work; it is not an actual exit receipt.
    cleanup_started: bool,
    // Rollback is not a runtime result terminal. Observation follows actual exit.
    abort_is_rollback: bool,
    terminal_observed: bool,
    failed: Option<RootFailureRecord>,
    cleanup_failure: Option<RootFailureRecord>,
    producer: Option<RootProducerExit>,
}
impl ProducerState {
    fn failure_record_mut(&mut self, kind: FailureRecordKind) -> Option<&mut RootFailureRecord> {
        match kind {
            FailureRecordKind::Primary => self.failed.as_mut(),
            FailureRecordKind::Cleanup => self.cleanup_failure.as_mut(),
        }
    }
    fn take_terminal_observation(&mut self) -> Option<&'static str> {
        if self.terminal_observed {
            return None;
        }
        let terminal = if self.completed {
            "finished"
        } else if (self.failed.is_some() || self.channel_sealed) && !self.abort_is_rollback {
            "aborted"
        } else {
            return None;
        };
        self.terminal_observed = true;
        Some(terminal)
    }
}
// A notification snapshot can outlive the session subscription. Its guard
// follows the real callback and its Weak control tails through that exit.
struct WakeBridge {
    channel: std::sync::Weak<RootResultChannel>,
    wake: RootProducerWake,
    input_readiness: novarocks_execution::runtime::task::io::RootInputReadinessNotifier,
    _metadata: Arc<RootMetadataReservation>,
}
impl WakeBridge {
    fn notify(&self) {
        if self
            .channel
            .upgrade()
            .is_some_and(|channel| channel.is_closed())
        {
            // An installed producer can still be idle before its first input.
            // Sealing must schedule its cleanup independently of Task Stop.
            let _ = self.wake.request_cancel();
        } else {
            let _ = self.wake.wake_active();
        }
        self.input_readiness.notify();
    }
}

type RootFailureReporter = Arc<novarocks_execution::runtime::task_control::TaskExecutionControl>;

/// Driver calls transfer one original input. Rendering runs only on the shared
/// fixed CPU pool; neither a full queue nor a pending ACK occupies that pool.
/// The composition retains the pool and explicitly shuts it down before its
/// driver executor. Runtime Task owners retain the channel, not this session.
struct RootSessionState {
    channel: Arc<RootResultChannel>,
    authority: RootInputAuthority,
    state: Mutex<ProducerState>,
    wake: RootProducerWake,
    // Actual producer work owns this capability through its real exit. Late
    // metadata/output aliases see None and cannot retain or report to a Task.
    failure_reporter: Mutex<Option<RootFailureReporter>>,
    #[cfg(novarocks_dev_controls)]
    task_protocol_observer: OnceLock<Arc<dyn TestEventObserver>>,
    #[cfg(novarocks_dev_controls)]
    cleanup_hold: OnceLock<crate::test_controls::RpcFaultClaim>,
    #[cfg(test)]
    terminal_observations: Mutex<Vec<&'static str>>,
    #[cfg(test)]
    before_finish_wake: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_pool_turn: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    after_cleanup_close: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    _metadata: Arc<RootMetadataReservation>,
}
pub struct RpcRootResultSession {
    shared: Arc<RootSessionState>,
    _registration: RootProducerRegistration,
    _wake_subscription: ObserverSubscription,
    exit: RootProducerExitObservation,
    exit_observable: Arc<Observable>,
}

// The pool owns this work independently of the externally retained facade.
// The facade's guard only requests cancellation; it never publishes exit.
struct RpcRootWork {
    shared: Arc<RootSessionState>,
    observation: LaneShards,
}

/// Read-only evidence captured in the same original CPU turn as End. The
/// driver has sealed input; this sample grants neither bytes nor a wake.
#[cfg(novarocks_dev_controls)]
struct RootAsyncCompletion<'a> {
    observer: &'a dyn TestEventObserver,
    query: &'a novarocks_memory::QueryContext,
    task: novarocks_execution_types::TaskIdentity,
    stream: novarocks_execution_types::ordered_retained_stream::RetainedStreamSnapshot,
    before_accounted: i64,
}

#[cfg(novarocks_dev_controls)]
impl RootAsyncCompletion<'_> {
    fn emit(
        self,
        stream: novarocks_execution_types::ordered_retained_stream::RetainedStreamSnapshot,
        after_accounted: i64,
    ) {
        use std::fmt::Write;

        struct Line {
            bytes: [u8; 512],
            len: usize,
        }
        impl Write for Line {
            fn write_str(&mut self, value: &str) -> std::fmt::Result {
                let end = self.len + value.len();
                self.bytes
                    .get_mut(self.len..end)
                    .ok_or(std::fmt::Error)?
                    .copy_from_slice(value.as_bytes());
                self.len = end;
                Ok(())
            }
        }
        let Some(end) = stream.end_sequence else {
            return;
        };
        let mut line = Line {
            bytes: [0; 512],
            len: 0,
        };
        let execution = self.task.query_execution_id();
        let query = execution.query_id();
        if write!(line,
            "{} execution_id={}:{}:{} stage={} task={} backend={} query_generation={} input_sealed=true limit={} before_accounted={} after_accounted={} before_produced={} after_produced={} before_offered={} before_consumed={} after_consumed={} before_positions={} after_positions={} end_sequence={}",
            novarocks_observation_markers::ROOT_ASYNC_MEMORY_COMPLETED,
            query.high(), query.low(), execution.attempt_id().get(), self.task.stage_id().get(),
            self.task.task_id().get(), self.task.worker_process_id(), self.query.generation(),
            self.query.limit_bytes(), self.before_accounted, after_accounted, self.stream.produced_through,
            stream.produced_through, self.stream.offered_through, self.stream.consumed_through,
            stream.consumed_through, self.stream.data_positions, stream.data_positions, end,
        ).is_ok() {
            self.observer.observe(std::str::from_utf8(&line.bytes[..line.len]).expect("formatting preserved UTF-8"));
        }
    }
}

// Four distinct input phases allow independent data holders to exit even if
// another destructor unwinds. The original protection grants depend on both.
const ROOT_CLEANUP_PHASES: &[u16] = &[0, 1, 2, 3, 4, 5, 6, 7, 8, 14, 15, 9, 10, 11, 12, 13];
const ROOT_CLEANUP: RootCleanupPlan = RootCleanupPlan::new(ROOT_CLEANUP_PHASES);

/// Empty payload fields are not exit receipts: their destructors may have
/// unwound after taking ownership. The pool owns the actual completed prefix.
pub(crate) fn encoder_cleanup_ready(
    predecessors: RootCleanupPredecessors,
    input_present: bool,
    builder_present: bool,
) -> bool {
    predecessors.all_exited() && !input_present && !builder_present
}

/// A completed CPU turn is a scheduling fact. Only the channel's published
/// End supplies the positive result fact, independently of retained sources.
pub(crate) fn turn_has_published_end(turn: RootProducerTurn, end_sequence: Option<u64>) -> bool {
    turn == RootProducerTurn::Complete && end_sequence.is_some()
}

struct RpcRootPreparationChild {
    authority: RootInputAuthority,
    observation: RootProducerExitObservation,
    preparation_cleared: AtomicBool,
    wake: RootProducerWake,
    readiness: std::task::Waker,
}
impl novarocks_worker::TaskPreparationChild for RpcRootPreparationChild {
    fn request_rollback(&self) {
        let _ = self.wake.request_cancel();
    }
    fn poll_exit(&self) -> novarocks_worker::TaskPreparationChildExit {
        use novarocks_worker::TaskPreparationChildExit as Exit;
        let pool = match self
            .observation
            .poll(RootExitOwner::Preparation, &self.readiness)
        {
            Ok(status) => status,
            Err(_) => return Exit::Unresolved,
        };
        let pool = match pool {
            RootProducerExitStatus::Pending => RootWorkExitProgress::Pending,
            RootProducerExitStatus::NoJobInstalled | RootProducerExitStatus::Exited => {
                RootWorkExitProgress::Exited
            }
            RootProducerExitStatus::Unresolved => RootWorkExitProgress::Unresolved,
        };
        match join_root_exit_progress(pool, self.authority.poll_input_exit(&self.readiness)) {
            RootWorkExitProgress::Pending => Exit::Pending,
            // This original producer/input observation does not include this
            // child's own metadata or retained Root data. The outer owner
            // observes full output only after actually dropping this child.
            RootWorkExitProgress::Exited => Exit::Exited {
                output: novarocks_worker::TaskPreparationOutputExit::Unknown,
            },
            RootWorkExitProgress::Unresolved => Exit::Unresolved,
        }
    }

    fn adopt_runtime(&self) {
        if !self.preparation_cleared.swap(true, Ordering::AcqRel) {
            self.observation.clear_preparation();
        }
    }
}
impl RpcRootResultSession {
    pub(crate) fn try_open_prepared(
        channel: Arc<RootResultChannel>,
        pool: &Arc<RootProducerPool>,
        preparation: &novarocks_worker::TaskPreparationContext,
        preparation_child: &Arc<
            crate::worker_task_execution::prepared_owner::BackendPreparationChild,
        >,
        observation: &LaneShards,
    ) -> Result<Arc<Self>, TaskIoError> {
        let control = preparation.runtime_control();
        if control.identity() != channel.spec().task
            || preparation_child.identity() != channel.spec().task
            || !preparation_child.root_birth_matches(&channel)
        {
            return Err(io_error(
                novarocks_execution::runtime::task_control::TaskControlIdentityMismatch,
            ));
        }
        Self::open_in_scope(
            channel,
            pool,
            control,
            preparation_child,
            preparation.readiness_waker(),
            observation,
        )
    }

    fn open_in_scope(
        channel: Arc<RootResultChannel>,
        pool: &Arc<RootProducerPool>,
        failure_reporter: RootFailureReporter,
        preparation: &Arc<crate::worker_task_execution::prepared_owner::BackendPreparationChild>,
        readiness: std::task::Waker,
        observation: &LaneShards,
    ) -> Result<Arc<Self>, TaskIoError> {
        // All fixed session/issuer/callback scaffolds are covered before
        // creating them. Cursor/batch-clone heaps use separate scratch credit.
        #[repr(C, align(2))]
        struct Header {
            strong: AtomicUsize,
            weak: AtomicUsize,
        }
        fn arc<T>() -> usize {
            Layout::new::<Header>()
                .extend(Layout::new::<T>())
                .expect("fixed Arc layout fits usize")
                .0
                .pad_to_align()
                .size()
        }
        let metadata_bytes = arc::<Self>()
            + arc::<RootSessionState>()
            + arc::<RpcRootWork>()
            + arc::<RpcRootPreparationChild>()
            + root_exit_metadata_bytes(ROOT_CLEANUP).map_err(|source| {
                io_error(RootProducerReserveFailure::Layout {
                    steps: ROOT_CLEANUP_PHASES.len(),
                    source,
                })
            })?
            + novarocks_execution::exec::operators::RootResultSinkFactory::metadata_capacity_bytes(
                novarocks_execution_types::root_result::MAX_ROOT_DRIVERS as usize,
            )
            .map_err(io_error)?
            + RootInputAuthority::initial_backing_bytes()
            + arc::<WakeBridge>()
            + arc::<Arc<dyn Fn() + Send + Sync>>()
            + 2 * std::mem::size_of::<std::sync::Weak<Arc<dyn Fn() + Send + Sync>>>()
            + arc::<RootMetadataReservation>()
            + weak_core_backing_bytes()
            // Two persistent summaries plus one serial freeze action's
            // bounded rendering/normalization temporaries, never a source.
            + 4 * novarocks_execution_types::status::SAFE_DETAIL_MAX_BYTES;
        #[cfg(target_vendor = "apple")]
        let metadata_bytes = metadata_bytes + 3 * Layout::new::<(isize, [u8; 56])>().size();
        let metadata = channel
            .try_reserve_metadata(metadata_bytes)
            .map_err(io_error)?;
        let origin = channel.precredited_observation().cloned();
        let create = move || {
            let metadata = Arc::new(metadata);
            let reservation = pool
                .reserve(ROOT_CLEANUP, channel.spec().task, Arc::clone(&metadata))
                .map_err(io_error)?;
            let exit = reservation.exit_observation();
            let wake = reservation.wake_handle();
            let authority = RootInputAuthority::try_new_retained(
                channel.spec(),
                pool.execution_health(),
                Arc::clone(&metadata) as Arc<dyn std::any::Any + Send + Sync>,
            )?;
            {
                let mut child: Option<Arc<dyn novarocks_worker::TaskPreparationChild>> =
                    Some(Arc::new(RpcRootPreparationChild {
                        authority: authority.clone(),
                        observation: exit.clone(),
                        preparation_cleared: AtomicBool::new(false),
                        wake: wake.clone(),
                        readiness,
                    }));
                preparation.install_root(&mut child).map_err(io_error)?;
            }
            let exit_observable = Arc::new(
                Observable::try_bounded_retained(
                    novarocks_execution_types::root_result::MAX_ROOT_DRIVERS as usize,
                    Arc::clone(&metadata) as Arc<dyn std::any::Any + Send + Sync>,
                )
                .map_err(io_error)?,
            );
            let shared = Arc::new(RootSessionState {
                channel,
                authority,
                state: Mutex::new(ProducerState {
                    input: None,
                    client_types: None,
                    builder: None,
                    used: 0,
                    statistics_totals: StatisticsCodecTotals::default(),
                    write_totals: WriteCommitTotals::default(),
                    single_record_rows: 0,
                    sealed: false,
                    channel_sealed: false,
                    completed: false,
                    cleanup_started: false,
                    abort_is_rollback: false,
                    terminal_observed: false,
                    failed: None,
                    cleanup_failure: None,
                    producer: None,
                }),
                wake: wake.clone(),
                failure_reporter: Mutex::new(Some(failure_reporter)),
                #[cfg(novarocks_dev_controls)]
                task_protocol_observer: OnceLock::new(),
                #[cfg(novarocks_dev_controls)]
                cleanup_hold: OnceLock::new(),
                #[cfg(test)]
                terminal_observations: Mutex::new(Vec::new()),
                #[cfg(test)]
                before_finish_wake: Mutex::new(None),
                #[cfg(test)]
                before_pool_turn: Mutex::new(None),
                #[cfg(test)]
                after_cleanup_close: Mutex::new(None),
                _metadata: metadata,
            });
            let bridge = WakeBridge {
                channel: Arc::downgrade(&shared.channel),
                wake,
                input_readiness: shared.authority.readiness_notifier(),
                _metadata: Arc::clone(&shared._metadata),
            };
            let subscription = shared
                .channel
                .writable_observable()
                .try_subscribe_retained(
                    Arc::new(move || {
                        // No session/job mutex is taken here. Readiness callbacks can run
                        // synchronously while a producer destroys input or returns credit.
                        bridge.notify();
                    }),
                    Arc::clone(&shared._metadata) as Arc<dyn std::any::Any + Send + Sync>,
                )
                .map_err(io_error)?;
            let work = Arc::new(RpcRootWork {
                shared: shared.clone(),
                observation: observation.clone(),
            }) as Arc<dyn RootProducerJob>;
            let registration = match reservation.commit(work) {
                Ok(registration) => registration,
                Err(refusal) => {
                    let cause = refusal.cause;
                    // No input, cursor or builder exists before commit. Actual
                    // destruction stays in the original synchronous parent body.
                    drop(refusal.work);
                    drop(subscription);
                    drop(shared);
                    return Err(io_error(cause));
                }
            };
            Ok(Arc::new(Self {
                shared,
                _registration: registration,
                _wake_subscription: subscription,
                exit,
                exit_observable,
            }))
        };
        match origin {
            Some(origin) => origin.run_precredited(create),
            None => create(),
        }
    }
    pub fn channel(&self) -> &Arc<RootResultChannel> {
        &self.shared.channel
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn bind_task_protocol_observer(
        &self,
        observer: Arc<dyn TestEventObserver>,
        threads: usize,
        hold: Option<crate::test_controls::RpcFaultClaim>,
    ) {
        if let Some(hold) = hold {
            self.shared
                .cleanup_hold
                .set(hold)
                .expect("one original Root cleanup hold");
        }
        observer.observe(&format!(
            "{} {} threads={threads}",
            novarocks_observation_markers::ROOT_STAGE_ASSIGNED,
            self.shared.root_stage_identity()
        ));
        let _ = self.shared.task_protocol_observer.set(observer);
    }
    /// Observe the pool's receipt without registering another watch owner.
    /// Synchronous callbacks must never wait for their own running CPU job.
    pub fn producer_exit_progress(&self) -> RootWorkExitProgress {
        let pool = match self.exit.status() {
            RootProducerExitStatus::Pending => RootWorkExitProgress::Pending,
            RootProducerExitStatus::Exited => RootWorkExitProgress::Exited,
            RootProducerExitStatus::NoJobInstalled | RootProducerExitStatus::Unresolved => {
                RootWorkExitProgress::Unresolved
            }
        };
        join_root_exit_progress(pool, self.shared.authority.input_exit_progress())
    }
    /// Register only the exact original pool cleanup phase, not a generic
    /// writable notification which may have another physical drainer.
    #[cfg(test)]
    pub(crate) fn observe_cleanup_close_for_test(&self, observer: Box<dyn FnOnce() + Send>) {
        let mut original = self.shared.after_cleanup_close.lock().unwrap();
        assert!(original.is_none(), "one exact cleanup-close observer");
        *original = Some(observer);
    }
    #[cfg(test)]
    pub(crate) fn assert_write_commit_origin_handoff_at_cleanup(
        &self,
    ) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{FailureClass, domain};
        let state = self
            .shared
            .state
            .lock()
            .expect("the actual cleanup callback reenters the producer mutex");
        assert!(
            state.cleanup_started,
            "the original pool cleanup has started"
        );
        let failed = state
            .failed
            .as_ref()
            .expect("the original write commit failure remains observable at cleanup");
        assert_eq!(failed.phase, FailureSourcePhase::Transferred);
        assert!(
            failed.live_source.is_none(),
            "the producer handed off its unique E before releasing its local input"
        );
        let fact = failed
            .observation
            .as_ref()
            .expect("the original handoff published its neutral failure observation")
            .fact();
        assert_eq!(fact.class(), FailureClass::Invariant);
        assert_eq!(
            (fact.reason().domain(), fact.reason().code()),
            (domain::RPC.get(), 200)
        );
        drop(state);
        assert_eq!(
            self.producer_exit_progress(),
            RootWorkExitProgress::Pending,
            "the actual producer has not exited at its own cleanup gate"
        );
        fact
    }
    #[cfg(test)]
    pub(crate) fn assert_write_commit_origin_stop_reentry(&self, origin: &ExecutionFailure) {
        use novarocks_execution_types::failure::FailureProjection;
        // Source projection and error-chain inspection also stay outside the
        // two real Root locks whose reentry the observer is verifying.
        let fact = origin.failure_fact();
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(origin);
        let mut original_write = false;
        while let Some(error) = source {
            if let Some(original) =
                error.downcast_ref::<crate::root_write_commit_codec::WriteCommitCodecError>()
            {
                assert!(matches!(
                    original,
                    crate::root_write_commit_codec::WriteCommitCodecError::Schema
                ));
                original_write = true;
                break;
            }
            source = error.source();
        }
        assert!(
            original_write,
            "the actual original write commit codec source reaches the Task"
        );
        // These actual callbacks must reenter both mutexes. A different
        // legitimate reader is not evidence that this callback owns a lock.
        // The original receiver/Node deadlines still bound a reentry failure.
        drop(
            self.shared
                .failure_reporter
                .lock()
                .expect("the actual Task callback reenters the reporter mutex"),
        );
        let state = self
            .shared
            .state
            .lock()
            .expect("the actual Task callback reenters the producer mutex");
        let failed = state
            .failed
            .as_ref()
            .expect("the original producer failure remains observable");
        assert_eq!(failed.phase, FailureSourcePhase::Transferred);
        assert!(
            failed.live_source.is_none(),
            "Root transferred its unique original source"
        );
        assert_eq!(failed.observation.as_ref().unwrap().fact(), fact);
        assert!(matches!(
            failed.producer_state(),
            RootProducerState::Failed(_)
        ));
        drop(state);
        assert_eq!(
            self.producer_exit_progress(),
            RootWorkExitProgress::Pending,
            "the observer reenters while the original producer cleanup is still physically gated"
        );
    }
    #[cfg(test)]
    fn state(&self) -> MutexGuard<'_, ProducerState> {
        self.shared.state()
    }
    #[cfg(test)]
    fn fail(&self, cause: ExecutionFailure) {
        self.shared.capture_failure(cause);
    }
}
impl RootSessionState {
    fn spec(&self) -> &RootResultWriteSpec {
        self.channel.spec()
    }
    fn observe_terminal(&self, terminal: &'static str) {
        crate::worker_metrics::record_task_result_terminal(terminal);
        #[cfg(test)]
        self.terminal_observations
            .lock()
            .expect("root terminal observations lock")
            .push(terminal);
    }

    fn state(&self) -> MutexGuard<'_, ProducerState> {
        match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => {
                let mut state = poisoned.into_inner();
                state.completed |= self.channel.snapshot().end_sequence.is_some();
                if state.completed {
                    if state.cleanup_failure.is_none() {
                        state.cleanup_failure = Some(RootFailureRecord::new(
                            RootSessionFailure::StatePoisoned.into(),
                        ));
                    }
                } else {
                    if state.failed.is_none() {
                        state.failed = Some(RootFailureRecord::new(
                            RootSessionFailure::StatePoisoned.into(),
                        ));
                    }
                }
                state.sealed = true;
                // The following real pool turn still destroys input/cursor and
                // calls exited. Recovery never equates a panic with reclamation.
                self.state.clear_poison();
                state
            }
        }
    }

    fn wake(&self) -> Result<(), TaskIoError> {
        self.wake.wake().map_err(io_error)
    }
    fn start(&self, state: &mut ProducerState) -> Result<(), TaskIoError> {
        if state.producer.is_none() && !state.cleanup_started {
            state.producer = Some(self.channel.start_producer().map_err(io_error)?);
        }
        Ok(())
    }
    /// A real producer return supplies the original source outside its state
    /// lock. A later contender is disposed on that original supervised stack.
    fn capture_failure(&self, cause: ExecutionFailure) {
        self.wake.begin_cleanup();
        let mut cause = Some(cause);
        {
            let mut state = self.state();
            state.completed |= self.channel.snapshot().end_sequence.is_some();
            let record = if state.completed {
                // A published normal End cannot be replaced by a later fault.
                &mut state.cleanup_failure
            } else {
                &mut state.failed
            };
            if record.is_none() {
                *record = Some(RootFailureRecord::new(cause.take().unwrap()));
            }
            state.sealed = true;
        }
        drop(cause);
    }
    fn retire_failure_source(&self, kind: FailureRecordKind) -> RootCleanupProgress {
        let (source, rollback) = {
            let mut state = self.state();
            let rollback = state.abort_is_rollback;
            let Some(record) = state.failure_record_mut(kind) else {
                return RootCleanupProgress::Exited;
            };
            let source = match record.begin_action() {
                Ok(Some(source)) => source,
                Ok(None) => return RootCleanupProgress::Exited,
                Err(()) => return RootCleanupProgress::Unresolved,
            };
            (source, rollback)
        };
        let mut action = FailureSourceAction {
            owner: self,
            kind,
            source: Some(source),
            completed: false,
        };
        // Projection, Task handoff and opaque destruction are all outside
        // both producer/reporter locks. This owner supplies the only live E.
        let observation = RootFailureObservation::from_failure(action.source());
        action.publish_observation(observation);
        if kind == FailureRecordKind::Primary && !rollback {
            let reporter = self
                .failure_reporter
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            let Some(reporter) = reporter else {
                return RootCleanupProgress::Unresolved;
            };
            reporter.report_failure(action.take_source());
            drop(reporter);
            action.finish(FailureSourcePhase::Transferred);
        } else {
            drop(action.take_source());
            action.finish(FailureSourcePhase::Disposed);
        }
        RootCleanupProgress::Exited
    }

    fn run_root_memory<T>(
        &self,
        produce: impl FnOnce() -> ExecutionResult<T>,
    ) -> ExecutionResult<T> {
        let Some(scope) = self.channel.memory_scope() else {
            return produce();
        };
        scope.run(produce).map_err(|cause| {
            ExecutionFailure::from_domain(novarocks_memory_failure::PooledFundingFailure(
                novarocks_memory::PooledFundingError::Coverage(cause),
            ))
        })?
    }

    fn advance(&self, state: &mut ProducerState) -> ExecutionResult<RootProducerTurn> {
        if state.failed.is_some() {
            return Ok(RootProducerTurn::Complete);
        }
        if self.channel.is_closed() {
            state.channel_sealed = true;
            return Ok(RootProducerTurn::Complete);
        }
        if self
            .channel
            .memory_publication_pending()
            .map_err(|cause| cause.into_execution())?
        {
            return Ok(RootProducerTurn::Yielded);
        }
        if let Some(input) = state.input.as_mut() {
            if self.spec().contract.kind() == RootOutputKind::CountOnly {
                let requested = input.chunk().len();
                let rows = match u64::try_from(requested) {
                    Ok(rows) => rows,
                    Err(source) => {
                        return Err(
                            (RootSessionFailure::RowCountWidth { requested, source }).into()
                        );
                    }
                };
                if let Err(cause) = self.channel.note_rows(rows) {
                    return Err(cause.into_execution());
                }
                state.input.as_mut().unwrap().retiring = true;
                return Ok(RootProducerTurn::Yielded);
            }
            if input.encoder.is_none() {
                let capacity = novarocks_worker::root_result_channel::ROOT_SCRATCH_BYTES as usize;
                let credit = match self.channel.try_reserve(capacity) {
                    Ok(ResultWriteAdmission::Granted(credit)) => credit,
                    Ok(ResultWriteAdmission::Blocked) => return Ok(RootProducerTurn::Blocked),
                    Err(cause) => return Err(cause.into_execution()),
                };
                input.scratch = Some(std::mem::ManuallyDrop::new(credit));
                // This clone only allocates the finite columns Vec. Original
                // Chunk accounting/source capabilities remain live in input.
                let cloning = input.chunk().record_batch().num_columns()
                    * std::mem::size_of::<arrow::array::ArrayRef>();
                input.execution = InputExecution::Constructing;
                let construction = self.begin_encoder(
                    input,
                    capacity,
                    cloning,
                    &mut state.single_record_rows,
                    state.statistics_totals,
                    state.write_totals,
                    &mut state.client_types,
                );
                input.execution = InputExecution::Idle;
                let encoder = construction?;
                input.encoder = Some(std::mem::ManuallyDrop::new(encoder));
                return Ok(RootProducerTurn::Yielded);
            }
            if state.builder.is_none() {
                match self.channel.try_segment() {
                    Ok(Some(builder)) => {
                        state.builder = Some(builder);
                        state.used = 0;
                    }
                    Ok(None) => return Ok(RootProducerTurn::Blocked),
                    Err(cause) => return Err(cause.into_execution()),
                }
            }
            input.execution = InputExecution::Rendering;
            let rendering = self.run_root_memory(|| {
                input
                    .encoder
                    .as_mut()
                    .unwrap()
                    .step(state.builder.as_mut().unwrap().output_at(state.used))
            });
            input.execution = InputExecution::Idle;
            let turn = rendering?;
            state.used += turn.emitted_bytes;
            if let Err(cause) = self.channel.note_rows(turn.completed_rows) {
                return Err(cause.into_execution());
            }
            let input_complete = turn.status == RenderTurnStatus::InputComplete;
            if input_complete {
                let encoder = input.encoder.as_ref().unwrap();
                if let Some(totals) = encoder.statistics_totals() {
                    state.statistics_totals = totals;
                }
                if let Some(totals) = encoder.write_commit_totals() {
                    state.write_totals = totals;
                }
                state.input.as_mut().unwrap().retiring = true;
            }
            let finishing = input_complete && state.sealed;
            if finishing && let Err(message) = self.sealed_domain_complete(state) {
                return Err(message);
            }
            if finishing && let Err(cause) = self.channel.request_finish() {
                return Err(cause.into_execution());
            }
            let flush = input_complete
                || turn.completed_rows != 0
                || turn.status == RenderTurnStatus::NeedsOutput
                || state.used == RootProfileV1::SEGMENT_BYTES;
            if flush {
                let builder = state.builder.take().unwrap();
                let bytes = std::mem::take(&mut state.used);
                if bytes == 0 {
                    drop(builder);
                } else if let Err(cause) = self.channel.publish_segment(builder, bytes, finishing) {
                    return Err(cause.into_execution());
                }
                if finishing {
                    if bytes == 0
                        && let Err(cause) = self.channel.publish_end()
                    {
                        return Err(cause.into_execution());
                    }
                    return Ok(RootProducerTurn::Complete);
                }
            }
            return Ok(RootProducerTurn::Yielded);
        }
        if state.sealed {
            self.sealed_domain_complete(state)?;
            if let Err(cause) = self
                .channel
                .request_finish()
                .and_then(|_| self.channel.publish_end())
            {
                return Err(cause.into_execution());
            }
            return Ok(RootProducerTurn::Complete);
        }
        Ok(RootProducerTurn::Idle)
    }
    /// One cursor for one original input, chosen by the frozen root purpose.
    /// Every cursor's storage is prepaid by `capacity` before it is created.
    fn begin_encoder(
        &self,
        input: &Input,
        capacity: usize,
        cloning: usize,
        single_record_rows: &mut u8,
        statistics_totals: StatisticsCodecTotals,
        write_totals: WriteCommitTotals,
        client_types: &mut Option<novarocks_result_render::ValidatedClientInput>,
    ) -> ExecutionResult<InputEncoder> {
        let fits = |inline: usize| inline.checked_add(cloning).is_some_and(|n| n <= capacity);
        match self.spec().contract.output() {
            FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1) => {
                // Fixed cursor storage plus the finite columns Vec clone.
                if !fits(StatisticsArtifactEncoder::inline_capacity_bytes()) {
                    return Err(RootSessionFailure::StatisticsScratch.into());
                }
                self.channel.run_precredited(|| {
                    StatisticsArtifactEncoder::try_new(
                        input.chunk().record_batch().clone(),
                        statistics_totals,
                    )
                    .map(|encoder| InputEncoder::Statistics(Box::new(encoder)))
                    .map_err(ExecutionFailure::from_domain)
                })
            }
            FrozenRootOutput::InternalFacts(InternalResultDomain::PreparedWriteCommitV1) => {
                if !fits(WriteCommitEncoder::inline_capacity_bytes()) {
                    return Err(RootSessionFailure::WriteScratch.into());
                }
                self.channel.run_precredited(|| {
                    WriteCommitEncoder::try_new(input.chunk().record_batch().clone(), write_totals)
                        .map(|encoder| InputEncoder::WriteCommit(Box::new(encoder)))
                        .map_err(ExecutionFailure::from_domain)
                })
            }
            FrozenRootOutput::InternalFacts(InternalResultDomain::DeleteVerificationV1) => {
                if *single_record_rows != 0 {
                    return Err(ExecutionFailure::from_domain(
                        RootContractError::InvalidPayload,
                    ));
                }
                let receipt = deletion_verification_receipt(input.chunk())
                    .map_err(ExecutionFailure::from_domain)?;
                *single_record_rows = 1;
                Ok(InputEncoder::DeleteVerification(receipt))
            }
            FrozenRootOutput::ClientRows(_) => {
                let types: Arc<dyn novarocks_scalar_types::ClientInputTypeBindings> =
                    input.chunk().chunk_schema_ref();
                if !client_types
                    .as_ref()
                    .is_some_and(|proof| proof.is_for(&self.spec().contract, &types))
                {
                    let proof = self.run_root_memory(|| {
                        let shared = client_types
                            .as_ref()
                            .and_then(|proof| proof.rebind_shared(types.clone()));
                        Ok(match shared {
                            Some(proof) => proof,
                            None => novarocks_result_render::ValidatedClientInput::try_new(
                                novarocks_scalar_types::ValidatedClientInputTypes::try_new(
                                    Arc::clone(&self.spec().contract),
                                    types,
                                )
                                .map_err(ExecutionFailure::from_domain)?,
                            )
                            .map_err(ExecutionFailure::from_domain)?,
                        })
                    })?;
                    self.channel
                        .accept_delivery()
                        .map_err(|cause| cause.into_execution())?;
                    *client_types = Some(proof);
                }
                self.channel.run_precredited(|| {
                    let encoder = ClientRowEncoder::try_new_typed_root(
                        client_types.as_ref().unwrap().clone(),
                        input.chunk().record_batch().clone(),
                    )
                    .map_err(ExecutionFailure::from_domain)?;
                    if !encoder
                        .scratch_capacity_bytes()
                        .checked_add(size_of::<ClientRowEncoder>())
                        .is_some_and(fits)
                    {
                        return Err(RootSessionFailure::RendererScratch.into());
                    }
                    Ok(InputEncoder::Client(Box::new(encoder)))
                })
            }
            FrozenRootOutput::CountOnly => Err(RootSessionFailure::NoInputCursor.into()),
        }
    }
    /// Domain facts a normal sealed End must already hold. A write root
    /// without its SUMMARY fails instead of publishing a success End.
    fn sealed_domain_complete(&self, state: &ProducerState) -> ExecutionResult<()> {
        if self.spec().contract.kind()
            == RootOutputKind::InternalFacts(InternalResultDomain::PreparedWriteCommitV1)
        {
            state
                .write_totals
                .finish()
                .map_err(ExecutionFailure::from_domain)?;
        }
        if self.spec().contract.kind()
            == RootOutputKind::InternalFacts(InternalResultDomain::DeleteVerificationV1)
            && state.single_record_rows != 1
        {
            return Err(ExecutionFailure::from_domain(
                RootContractError::InvalidPayload,
            ));
        }
        Ok(())
    }
}
impl RootResultSession for RpcRootResultSession {
    fn precredited_observation(&self) -> Option<&LaneShards> {
        self.shared.channel.precredited_observation()
    }

    fn spec(&self) -> &RootResultWriteSpec {
        self.shared.channel.spec()
    }
    fn writable_observable(&self) -> Arc<Observable> {
        self.shared.authority.observable()
    }
    fn try_acquire_input(&self) -> Result<RootInputAdmission, TaskIoError> {
        {
            let state = self.shared.state();
            if state.failed.is_some() {
                return Err(io_error(RootSessionFailure::ProducerClosed));
            }
            if self.shared.channel.is_closed() || state.sealed || state.cleanup_started {
                return Err(io_error(RootSessionFailure::InputClosed));
            }
        }
        if self.shared.state().input.is_some() {
            return Ok(RootInputAdmission::Blocked);
        }
        let RootInputReservationAdmission::Granted(mut reservation) =
            self.shared.authority.try_reserve()?
        else {
            return Ok(RootInputAdmission::Blocked);
        };
        let mut credit = match self
            .shared
            .channel
            .try_reserve_input(reservation.required_bytes())
        {
            Ok(ResultWriteAdmission::Granted(credit)) => Some(credit),
            Ok(ResultWriteAdmission::Blocked) => {
                reservation.release_unfunded();
                return Ok(RootInputAdmission::Blocked);
            }
            Err(cause) => return Err(io_error(cause)),
        };
        match reservation.try_bind(&mut credit) {
            Ok(RootInputAdmission::Granted(permit)) => Ok(RootInputAdmission::Granted(permit)),
            Ok(RootInputAdmission::Blocked) => {
                reservation.retire_credit(&mut credit);
                Ok(RootInputAdmission::Blocked)
            }
            Err(cause) => {
                reservation.retire_credit(&mut credit);
                Err(cause)
            }
        }
    }

    fn submit_input(
        &self,
        submitted: &mut Option<novarocks_execution::runtime::task::io::RootResultInput>,
    ) -> Result<(), TaskIoError> {
        let original = submitted
            .as_ref()
            .expect("submission borrows one original input slot");
        if !self.shared.authority.owns_original(original.permit()) {
            return Err(io_error(RootSessionFailure::ForeignPermit));
        }
        {
            let state = self.shared.state();
            if let Some(cause) = self.shared.input_refusal(&state) {
                return Err(io_error(cause));
            }
        }
        // Bounded structural inspection only: no render/hydrate/row counting
        // in the driver. An oversized/unknown original cannot enter the queue.
        let cap = original.permit().original_backing_bytes();
        if let Err(error) = borrowed_root_chunk_storage(
            original.chunk(),
            RootArrayStorageLimits {
                bytes: cap,
                nodes: 2 * RootProfileV1::SCHEMA_TYPE_NODES,
                depth: RootProfileV1::MAX_DEPTH,
            },
        ) {
            return Err(io_error(error));
        }
        let mut state = self.shared.state();
        if let Some(cause) = self.shared.input_refusal(&state) {
            drop(state);
            return Err(io_error(cause));
        }
        if let Err(cause) = self.shared.channel.accept_delivery() {
            drop(state);
            return Err(io_error(cause));
        }
        if let Err(error) = self.shared.start(&mut state) {
            drop(state);
            return Err(error);
        }
        // The one linear transfer is pure and occurs only after every
        // fallible pre-acceptance operation. A rejected/unwound call leaves
        // the original carrier in the caller's existing cleanup continuation.
        state.input = Some(Input::new(
            submitted.take().expect("accepted original input"),
        ));
        drop(state);
        self.shared.wake()
    }
    fn finish_input(&self) -> Result<(), TaskIoError> {
        let mut state = self.shared.state();
        if state.failed.is_some() {
            return Err(io_error(RootSessionFailure::ProducerClosed));
        }
        if self.shared.channel.is_closed() {
            return Err(io_error(RootSessionFailure::ProducerClosed));
        }
        self.shared.start(&mut state)?;
        state.sealed = true;
        #[cfg(test)]
        {
            let hook = self.shared.before_finish_wake.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        // Activate while the session lock still excludes a Complete turn.
        // A normal End must not retire this registration before its wake.
        let wake = self.shared.wake();
        drop(state);
        wake?;
        Ok(())
    }
    fn producer_state(&self) -> RootProducerState {
        let state = self.shared.state();
        if state.completed {
            return self.shared.channel.producer_state();
        }
        if let Some(failure) = &state.failed {
            return failure.producer_state();
        }
        if self.shared.channel.is_closed() {
            return RootProducerState::AwaitTerminalControl;
        }
        let published = self.shared.channel.producer_state();
        if state.sealed && published == RootProducerState::Accepting {
            RootProducerState::Finishing
        } else {
            published
        }
    }
    fn producer_exit_observable(&self) -> Arc<Observable> {
        self.exit_observable.clone()
    }
    fn poll_producer_exit(&self, waker: &std::task::Waker) -> RootWorkExitProgress {
        let pool = match self.exit.poll(RootExitOwner::Runtime, waker) {
            Ok(RootProducerExitStatus::Exited) => RootWorkExitProgress::Exited,
            Ok(RootProducerExitStatus::Pending) => RootWorkExitProgress::Pending,
            Ok(RootProducerExitStatus::Unresolved | RootProducerExitStatus::NoJobInstalled)
            | Err(_) => RootWorkExitProgress::Unresolved,
        };
        // Pool completion can precede an independent issuer notification tail.
        // Register both actual owners, including after the pool already exited.
        join_root_exit_progress(pool, self.shared.authority.poll_input_exit(waker))
    }
    fn abort(&self, reason: ResultAbort) {
        self.shared.request_abort(reason);
        let _ = self.shared.wake.request_cancel();
    }
}
impl RootProducerJob for RpcRootWork {
    fn memory_observation(&self) -> &LaneShards {
        &self.observation
    }

    fn turn(&self) -> RootProducerTurn {
        #[cfg(test)]
        {
            let hook = self.shared.before_pool_turn.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let mut state = self.shared.state();
        let before = self.shared.channel.snapshot();
        state.completed |= before.end_sequence.is_some();
        if state.completed {
            assert!(
                state.input.is_none() && state.builder.is_none(),
                "published End must have released its original input and builder"
            );
            return RootProducerTurn::Complete;
        }
        #[cfg(novarocks_dev_controls)]
        let completion_observation = (|| {
            if !state.sealed || state.failed.is_some() {
                return None;
            }
            let observer = self.shared.task_protocol_observer.get()?;
            let query = self.shared.channel.memory_scope()?.query();
            Some(RootAsyncCompletion {
                observer: observer.as_ref(),
                query,
                task: self.shared.spec().task,
                stream: before,
                before_accounted: query.accounted_bytes(),
            })
        })();
        let turn = match self.shared.advance(&mut state) {
            Ok(turn) => turn,
            Err(source) => {
                // advance never changes failed and returns Complete without
                // constructing a source when that record already exists. This
                // pure move reserves the first record before abort can enter;
                // no projection, callback or opaque destructor runs here.
                state.failed = Some(RootFailureRecord::new(source));
                state.sealed = true;
                RootProducerTurn::Complete
            }
        };
        let after = self.shared.channel.snapshot();
        let published_end = turn_has_published_end(turn, after.end_sequence);
        state.completed |= published_end;
        let retire =
            state.failed.is_some() || state.input.as_ref().is_some_and(|input| input.retiring);
        #[cfg(novarocks_dev_controls)]
        let completion_observation = completion_observation
            .filter(|_| published_end)
            .map(|sample| (sample.query.accounted_bytes(), sample));
        drop(state);
        if turn == RootProducerTurn::Complete {
            self.shared.wake.begin_cleanup();
        }
        #[cfg(novarocks_dev_controls)]
        if let Some((committed, sample)) = completion_observation
            && sample.observer.is_active()
        {
            sample.emit(after, committed);
        }
        if !retire {
            return turn;
        }
        match turn {
            RootProducerTurn::Complete => RootProducerTurn::RetireThenComplete,
            RootProducerTurn::Yielded => RootProducerTurn::RetireThenYield,
            _ => unreachable!("only completed work retires input or a failure source"),
        }
    }
    fn retire_turn(&self) -> RootCleanupProgress {
        if self
            .shared
            .retire_failure_source(FailureRecordKind::Primary)
            == RootCleanupProgress::Unresolved
        {
            return RootCleanupProgress::Unresolved;
        }
        self.shared.retire_completed_input()
    }
    fn cancel(&self) {
        // A sealed channel supplies a local terminal observation. Its cleanup
        // must not propose a separate conclusion for the original Task.
        if self.shared.channel.is_closed() {
            self.shared.state().channel_sealed = true;
        } else {
            self.shared
                .request_abort(ResultAbort::Cancelled(String::new()));
        }
    }
    fn cleanup_step(
        &self,
        phase: u16,
        predecessors: RootCleanupPredecessors,
        completion: crate::root_producer_pool::RootCleanupCompletion,
    ) -> RootCleanupProgress {
        // Work with opaque holders, destruction or observer callbacks must
        // leave the shared CPU pool. Empty slots need only a metadata check.
        let dispatch = match phase {
            1 => !self.shared.state().completed,
            2..=5 => self.shared.state().input.is_some(),
            6 => self.shared.state().client_types.is_some(),
            7 => self.shared.state().builder.is_some(),
            14 => self.shared.state().failed.is_some(),
            15 => self.shared.state().cleanup_failure.is_some(),
            12 | 13 => cfg!(test),
            _ => true,
        };
        if dispatch {
            let shared = self.shared.clone();
            return completion.defer(self.observation.clone(), move || {
                #[cfg(novarocks_dev_controls)]
                if phase == 0
                    && let Some(claim) = shared.cleanup_hold.get()
                {
                    // The original completion is parked on the blocking executor.
                    // No Root pool thread or session lock waits for the runner.
                    return shared.hold_first_cleanup(claim, predecessors);
                }
                shared.cleanup_step(phase, predecessors)
            });
        }
        self.shared.cleanup_step(phase, predecessors)
    }
}

impl RootSessionState {
    #[cfg(novarocks_dev_controls)]
    fn root_stage_identity(&self) -> String {
        let task = self.channel.spec().task;
        let execution = task.query_execution_id();
        let (slot, generation) = self.wake.slot_identity();
        format!(
            "backend={} execution_id={}:{}:{} generation={generation} slot={slot} stage={} task={}",
            task.worker_process_id(),
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            task.stage_id().get(),
            task.task_id().get()
        )
    }

    #[cfg(novarocks_dev_controls)]
    fn hold_first_cleanup(
        &self,
        claim: &crate::test_controls::RpcFaultClaim,
        predecessors: RootCleanupPredecessors,
    ) -> RootCleanupProgress {
        use novarocks_observation_markers::{ROOT_STAGE_COMPLETED, ROOT_STAGE_PENDING};
        claim
            .record_hit()
            .expect("publish original Root cleanup hold");
        let fields = format!(
            "{} phase=0 token={}",
            self.root_stage_identity(),
            claim.token
        );
        eprintln!("{ROOT_STAGE_PENDING} {fields}");
        tokio::runtime::Handle::current()
            .block_on(claim.clone().wait_for_action_end())
            .expect("release original Root cleanup hold");
        let receipt = self.cleanup_step(0, predecessors);
        if receipt == RootCleanupProgress::Exited {
            eprintln!("{ROOT_STAGE_COMPLETED} {fields}");
        }
        receipt
    }

    fn input_refusal(&self, state: &ProducerState) -> Option<ExecutionFailure> {
        if state.failed.is_some() {
            return Some(RootSessionFailure::ProducerClosed.into());
        }
        if state.sealed || state.cleanup_started || self.channel.is_closed() {
            return Some(RootSessionFailure::InputClosed.into());
        }
        state
            .input
            .is_some()
            .then(|| RootSessionFailure::InputNotAccepting.into())
    }
    fn request_abort(&self, reason: ResultAbort) {
        self.wake.begin_cleanup();
        let mut state = self.state();
        state.completed |= self.channel.snapshot().end_sequence.is_some();
        if state.completed || state.cleanup_started {
            return;
        }
        if state.failed.is_none() {
            state.abort_is_rollback = matches!(
                reason,
                ResultAbort::PrepareRollback | ResultAbort::NeverStarted
            );
        }
        if state.failed.is_none() {
            state.failed = Some(RootFailureRecord::new(
                RootSessionFailure::ObservedStop.into(),
            ));
        }
        state.sealed = true;
    }
    fn exit_input_phase(&self, phase: InputExitPhase) -> RootCleanupProgress {
        let action = self
            .state()
            .input
            .as_mut()
            .and_then(|input| input.take_exit_action(phase));
        let Some(action) = action else {
            let state = self.state();
            return if state
                .input
                .as_ref()
                .is_none_or(|input| input.exits[phase.index()] == InputOwnerExit::Exited)
            {
                RootCleanupProgress::Exited
            } else {
                RootCleanupProgress::Unresolved
            };
        };
        match action.run() {
            InputExitOutcome::RetainedPermit(permit) => {
                let mut state = self.state();
                let input = state
                    .input
                    .as_mut()
                    .expect("original input remains during retirement");
                input._permit = Some(permit);
                input.exits[phase.index()] = InputOwnerExit::Unresolved;
                RootCleanupProgress::Unresolved
            }
            InputExitOutcome::Exited => {
                let removed = {
                    let mut state = self.state();
                    let input = state
                        .input
                        .as_mut()
                        .expect("input retained during retirement");
                    input.note_exit(phase);
                    if input.fully_exited() {
                        state.input.take()
                    } else {
                        None
                    }
                };
                if removed.is_some() {
                    {
                        let _removed = removed;
                    }
                    // The permit receipt precedes reopening this RPC slot.
                    self.authority.notify_readiness();
                }
                RootCleanupProgress::Exited
            }
        }
    }
    fn retire_completed_input(&self) -> RootCleanupProgress {
        let mut progress = RootCleanupProgress::Exited;
        if self
            .state()
            .input
            .as_ref()
            .is_some_and(|input| input.retiring)
        {
            for phase in InputExitPhase::ALL {
                if self.exit_input_phase(phase) == RootCleanupProgress::Unresolved {
                    progress = RootCleanupProgress::Unresolved;
                }
            }
        }
        progress
    }
    fn cleanup_step(
        &self,
        phase: u16,
        predecessors: RootCleanupPredecessors,
    ) -> RootCleanupProgress {
        match phase {
            0 => {
                {
                    let mut state = self.state();
                    state.cleanup_started = true;
                    state.sealed = true;
                    state.completed |= self.channel.snapshot().end_sequence.is_some();
                }
                self.authority.close();
            }
            1 => {
                if !self.state().completed {
                    self.channel.close(RootRetentionClose::ParticipationAborted);
                    #[cfg(test)]
                    {
                        let observer = self.after_cleanup_close.lock().unwrap().take();
                        if let Some(observer) = observer {
                            // The actual channel close returned; this worker
                            // holds neither Root mutex, and the original CPU
                            // cleanup phase has not advanced to input disposal.
                            observer();
                        }
                    }
                }
            }
            2..=5 => return self.exit_input_phase(InputExitPhase::ALL[(phase - 2) as usize]),
            6 => {
                let owner = self.state().client_types.take();
                drop(owner);
            }
            7 => {
                let owner = {
                    let mut state = self.state();
                    state.used = 0;
                    state.builder.take()
                };
                drop(owner);
            }
            8 => {
                // Unknown data must retain its encoder responsibility. The
                // pool already owns the failed phase and its original work.
                let producer = {
                    let mut state = self.state();
                    if !encoder_cleanup_ready(
                        predecessors,
                        state.input.is_some(),
                        state.builder.is_some(),
                    ) {
                        return RootCleanupProgress::Unresolved;
                    }
                    state.producer.take()
                };
                if let Some(producer) = producer
                    && let Some(source) = producer.finish_encoder()
                {
                    self.capture_failure(source);
                    return self.retire_failure_source(FailureRecordKind::Primary);
                }
            }
            14 | 15 => {
                // These fixed source actions cannot use field emptiness or a
                // logical terminal as the missing data/capture exit proof.
                if !predecessors.all_exited() {
                    return RootCleanupProgress::Unresolved;
                }
                return self.retire_failure_source(if phase == 14 {
                    FailureRecordKind::Primary
                } else {
                    FailureRecordKind::Cleanup
                });
            }
            9 => {
                let owner = self.failure_reporter.lock().unwrap().take();
                drop(owner);
            }
            10 => {
                let terminal = self.state().take_terminal_observation();
                if let Some(terminal) = terminal {
                    self.observe_terminal(terminal);
                }
            }
            11 => self.authority.notify_readiness(),
            12 => {
                #[cfg(test)]
                {
                    let owner = self.before_finish_wake.lock().unwrap().take();
                    drop(owner);
                }
            }
            13 => {
                #[cfg(test)]
                {
                    let owner = self.before_pool_turn.lock().unwrap().take();
                    drop(owner);
                }
            }
            _ => unreachable!("closed Root cleanup plan"),
        }
        RootCleanupProgress::Exited
    }
}
fn join_root_exit_progress(
    pool: RootWorkExitProgress,
    issuer: RootWorkExitProgress,
) -> RootWorkExitProgress {
    match (pool, issuer) {
        (RootWorkExitProgress::Unresolved, _) | (_, RootWorkExitProgress::Unresolved) => {
            RootWorkExitProgress::Unresolved
        }
        (RootWorkExitProgress::Exited, RootWorkExitProgress::Exited) => {
            RootWorkExitProgress::Exited
        }
        _ => RootWorkExitProgress::Pending,
    }
}
fn io_error<E>(source: E) -> TaskIoError
where
    E: std::error::Error
        + novarocks_execution_types::failure::FailureProjection
        + Send
        + Sync
        + 'static,
{
    TaskIoError::from_domain(
        TaskIoOperation::ResultWrite,
        TaskIoErrorKind::Unavailable,
        source,
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod failure_record_tests {
    use super::*;
    use novarocks_execution_types::{SourceRetentionCapability, failure::FailureProjection};

    #[derive(Debug)]
    struct SourceExit {
        exits: Arc<AtomicUsize>,
        unwound: Arc<AtomicBool>,
    }
    impl SourceRetentionCapability for SourceExit {}
    impl Drop for SourceExit {
        fn drop(&mut self) {
            self.unwound
                .store(std::thread::panicking(), Ordering::Release);
            self.exits.fetch_add(1, Ordering::AcqRel);
        }
    }
    fn source() -> (ExecutionFailure, Arc<AtomicUsize>, Arc<AtomicBool>) {
        let source: ExecutionFailure = novarocks_functions::KernelFailure::DeadlineExceeded.into();
        let exits = Arc::new(AtomicUsize::new(0));
        let unwound = Arc::new(AtomicBool::new(false));
        source.retain_source_lifetime(Box::new(SourceExit {
            exits: exits.clone(),
            unwound: unwound.clone(),
        }));
        (source, exits, unwound)
    }

    #[test]
    fn neutral_record_retains_the_first_fact_without_retaining_the_source_graph() {
        let (source, exits, _) = source();
        let original = source.clone();
        let fact = source.failure_fact();
        let mut record = RootFailureRecord::new(source);
        assert_eq!(
            record.producer_state(),
            RootProducerState::AwaitTerminalControl
        );
        let source = ManuallyDrop::into_inner(record.begin_action().unwrap().unwrap());
        assert!(std::ptr::eq(source.cause(), original.cause()));
        record.observation = Some(RootFailureObservation::from_failure(&source));
        record.finish_action(FailureSourcePhase::Transferred);
        assert!(record.begin_action().unwrap().is_none());
        let retained = record.producer_state();
        assert!(
            matches!(&retained, RootProducerState::Failed(observation) if observation.fact() == fact)
        );
        drop(source);
        assert_eq!(
            exits.load(Ordering::Acquire),
            0,
            "an actual caller still owns E"
        );
        drop(original);
        assert_eq!(exits.load(Ordering::Acquire), 1);
        assert_eq!(record.producer_state(), retained);
        assert_eq!(record.phase, FailureSourcePhase::Transferred);
    }

    #[test]
    fn a_started_source_cannot_be_inferred_exited_from_its_empty_field() {
        let (source, exits, _) = source();
        let mut record = RootFailureRecord::new(source);
        let source = record.begin_action().unwrap().unwrap();
        assert!(record.live_source.is_none());
        assert!(record.begin_action().is_err());
        record.restore_unresolved(Some(source));
        assert_eq!(record.phase, FailureSourcePhase::Unresolved);
        assert!(record.live_source.is_some());
        assert!(record.begin_action().is_err());
        assert_eq!(exits.load(Ordering::Acquire), 0);
        // Test teardown destroys the actual retained object, without changing
        // or discharging the unknown record's independent state.
        drop(ManuallyDrop::into_inner(record.live_source.take().unwrap()));
        assert_eq!(exits.load(Ordering::Acquire), 1);
        assert_eq!(record.phase, FailureSourcePhase::Unresolved);
    }

    #[test]
    fn a_source_consumed_during_unwind_does_not_become_a_successful_handoff() {
        let (source, exits, unwound) = source();
        let mut record = RootFailureRecord::new(source);
        let source = record.begin_action().unwrap().unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _original = ManuallyDrop::into_inner(source);
            panic!("the actual source-consuming call did not return");
        }));
        assert!(result.is_err());
        record.restore_unresolved(None);
        assert!(record.live_source.is_none());
        assert_eq!(exits.load(Ordering::Acquire), 1);
        assert!(unwound.load(Ordering::Acquire));
        assert_eq!(record.phase, FailureSourcePhase::Unresolved);
        assert!(record.begin_action().is_err());
        assert_eq!(
            record.producer_state(),
            RootProducerState::AwaitTerminalControl
        );
    }

    struct ReentrantSourceExit {
        target: Arc<std::sync::OnceLock<std::sync::Weak<Mutex<RootFailureRecord>>>>,
        observed: Arc<AtomicBool>,
    }
    impl std::fmt::Debug for ReentrantSourceExit {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("ReentrantSourceExit")
        }
    }
    impl SourceRetentionCapability for ReentrantSourceExit {}
    impl Drop for ReentrantSourceExit {
        fn drop(&mut self) {
            let record = self.target.get().unwrap().upgrade().unwrap();
            let available = record.try_lock().is_ok();
            self.observed.store(available, Ordering::Release);
        }
    }
    #[test]
    fn source_extraction_leaves_the_original_lock_free_for_its_real_destructor() {
        let source: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
        let target = Arc::new(std::sync::OnceLock::new());
        let observed = Arc::new(AtomicBool::new(false));
        source.retain_source_lifetime(Box::new(ReentrantSourceExit {
            target: target.clone(),
            observed: observed.clone(),
        }));
        let record = Arc::new(Mutex::new(RootFailureRecord::new(source)));
        assert!(target.set(Arc::downgrade(&record)).is_ok());
        let source = record.lock().unwrap().begin_action().unwrap().unwrap();
        let observation = RootFailureObservation::from_failure(&source);
        record.lock().unwrap().observation = Some(observation);
        drop(ManuallyDrop::into_inner(source));
        assert!(observed.load(Ordering::Acquire));
        record
            .lock()
            .unwrap()
            .finish_action(FailureSourcePhase::Disposed);
        assert!(matches!(
            record.lock().unwrap().producer_state(),
            RootProducerState::Failed(_)
        ));
    }
}

#[cfg(test)]
mod producer_tests;
