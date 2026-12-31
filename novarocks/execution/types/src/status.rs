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

//! Task state, immutable versioned status snapshots, and final task info.
//!
//! `TaskStatus` is the single authority for a task's lifecycle and terminal
//! outcome. Every published version binds one complete immutable snapshot: a
//! backend never re-renders an already published version from mutable
//! metrics, and a terminal snapshot can never be overwritten.
//!
//! `FinalTaskInfo` is observation only. Losing it costs diagnostics, never
//! correctness: success and failure are decided by `TaskStatus` alone.

use std::fmt;
use std::time::Duration;

use crate::task_execution::domain::DomainVersion;
use crate::task_execution::identity::TaskIdentity;
use crate::task_execution::task_stop::FinalTaskInfoKey;

/// Largest human-readable detail carried by a failure or rejection.
pub const SAFE_DETAIL_MAX_BYTES: usize = novarocks_failure_types::DIAGNOSTIC_MAX_BYTES;

/// Largest structured field path carried by a validation failure.
pub const SAFE_FIELD_PATH_MAX_BYTES: usize = 256;

/// Lifecycle state of one task.
///
/// The state family matches what a pipelined engine actually needs to
/// distinguish, rather than collapsing to a success flag: normal
/// cancellation is a different terminal state from failure and from abort.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum TaskState {
    /// Worker accepted the identity; preparation or installed-but-not-running
    /// work has not started execution. `TaskStatus.installed` distinguishes the
    /// two phases without inventing another terminal family.
    Planned,
    /// The pipeline is consuming input, running operators, or still owes
    /// output that is not yet produced, consumed, or acknowledged.
    Running,
    /// Execution and this task's fixed output responsibility both completed.
    Finished,
    /// This task is no longer needed and is stopping normally.
    Canceling,
    /// Normal early termination completed.
    Canceled,
    /// A query or stage failure is forcing this task down.
    Aborting,
    /// Forced termination completed.
    Aborted,
    /// This task's own error is converging and cleaning up.
    Failing,
    /// This task's own error terminated it.
    Failed,
}

impl TaskState {
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Finished | Self::Canceled | Self::Aborted | Self::Failed
        )
    }

    /// Whether this state means the task's own error terminated or is
    /// terminating it.
    pub const fn is_failure(self) -> bool {
        matches!(self, Self::Failing | Self::Failed)
    }

    /// Whether the task is on a normal early-termination path.
    pub const fn is_cancellation(self) -> bool {
        matches!(self, Self::Canceling | Self::Canceled)
    }

    /// Whether the task is on a forced-termination path.
    pub const fn is_abort(self) -> bool {
        matches!(self, Self::Aborting | Self::Aborted)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "PLANNED",
            Self::Running => "RUNNING",
            Self::Finished => "FINISHED",
            Self::Canceling => "CANCELING",
            Self::Canceled => "CANCELED",
            Self::Aborting => "ABORTING",
            Self::Aborted => "ABORTED",
            Self::Failing => "FAILING",
            Self::Failed => "FAILED",
        }
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Why a bounded string is not representable.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SafeTextTooLong {
    limit: usize,
    actual: usize,
}

impl SafeTextTooLong {
    pub const fn limit(self) -> usize {
        self.limit
    }

    pub const fn actual(self) -> usize {
        self.actual
    }
}

impl fmt::Display for SafeTextTooLong {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "text is {} bytes, limit is {}",
            self.actual, self.limit
        )
    }
}

impl std::error::Error for SafeTextTooLong {}

/// Bounded, already-redacted diagnostic text.
///
/// Constructing this type is the point where a producer asserts the text
/// carries no credential material and no reversible derivative of one. The
/// bound is enforced here so an anomalous task cannot inflate a status
/// snapshot, a retained terminal record, or a profile.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct SafeDetail(String);

impl SafeDetail {
    pub fn new(value: impl Into<String>) -> Result<Self, SafeTextTooLong> {
        let value = value.into();
        if value.len() > SAFE_DETAIL_MAX_BYTES {
            return Err(SafeTextTooLong {
                limit: SAFE_DETAIL_MAX_BYTES,
                actual: value.len(),
            });
        }
        let value = if value.capacity() > SAFE_DETAIL_MAX_BYTES {
            value.into_boxed_str().into_string()
        } else {
            value
        };
        Ok(Self(value))
    }

    /// Truncates on a UTF-8 boundary instead of rejecting.
    ///
    /// Use this only where losing the tail of a diagnostic is better than
    /// losing the whole failure, never for protocol content.
    pub fn truncating(value: &str) -> Self {
        if value.len() <= SAFE_DETAIL_MAX_BYTES {
            return Self(value.to_owned());
        }
        let mut end = SAFE_DETAIL_MAX_BYTES;
        while end > 0 && !value.is_char_boundary(end) {
            end -= 1;
        }
        Self(value[..end].to_owned())
    }

    /// Formats directly into the diagnostic bound, without first allocating
    /// an unbounded rendering of a connector error or panic payload.
    pub fn truncating_display(value: impl fmt::Display) -> Self {
        Self(novarocks_failure_types::BoundedDetail::truncating_display(value).into_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SafeDetail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Bounded structured field path of a validation failure.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct SafeFieldPath(String);

impl SafeFieldPath {
    pub fn new(value: impl Into<String>) -> Result<Self, SafeTextTooLong> {
        let value = value.into();
        if value.len() > SAFE_FIELD_PATH_MAX_BYTES {
            return Err(SafeTextTooLong {
                limit: SAFE_FIELD_PATH_MAX_BYTES,
                actual: value.len(),
            });
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SafeFieldPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Coarse response carrier. Task failure facts remain authoritative.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum TaskFailureCategory {
    /// An operator, connector, or runtime error inside this task.
    Execution,
    /// This task could not obtain memory, threads, or another local resource.
    ResourceExhausted,
    /// An inbound exchange frame was rejected, or a destination failed.
    Exchange,
    /// A malformed or illegal protocol request reached this task.
    Protocol,
    /// An engine invariant was violated.
    Internal,
    /// A valid plan requires a capability this compiled interpreter lacks.
    Unsupported,
}

impl TaskFailureCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Execution => "EXECUTION",
            Self::ResourceExhausted => "RESOURCE_EXHAUSTED",
            Self::Exchange => "EXCHANGE",
            Self::Protocol => "PROTOCOL",
            Self::Internal => "INTERNAL",
            Self::Unsupported => "UNSUPPORTED",
        }
    }
}

impl fmt::Display for TaskFailureCategory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The lifecycle phase that produced a task's own failure.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum TaskFailurePhase {
    Preparation,
    Execution,
}

impl TaskFailurePhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Preparation => "PREPARATION",
            Self::Execution => "EXECUTION",
        }
    }
}

impl fmt::Display for TaskFailurePhase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The producer's neutral facts and bounded, redacted detail for one Task failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskFailure {
    fact: crate::failure::FailureFact,
    detail: SafeDetail,
    phase: TaskFailurePhase,
}

impl TaskFailure {
    pub const fn new(fact: crate::failure::FailureFact, detail: SafeDetail) -> Self {
        Self::new_in_phase(fact, detail, TaskFailurePhase::Execution)
    }
    pub const fn new_in_phase(
        fact: crate::failure::FailureFact,
        detail: SafeDetail,
        phase: TaskFailurePhase,
    ) -> Self {
        Self {
            fact,
            detail,
            phase,
        }
    }
    pub const fn fact(&self) -> crate::failure::FailureFact {
        self.fact
    }
    /// A lossy response projection, never recovery policy or a source of facts.
    pub const fn category(&self) -> TaskFailureCategory {
        use crate::failure::FailureClass;
        match self.fact.class() {
            FailureClass::Unsupported => TaskFailureCategory::Unsupported,
            FailureClass::Resource => TaskFailureCategory::ResourceExhausted,
            FailureClass::Invariant | FailureClass::Unexpected => TaskFailureCategory::Internal,
            FailureClass::Data
            | FailureClass::Dependency
            | FailureClass::Representation
            | FailureClass::Control => TaskFailureCategory::Execution,
        }
    }
    pub const fn detail(&self) -> &SafeDetail {
        &self.detail
    }
    pub const fn phase(&self) -> TaskFailurePhase {
        self.phase
    }
}
impl crate::failure::FailureProjection for TaskFailure {
    fn failure_fact(&self) -> crate::failure::FailureFact {
        self.fact
    }
}
impl fmt::Display for TaskFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.category(), self.detail)
    }
}

/// The only normal cancellation reason this release recognises.
///
/// A closed single-reason enum is deliberate: it is what keeps a real failure
/// from being dressed up as a success-compatible cancellation. Client
/// cancellation, query failure, and abandonment all take the abort path
/// instead and produce `ABORTED`.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum CancelReason {
    /// The consumer of this task's output no longer needs it.
    UpstreamNoLongerNeeded,
}

impl CancelReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UpstreamNoLongerNeeded => "UPSTREAM_NO_LONGER_NEEDED",
        }
    }
}

impl fmt::Display for CancelReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Why a task was forcibly terminated.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum AbortCause {
    /// The client or the query itself failed, including an explicit kill.
    QueryFailed,
    /// The node execution lost contact with its coordinator.
    Abandoned,
    /// Another task of the same query failed.
    PeerTaskFailed,
}

impl AbortCause {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QueryFailed => "QUERY_FAILED",
            Self::Abandoned => "ABANDONED",
            Self::PeerTaskFailed => "PEER_TASK_FAILED",
        }
    }
}

impl fmt::Display for AbortCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The cause a non-finished terminal or terminating state must carry.
#[expect(
    clippy::large_enum_variant,
    reason = "This shared FE/BE status contract carries typed TaskFailure inline; boxing would change status ownership and allocate during failure publication."
)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TerminationDetail {
    Canceled(CancelReason),
    Aborted(AbortCause),
    Failed(TaskFailure),
}

impl TerminationDetail {
    /// Whether this cause is compatible with the query still succeeding.
    ///
    /// Only a normal cancellation is. It is what lets a `LIMIT` query finish
    /// while its upstream tasks are still being stood down.
    pub const fn is_success_compatible(&self) -> bool {
        matches!(self, Self::Canceled(_))
    }

    /// Whether this cause only reports that something else ended the attempt.
    ///
    /// `PeerTaskFailed` is the one such cause: a query context carries it to
    /// say a task of the same query failed, and the backend that sends it
    /// deliberately does not claim to know which or why -- the failing task's
    /// own terminal is the authority on that. It is therefore a placeholder,
    /// not an explanation, and an attempt that reports it to a client has told
    /// them nothing they can act on.
    pub const fn is_derived(&self) -> bool {
        matches!(self, Self::Aborted(AbortCause::PeerTaskFailed))
    }
}

/// Monotonic status version.
///
/// The first snapshot a task ever publishes is version one, and it is the one
/// carried back by `CreateTaskAck`, which closes the window between creating a
/// task and observing it.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct TaskStatusVersion(std::num::NonZeroU64);

/// Why a status version is not representable.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ZeroTaskStatusVersion;

impl fmt::Display for ZeroTaskStatusVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("task status version must be nonzero")
    }
}

impl std::error::Error for ZeroTaskStatusVersion {}

impl TaskStatusVersion {
    /// The version of the snapshot returned by `CreateTaskAck`.
    pub const FIRST: Self = Self(std::num::NonZeroU64::new(1).expect("one is nonzero"));

    pub fn new(value: u64) -> Result<Self, ZeroTaskStatusVersion> {
        std::num::NonZeroU64::new(value)
            .map(Self)
            .ok_or(ZeroTaskStatusVersion)
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// The next version this task will publish.
    pub const fn next(self) -> Option<Self> {
        match std::num::NonZeroU64::new(self.0.get() + 1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

impl fmt::Display for TaskStatusVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.get().fmt(formatter)
    }
}

/// What a task advertises about its dynamic filter domain.
///
/// Only the version and bounded counts travel in a status snapshot. The
/// payload is read separately, so a large filter can never inflate the
/// lifecycle channel.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct DynamicFilterAdvertisement {
    version: DomainVersion,
    domain_count: u32,
}

impl DynamicFilterAdvertisement {
    pub const fn new(version: DomainVersion, domain_count: u32) -> Self {
        Self {
            version,
            domain_count,
        }
    }

    pub const fn version(self) -> DomainVersion {
        self.version
    }

    pub const fn domain_count(self) -> u32 {
        self.domain_count
    }
}

/// Output facts of one task.
///
/// `FINISHED` requires `responsibility_complete`: an operator returning
/// end-of-stream is not enough, this task's output must also have been
/// produced, consumed, or acknowledged.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskOutputFacts {
    responsibility_complete: bool,
    buffered_rows: Option<u64>,
    buffered_bytes: Option<u64>,
}

impl TaskOutputFacts {
    pub const fn new(responsibility_complete: bool) -> Self {
        Self {
            responsibility_complete,
            buffered_rows: None,
            buffered_bytes: None,
        }
    }

    pub const fn with_buffered(mut self, rows: u64, bytes: u64) -> Self {
        self.buffered_rows = Some(rows);
        self.buffered_bytes = Some(bytes);
        self
    }

    pub const fn responsibility_complete(self) -> bool {
        self.responsibility_complete
    }

    /// Buffered rows, if this task reports them.
    ///
    /// A consumer must treat `None` as "not reported" and must never
    /// substitute a default: an absent metric is not zero.
    pub const fn buffered_rows(self) -> Option<u64> {
        self.buffered_rows
    }

    pub const fn buffered_bytes(self) -> Option<u64> {
        self.buffered_bytes
    }
}

/// Resource facts of one task. Every metric is optional and absence never
/// means zero.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskResourceFacts {
    memory_reservation_bytes: Option<u64>,
    peak_memory_reservation_bytes: Option<u64>,
    cumulative_user_memory_byte_millis: Option<CumulativeUserMemory>,
}

#[derive(Copy, Clone, Debug, PartialEq)]
struct CumulativeUserMemory(f64);

// The constructor admits finite, nonnegative values only.
impl Eq for CumulativeUserMemory {}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct InvalidCumulativeUserMemory;

impl fmt::Display for InvalidCumulativeUserMemory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cumulative user memory must be finite and nonnegative")
    }
}

impl std::error::Error for InvalidCumulativeUserMemory {}

impl TaskResourceFacts {
    pub const fn empty() -> Self {
        Self {
            memory_reservation_bytes: None,
            peak_memory_reservation_bytes: None,
            cumulative_user_memory_byte_millis: None,
        }
    }

    pub const fn with_memory_reservation_bytes(mut self, value: u64) -> Self {
        self.memory_reservation_bytes = Some(value);
        self
    }

    pub const fn with_peak_memory_reservation_bytes(mut self, value: u64) -> Self {
        self.peak_memory_reservation_bytes = Some(value);
        self
    }

    pub fn try_with_cumulative_user_memory_byte_millis(
        mut self,
        value: f64,
    ) -> Result<Self, InvalidCumulativeUserMemory> {
        if !value.is_finite() || value < 0.0 {
            return Err(InvalidCumulativeUserMemory);
        }
        self.cumulative_user_memory_byte_millis = Some(CumulativeUserMemory(value));
        Ok(self)
    }

    pub const fn with_memory_report(mut self, sample: Self) -> Self {
        self.memory_reservation_bytes = sample.memory_reservation_bytes;
        self.peak_memory_reservation_bytes = sample.peak_memory_reservation_bytes;
        self.cumulative_user_memory_byte_millis = sample.cumulative_user_memory_byte_millis;
        self
    }

    pub const fn memory_reservation_bytes(self) -> Option<u64> {
        self.memory_reservation_bytes
    }

    pub const fn peak_memory_reservation_bytes(self) -> Option<u64> {
        self.peak_memory_reservation_bytes
    }

    pub fn cumulative_user_memory_byte_millis(self) -> Option<f64> {
        self.cumulative_user_memory_byte_millis.map(|value| value.0)
    }
}

/// Writer facts of a distributed write task. Absent for a read task. Written
/// amounts belong to [`TaskExecutionCounters`].
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskWriterFacts {
    prepared_write_entries: Option<u32>,
}

impl TaskWriterFacts {
    pub const fn empty() -> Self {
        Self {
            prepared_write_entries: None,
        }
    }

    pub const fn with_prepared_write_entries(mut self, value: u32) -> Self {
        self.prepared_write_entries = Some(value);
        self
    }

    pub const fn prepared_write_entries(self) -> Option<u32> {
        self.prepared_write_entries
    }
}

/// Why a status snapshot is not a legal value.
#[expect(
    clippy::large_enum_variant,
    reason = "This shared FE/BE validator returns the typed mismatch directly; boxing would change the error contract and allocate on rejection."
)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskStatusError {
    /// `FAILED` or `FAILING` without a failure cause, and the mirror cases.
    MissingTerminationDetail(TaskState),
    /// A cause that does not match the state it is attached to.
    TerminationDetailMismatch {
        state: TaskState,
        detail: TerminationDetail,
    },
    /// A non-terminating state carrying a termination cause.
    UnexpectedTerminationDetail(TaskState),
    /// `FINISHED` without a complete output responsibility.
    FinishedWithoutOutputCompletion,
    /// Execution cannot run or finish before its input capability is installed.
    UninstalledExecutionState(TaskState),
    /// Preparation never committed successful installation.
    InstalledPreparationFailure,
}

impl fmt::Display for TaskStatusError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingTerminationDetail(state) => {
                write!(formatter, "{state} requires a termination cause")
            }
            Self::TerminationDetailMismatch { state, .. } => {
                write!(formatter, "termination cause does not match {state}")
            }
            Self::UnexpectedTerminationDetail(state) => {
                write!(formatter, "{state} must not carry a termination cause")
            }
            Self::FinishedWithoutOutputCompletion => formatter
                .write_str("FINISHED requires this task's output responsibility to be complete"),
            Self::UninstalledExecutionState(state) => {
                write!(formatter, "{state} requires the task to be installed")
            }
            Self::InstalledPreparationFailure => formatter
                .write_str("a preparation failure cannot report successful installation history"),
        }
    }
}

impl std::error::Error for TaskStatusError {}

/// Measurements of this task's local execution. A missing field means that
/// its value is unavailable. Queued, running and blocked drivers are current
/// counts. One snapshot reads them together.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskExecutionCounters {
    pub total_drivers: Option<u64>,
    pub queued_drivers: Option<u64>,
    pub running_drivers: Option<u64>,
    pub completed_drivers: Option<u64>,
    pub processed_rows: Option<u64>,
    pub physical_input_bytes: Option<u64>,
    pub internal_network_input_bytes: Option<u64>,
    pub physical_written_bytes: Option<u64>,
    /// Destination rows confirmed by early-effect writers, independent of sealing.
    pub committed_write_rows: Option<u64>,
    /// Rows in sends that may have taken effect, including lost replies.
    pub unknown_write_rows: Option<u64>,
    /// Cumulative thread CPU consumed by this task's execution.
    pub cpu_time_nanos: Option<u64>,
    /// Started drivers that cannot advance until something else happens. They
    /// remain part of `running_drivers`. A driver whose current split page is
    /// still being read is not blocked.
    pub blocked_drivers: Option<u64>,
    /// Whether any of the blocked drivers waits for memory.
    pub waiting_for_memory: Option<bool>,
    /// Cumulative monotonic time spent executing on threads. It covers the
    /// same work as `cpu_time_nanos`.
    pub scheduled_nanos: Option<u64>,
    /// Request time of the file reads this task received first, or the elapsed
    /// fetch time reported by a source without files. Parallel reads add up.
    pub physical_input_read_nanos: Option<u64>,
    /// Rows the page sources produced, before the engine deletes or filters.
    pub physical_input_rows: Option<u64>,
    pub internal_network_input_rows: Option<u64>,
    /// Logical size of the rows counted by `processed_rows`.
    pub processed_bytes: Option<u64>,
    /// Rows the task's output accepted, once for any number of receivers.
    pub output_rows: Option<u64>,
    pub output_bytes: Option<u64>,
    pub written_rows: Option<u64>,
    /// Logical size of the written rows, before file encoding.
    pub logical_written_bytes: Option<u64>,
}

impl TaskExecutionCounters {
    /// The worker has proved that this task performed no execution work.
    pub const fn no_work() -> Self {
        Self {
            total_drivers: Some(0),
            queued_drivers: Some(0),
            running_drivers: Some(0),
            completed_drivers: Some(0),
            processed_rows: Some(0),
            physical_input_bytes: Some(0),
            internal_network_input_bytes: Some(0),
            physical_written_bytes: Some(0),
            committed_write_rows: None,
            unknown_write_rows: None,
            cpu_time_nanos: Some(0),
            blocked_drivers: Some(0),
            waiting_for_memory: Some(false),
            scheduled_nanos: Some(0),
            physical_input_read_nanos: Some(0),
            physical_input_rows: Some(0),
            internal_network_input_rows: Some(0),
            processed_bytes: Some(0),
            output_rows: Some(0),
            output_bytes: Some(0),
            written_rows: Some(0),
            logical_written_bytes: Some(0),
        }
    }
}

/// The Task status reply reserves one progress entry per installed scan.
/// Worker preparation checks the actual scan set before opening split queues.
pub const MAX_SPLIT_PROGRESS_NODES: usize = 4_096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SplitProgress {
    pub plan_node_id: crate::PlanNodeId,
    pub received_through: Option<u64>,
    pub dequeued_through: Option<u64>,
    pub queued_items: u64,
    pub queued_bytes: u64,
    pub window_bytes: u64,
    pub closed: bool,
}

pub type SplitProgressSnapshot = std::sync::Arc<[SplitProgress]>;

/// Wall clock time of a worker event, in milliseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct UnixMillis(pub u64);

/// What only a person reads about a Task. An absent field was not observed,
/// which differs from zero.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TaskDiagnostics {
    /// When the worker first accepted the Task.
    pub created_at: Option<UnixMillis>,
    /// The first start of the earliest driver.
    pub first_start_at: Option<UnixMillis>,
    /// The first start of the latest driver.
    pub last_start_at: Option<UnixMillis>,
    /// The latest completion among the drivers that have finished.
    pub last_end_at: Option<UnixMillis>,
    /// When the worker first settled the terminal state.
    pub ended_at: Option<UnixMillis>,
    /// Cumulative over all drivers.
    pub blocked: Option<Duration>,
    /// Payload the Task output holds now.
    pub buffered_bytes: Option<u64>,
}

/// One immutable, complete status snapshot.
///
/// A published version is bound to exactly this value. A backend may drop a
/// coalesced non-current snapshot, but it may never publish a different value
/// under a version it already used.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskStatus {
    identity: TaskIdentity,
    version: TaskStatusVersion,
    state: TaskState,
    installed: bool,
    termination: Option<TerminationDetail>,
    dynamic_filters: Option<DynamicFilterAdvertisement>,
    output: TaskOutputFacts,
    resources: TaskResourceFacts,
    split_progress: SplitProgressSnapshot,
    writer: Option<TaskWriterFacts>,
    execution_counters: Option<TaskExecutionCounters>,
    diagnostics: Option<TaskDiagnostics>,
}

impl TaskStatus {
    /// The first snapshot of a freshly created task.
    pub fn created(identity: TaskIdentity) -> Self {
        Self {
            identity,
            version: TaskStatusVersion::FIRST,
            state: TaskState::Planned,
            installed: false,
            termination: None,
            dynamic_filters: None,
            output: TaskOutputFacts::default(),
            resources: TaskResourceFacts::empty(),
            split_progress: Default::default(),
            writer: None,
            execution_counters: None,
            diagnostics: None,
        }
    }

    /// Builds a snapshot, rejecting every state and cause combination the
    /// protocol does not allow.
    pub fn try_new(
        identity: TaskIdentity,
        version: TaskStatusVersion,
        state: TaskState,
        termination: Option<TerminationDetail>,
        output: TaskOutputFacts,
    ) -> Result<Self, TaskStatusError> {
        Self::try_new_with_installed(
            identity,
            version,
            state,
            termination,
            output,
            state != TaskState::Planned,
        )
    }

    /// Construct an exact snapshot, including whether installation ever
    /// committed. A terminal preparation failure retains `installed=false`.
    pub fn try_new_with_installed(
        identity: TaskIdentity,
        version: TaskStatusVersion,
        state: TaskState,
        termination: Option<TerminationDetail>,
        output: TaskOutputFacts,
        installed: bool,
    ) -> Result<Self, TaskStatusError> {
        if installed
            && matches!(termination.as_ref(), Some(TerminationDetail::Failed(failure))
            if failure.phase() == TaskFailurePhase::Preparation)
        {
            return Err(TaskStatusError::InstalledPreparationFailure);
        }
        if !installed && matches!(state, TaskState::Running | TaskState::Finished) {
            return Err(TaskStatusError::UninstalledExecutionState(state));
        }
        match (state, &termination) {
            (TaskState::Finished, None) => {
                if !output.responsibility_complete() {
                    return Err(TaskStatusError::FinishedWithoutOutputCompletion);
                }
            }
            (TaskState::Canceling | TaskState::Canceled, Some(TerminationDetail::Canceled(_)))
            | (TaskState::Aborting | TaskState::Aborted, Some(TerminationDetail::Aborted(_)))
            | (TaskState::Failing | TaskState::Failed, Some(TerminationDetail::Failed(_))) => {}
            (
                TaskState::Canceling
                | TaskState::Canceled
                | TaskState::Aborting
                | TaskState::Aborted
                | TaskState::Failing
                | TaskState::Failed,
                None,
            ) => return Err(TaskStatusError::MissingTerminationDetail(state)),
            (TaskState::Planned | TaskState::Running, Some(_)) | (TaskState::Finished, Some(_)) => {
                return Err(TaskStatusError::UnexpectedTerminationDetail(state));
            }
            (_, Some(detail)) => {
                return Err(TaskStatusError::TerminationDetailMismatch {
                    state,
                    detail: detail.clone(),
                });
            }
            (TaskState::Planned | TaskState::Running, None) => {}
        }
        Ok(Self {
            identity,
            version,
            state,
            installed,
            termination,
            dynamic_filters: None,
            output,
            resources: TaskResourceFacts::empty(),
            split_progress: Default::default(),
            writer: None,
            execution_counters: None,
            diagnostics: None,
        })
    }

    pub fn with_dynamic_filters(mut self, value: DynamicFilterAdvertisement) -> Self {
        self.dynamic_filters = Some(value);
        self
    }

    pub const fn with_installed(mut self) -> Self {
        self.installed = true;
        self
    }

    pub fn with_split_progress(mut self, progress: SplitProgressSnapshot) -> Self {
        self.split_progress = progress;
        self
    }

    pub fn split_progress(&self) -> &SplitProgressSnapshot {
        &self.split_progress
    }

    pub const fn with_resources(mut self, value: TaskResourceFacts) -> Self {
        self.resources = value;
        self
    }

    pub const fn with_writer(mut self, value: TaskWriterFacts) -> Self {
        self.writer = Some(value);
        self
    }

    /// A running observation, including on a logically terminal status.
    pub const fn with_execution_counters(mut self, value: TaskExecutionCounters) -> Self {
        self.execution_counters = Some(value);
        self
    }

    /// A snapshot without diagnostics leaves the reader's last ones in place.
    pub const fn with_diagnostics(mut self, value: TaskDiagnostics) -> Self {
        self.diagnostics = Some(value);
        self
    }

    pub const fn diagnostics(&self) -> Option<TaskDiagnostics> {
        self.diagnostics
    }

    pub const fn execution_counters(&self) -> Option<TaskExecutionCounters> {
        self.execution_counters
    }

    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    pub const fn version(&self) -> TaskStatusVersion {
        self.version
    }

    pub const fn state(&self) -> TaskState {
        self.state
    }

    pub const fn installed(&self) -> bool {
        self.installed
    }

    pub const fn termination(&self) -> Option<&TerminationDetail> {
        self.termination.as_ref()
    }

    pub const fn dynamic_filters(&self) -> Option<DynamicFilterAdvertisement> {
        self.dynamic_filters
    }

    pub const fn output(&self) -> TaskOutputFacts {
        self.output
    }

    pub const fn resources(&self) -> TaskResourceFacts {
        self.resources
    }

    pub const fn writer(&self) -> Option<TaskWriterFacts> {
        self.writer
    }

    pub const fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }

    /// Whether this terminal snapshot is compatible with query success.
    pub fn is_success_compatible_terminal(&self) -> bool {
        match self.state {
            TaskState::Finished => true,
            TaskState::Canceled => self
                .termination
                .as_ref()
                .is_some_and(TerminationDetail::is_success_compatible),
            _ => false,
        }
    }
}

/// The place of an operator in the pipelines its Task really ran. The final
/// info and a live read number it alike.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct OperatorPosition {
    pub pipeline_id: u64,
    /// Zero-based index of the operator factory in its pipeline.
    pub operator_id: u32,
}

/// Thread CPU and elapsed time of one kind of operator call.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OperatorTime {
    pub cpu: Duration,
    pub wall: Duration,
}

impl OperatorTime {
    fn plus(self, other: Self) -> Self {
        Self {
            cpu: self.cpu.saturating_add(other.cpu),
            wall: self.wall.saturating_add(other.wall),
        }
    }
}

/// Sums over every instance of one operator.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OperatorTimes {
    pub add_input: OperatorTime,
    pub get_output: OperatorTime,
    pub finish: OperatorTime,
    pub blocked: Duration,
}

impl OperatorTimes {
    /// Execution time, without the time the operator was blocked.
    pub fn execution(self) -> OperatorTime {
        self.add_input.plus(self.get_output).plus(self.finish)
    }

    pub fn plus(self, other: Self) -> Self {
        Self {
            add_input: self.add_input.plus(other.add_input),
            get_output: self.get_output.plus(other.get_output),
            finish: self.finish.plus(other.finish),
            blocked: self.blocked.saturating_add(other.blocked),
        }
    }
}

/// One named counter an operator's own profile subtree carried.
///
/// The name is an engine constant, never anything a statement supplied, so
/// this is a bounded diagnostic value rather than redacted content. The value
/// is signed because the profile model's counters are.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperatorCounter {
    name: SafeDetail,
    value: i64,
}

impl OperatorCounter {
    pub const fn new(name: SafeDetail, value: i64) -> Self {
        Self { name, value }
    }

    pub const fn name(&self) -> &SafeDetail {
        &self.name
    }

    pub const fn value(&self) -> i64 {
        self.value
    }
}

/// Largest number of named counters one operator entry may carry.
///
/// The projected row, time and memory observations are separate fields and do not
/// count against this. The bound exists because a profile subtree's counter
/// set is open: an operator that grows a new counter must not be able to grow
/// this channel without a decision.
pub const OPERATOR_COUNTER_BUDGET: usize = 64;

/// The distribution of accepted rows over observed operator instances.
/// An absent value means no lane profile was collected. A source has no
/// input slot even when its generic push counter exists and is zero.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LaneInputStats {
    NotApplicable,
    Incomplete,
    Complete {
        instances: u64,
        nonempty: u64,
        sum: u128,
        sum_squares: u128,
    },
}

impl LaneInputStats {
    pub fn single(rows: u64) -> Self {
        let sum = u128::from(rows);
        Self::Complete {
            instances: 1,
            nonempty: u64::from(rows != 0),
            sum,
            // Both operands were widened from u64.
            sum_squares: sum * sum,
        }
    }

    /// The same reduction applies within a Task and across Tasks. Loss of
    /// diagnostic precision never changes the original execution outcome.
    pub fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::NotApplicable, Self::NotApplicable) => Self::NotApplicable,
            (
                Self::Complete {
                    instances,
                    nonempty,
                    sum,
                    sum_squares,
                },
                Self::Complete {
                    instances: n,
                    nonempty: active,
                    sum: rows,
                    sum_squares: squares,
                },
            ) => match (
                instances.checked_add(n),
                nonempty.checked_add(active),
                sum.checked_add(rows),
                sum_squares.checked_add(squares),
            ) {
                (Some(instances), Some(nonempty), Some(sum), Some(sum_squares)) => Self::Complete {
                    instances,
                    nonempty,
                    sum,
                    sum_squares,
                },
                _ => Self::Incomplete,
            },
            _ => Self::Incomplete,
        }
    }
}

/// Bounded operator statistics of one final task info entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperatorStats {
    plan_node_id: i32,
    operator: SafeDetail,
    position: Option<OperatorPosition>,
    /// Ends a pipeline that hands its rows to another pipeline of its Task.
    local_handoff: bool,
    input_bytes: Option<u64>,
    output_bytes: Option<u64>,
    instances: Option<u64>,
    times: Option<OperatorTimes>,
    lane_inputs: Option<LaneInputStats>,
    input_rows: Option<u64>,
    output_rows: Option<u64>,
    peak_memory_bytes: Option<u64>,
    /// Every other counter this operator's own profile subtree carried, up to
    /// `OPERATOR_COUNTER_BUDGET`.
    ///
    /// Carried rather than dropped because an operator's diagnostic counters
    /// are the operator's only statement about what it did beyond rows and
    /// time: a connector page source opened, a conjunct applied, a row group
    /// pruned. Dropping them made every reader of those names find nothing and
    /// report zero, which reads as "it did not happen".
    counters: Vec<OperatorCounter>,
    /// Set when the subtree carried more than the budget allows.
    ///
    /// Explicit for the same reason the operator-entry truncation is: a
    /// counter that did not fit and a counter that stayed at zero must not read
    /// the same way.
    counters_truncated: bool,
}

impl OperatorStats {
    pub const fn new(plan_node_id: i32, operator: SafeDetail) -> Self {
        Self {
            plan_node_id,
            operator,
            position: None,
            local_handoff: false,
            input_bytes: None,
            output_bytes: None,
            instances: None,
            times: None,
            lane_inputs: None,
            input_rows: None,
            output_rows: None,
            peak_memory_bytes: None,
            counters: Vec::new(),
            counters_truncated: false,
        }
    }

    pub const fn with_position(mut self, position: OperatorPosition) -> Self {
        self.position = Some(position);
        self
    }

    pub const fn position(&self) -> Option<OperatorPosition> {
        self.position
    }

    pub const fn with_local_handoff(mut self, value: bool) -> Self {
        self.local_handoff = value;
        self
    }

    /// Whether the output only reaches another pipeline of the same Task. It
    /// is then not yet the output of the plan node.
    pub const fn local_handoff(&self) -> bool {
        self.local_handoff
    }

    pub const fn with_input_bytes(mut self, value: u64) -> Self {
        self.input_bytes = Some(value);
        self
    }

    pub const fn input_bytes(&self) -> Option<u64> {
        self.input_bytes
    }

    pub const fn with_output_bytes(mut self, value: u64) -> Self {
        self.output_bytes = Some(value);
        self
    }

    pub const fn output_bytes(&self) -> Option<u64> {
        self.output_bytes
    }

    /// Drivers that ran this operator, never the configured parallelism.
    pub const fn with_instances(mut self, value: u64) -> Self {
        self.instances = Some(value);
        self
    }

    pub const fn instances(&self) -> Option<u64> {
        self.instances
    }

    pub const fn with_times(mut self, value: OperatorTimes) -> Self {
        self.times = Some(value);
        self
    }

    pub const fn times(&self) -> Option<OperatorTimes> {
        self.times
    }

    pub const fn with_lane_inputs(mut self, inputs: LaneInputStats) -> Self {
        self.lane_inputs = Some(inputs);
        self
    }

    pub const fn lane_inputs(&self) -> Option<LaneInputStats> {
        self.lane_inputs
    }

    /// Records the operator's remaining named counters, truncating at the
    /// budget and saying so.
    pub fn with_counters(mut self, mut counters: Vec<OperatorCounter>) -> Self {
        self.counters_truncated = counters.len() > OPERATOR_COUNTER_BUDGET;
        counters.truncate(OPERATOR_COUNTER_BUDGET);
        self.counters = if counters.capacity() > OPERATOR_COUNTER_BUDGET {
            counters.into_boxed_slice().into_vec()
        } else {
            counters
        };
        self
    }

    pub const fn with_rows(mut self, input: u64, output: u64) -> Self {
        self.input_rows = Some(input);
        self.output_rows = Some(output);
        self
    }

    /// Records only the rows that entered the operator.
    ///
    /// The two row counts are separate options because a profile can carry one
    /// counter and not the other. Forcing a producer through `with_rows` would
    /// make it invent the missing half as zero, which claims the operator
    /// observed no rows rather than that it reported none.
    pub const fn with_input_rows(mut self, input: u64) -> Self {
        self.input_rows = Some(input);
        self
    }

    /// Records only the rows that left the operator.
    pub const fn with_output_rows(mut self, output: u64) -> Self {
        self.output_rows = Some(output);
        self
    }

    pub const fn plan_node_id(&self) -> i32 {
        self.plan_node_id
    }

    pub const fn operator(&self) -> &SafeDetail {
        &self.operator
    }

    pub const fn input_rows(&self) -> Option<u64> {
        self.input_rows
    }

    pub const fn output_rows(&self) -> Option<u64> {
        self.output_rows
    }

    /// Largest reported instance peak for this operator within the Task.
    /// A measured zero is distinct from a missing sample.
    pub const fn peak_memory_bytes(&self) -> Option<u64> {
        self.peak_memory_bytes
    }

    pub const fn with_peak_memory_bytes(mut self, value: u64) -> Self {
        self.peak_memory_bytes = Some(value);
        self
    }

    /// Marks the counter set as cut by the producer's own budget.
    ///
    /// Separate from `with_counters` because the decoder carries the
    /// producer's statement across the wire rather than re-deriving it: a set
    /// that arrives exactly at the budget cannot be told apart from one that
    /// was cut to it.
    pub const fn with_counters_truncated(mut self) -> Self {
        self.counters_truncated = true;
        self
    }

    pub fn counters(&self) -> &[OperatorCounter] {
        &self.counters
    }

    pub const fn counters_truncated(&self) -> bool {
        self.counters_truncated
    }
}

/// The bounded, redacted operator observation frozen at first actual stop.
///
/// It is frozen once and never changes. It carries no result payload, no raw
/// split, no credential, and no commit fragment: those have their own owners
/// and data planes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FinalTaskInfo {
    key: FinalTaskInfoKey,
    operator_stats: Vec<OperatorStats>,
    operator_stats_truncated: bool,
}

impl FinalTaskInfo {
    pub const fn new(
        key: FinalTaskInfoKey,
        operator_stats: Vec<OperatorStats>,
        operator_stats_truncated: bool,
    ) -> Self {
        Self {
            key,
            operator_stats,
            operator_stats_truncated,
        }
    }

    pub const fn key(&self) -> FinalTaskInfoKey {
        self.key
    }

    pub fn operator_stats(&self) -> &[OperatorStats] {
        &self.operator_stats
    }

    /// Whether operator statistics were dropped to stay inside the bound.
    ///
    /// Truncation is reported explicitly rather than silently, so a missing
    /// operator is never mistaken for an operator that did no work.
    pub const fn operator_stats_truncated(&self) -> bool {
        self.operator_stats_truncated
    }
}

/// One driver that has not finished. A finished one lives on in the totals.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DriverStats {
    pub pipeline_id: u64,
    pub started_at: Option<UnixMillis>,
    pub cpu: Duration,
    /// Time on execution threads plus the wait for the current page.
    pub scheduled: Duration,
    pub blocked: Duration,
    pub operators: Vec<OperatorStats>,
}

/// One current observation of a Task for a person looking at it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskInfo {
    pub status: TaskStatus,
    /// Finished drivers and the registered ones, added up.
    pub operators: Vec<OperatorStats>,
    pub drivers: Vec<DriverStats>,
}

/// Why a worker did not return the details of a Task.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskInfoUnavailable {
    /// The worker never had the Task, or no longer keeps its details.
    NotFound,
    /// The Task may exist, but this read could not be answered.
    NotReadable,
    ReplyCapacityExceeded,
}

#[cfg(test)]
mod tests {
    use super::{
        OPERATOR_COUNTER_BUDGET, OperatorCounter, OperatorStats, SAFE_DETAIL_MAX_BYTES, SafeDetail,
        SafeFieldPath, TaskOutputFacts, TaskState, TaskStatus, TaskStatusError, TaskStatusVersion,
    };
    use crate::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use crate::{
        TaskFailure, TaskFailureCategory, TaskFailurePhase, TaskIdentity, TerminationDetail,
    };

    fn identity() -> TaskIdentity {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).expect("attempt"))
                .expect("query execution"),
            StageId::new(2).expect("stage"),
            TaskId::new(3).expect("task"),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }

    #[test]
    fn task_state_families_remain_distinct() {
        assert!(TaskState::Finished.is_terminal());
        assert!(TaskState::Failed.is_failure());
        assert!(TaskState::Canceled.is_cancellation());
        assert!(TaskState::Aborted.is_abort());
        assert!(!TaskState::Running.is_terminal());
    }

    #[test]
    fn installation_history_is_explicit_and_running_requires_it() {
        let task = identity();
        let first = TaskStatus::created(task);
        assert!(!first.installed());
        let installed = TaskStatus::try_new_with_installed(
            task,
            first.version().next().unwrap(),
            TaskState::Planned,
            None,
            TaskOutputFacts::default(),
            true,
        )
        .unwrap();
        assert!(installed.installed());
        assert!(matches!(
            TaskStatus::try_new_with_installed(
                task,
                installed.version().next().unwrap(),
                TaskState::Running,
                None,
                TaskOutputFacts::default(),
                false,
            ),
            Err(TaskStatusError::UninstalledExecutionState(
                TaskState::Running
            ))
        ));
    }

    #[test]
    fn preparation_failure_cannot_claim_installation_history() {
        for state in [TaskState::Failing, TaskState::Failed] {
            let failure = Some(TerminationDetail::Failed(TaskFailure::new_in_phase(
                crate::failure::FailureFact::new(
                    crate::failure::FailureClass::Invariant,
                    crate::failure::FailureReason::new(
                        std::num::NonZeroU16::new(u16::MAX).unwrap(),
                        std::num::NonZeroU16::new(3).unwrap(),
                    ),
                ),
                SafeDetail::truncating("preparation failed"),
                TaskFailurePhase::Preparation,
            )));
            assert!(
                TaskStatus::try_new_with_installed(
                    identity(),
                    TaskStatusVersion::FIRST,
                    state,
                    failure.clone(),
                    TaskOutputFacts::default(),
                    false
                )
                .is_ok()
            );
            assert_eq!(
                TaskStatus::try_new_with_installed(
                    identity(),
                    TaskStatusVersion::FIRST,
                    state,
                    failure,
                    TaskOutputFacts::default(),
                    true
                ),
                Err(TaskStatusError::InstalledPreparationFailure)
            );
        }
    }

    #[test]
    fn unsupported_category_has_stable_text_and_keeps_preparation_phase() {
        assert_eq!(TaskFailureCategory::Unsupported.as_str(), "UNSUPPORTED");
        assert_eq!(TaskFailureCategory::Unsupported.to_string(), "UNSUPPORTED");
        let fact = crate::failure::FailureFact::new(
            crate::failure::FailureClass::Unsupported,
            crate::failure::FailureReason::new(
                crate::failure::domain::LOCAL_COMPILER,
                std::num::NonZeroU16::new(1).unwrap(),
            ),
        );
        let failure = TaskFailure::new_in_phase(
            fact,
            SafeDetail::truncating("FULL OUTER hash join"),
            TaskFailurePhase::Preparation,
        );
        assert_eq!(failure.fact(), fact);
        assert_eq!(failure.category(), TaskFailureCategory::Unsupported);
        assert_eq!(failure.phase(), TaskFailurePhase::Preparation);
    }

    #[test]
    fn task_failure_phase_has_stable_client_text() {
        assert_eq!(TaskFailurePhase::Preparation.as_str(), "PREPARATION");
        assert_eq!(TaskFailurePhase::Execution.as_str(), "EXECUTION");
        assert_eq!(TaskFailurePhase::Preparation.to_string(), "PREPARATION");
        assert_eq!(TaskFailurePhase::Execution.to_string(), "EXECUTION");
    }

    #[test]
    fn safe_text_is_bounded() {
        assert!(SafeDetail::new("x".repeat(SAFE_DETAIL_MAX_BYTES)).is_ok());
        assert!(SafeDetail::new("x".repeat(SAFE_DETAIL_MAX_BYTES + 1)).is_err());
        let bounded = SafeDetail::truncating_display(format_args!("prefix:{}", "界".repeat(1000)));
        assert!(bounded.as_str().len() <= SAFE_DETAIL_MAX_BYTES);
        assert!(bounded.as_str().starts_with("prefix:"));
        assert_eq!(SafeDetail::truncating_display(17).as_str(), "17");
        assert!(SafeFieldPath::new("field").is_ok());
    }

    #[test]
    fn short_safe_detail_does_not_retain_an_oversized_string_allocation() {
        let mut value = String::with_capacity(100_000);
        value.push_str("bounded detail");
        assert!(value.capacity() > SAFE_DETAIL_MAX_BYTES);

        let detail = SafeDetail::new(value).unwrap();

        assert_eq!(detail.as_str(), "bounded detail");
        assert!(detail.0.capacity() <= SAFE_DETAIL_MAX_BYTES);
    }

    #[test]
    fn bounded_operator_counters_compact_backing_and_preserve_truncation() {
        for count in [1, OPERATOR_COUNTER_BUDGET, OPERATOR_COUNTER_BUDGET + 1] {
            let mut counters = Vec::with_capacity(100_000);
            counters.extend(
                (0..count).map(|index| {
                    OperatorCounter::new(SafeDetail::new("rows").unwrap(), index as i64)
                }),
            );
            assert!(counters.capacity() > OPERATOR_COUNTER_BUDGET);

            let statistics = OperatorStats::new(7, SafeDetail::new("scan").unwrap())
                .with_peak_memory_bytes(u64::MAX)
                .with_counters(counters);
            assert_eq!(statistics.peak_memory_bytes(), Some(u64::MAX));

            assert_eq!(
                statistics.counters().len(),
                count.min(OPERATOR_COUNTER_BUDGET)
            );
            assert!(statistics.counters.capacity() <= OPERATOR_COUNTER_BUDGET);
            assert_eq!(
                statistics.counters_truncated(),
                count > OPERATOR_COUNTER_BUDGET
            );
            for (index, counter) in statistics.counters().iter().enumerate() {
                assert_eq!(counter.name().as_str(), "rows");
                assert_eq!(counter.value(), index as i64);
            }
        }
    }

    #[test]
    fn finished_requires_completed_output_responsibility() {
        assert_eq!(
            TaskStatus::try_new(
                identity(),
                TaskStatusVersion::new(2).expect("version"),
                TaskState::Finished,
                None,
                TaskOutputFacts::new(false),
            ),
            Err(TaskStatusError::FinishedWithoutOutputCompletion)
        );
        assert!(
            TaskStatus::try_new(
                identity(),
                TaskStatusVersion::new(2).expect("version"),
                TaskState::Finished,
                None,
                TaskOutputFacts::new(true),
            )
            .is_ok()
        );
    }
}
