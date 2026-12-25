use std::sync::Arc;

use crate::exec::chunk::Chunk;
use crate::runtime::observable::Observable;
use novarocks_execution_types::TaskIdentity;

use crate::runtime::task::ExecutionResult;

/// Exact root facts are mandatory before opening a bounded producer. The
/// contract stays separate from carrier/hydration capabilities and contains
/// no runtime writer, Arrow array or transport handle.
#[derive(Clone, Debug)]
pub struct RootResultWriteSpec {
    pub task: TaskIdentity,
    pub contract: Arc<novarocks_result_types::RootOutputContract>,
}

/// Bounded metadata about a producer's failure. The original source belongs
/// to its actual Task owner; retaining this value grants no execution or
/// source-retention capability and cannot manufacture an originating failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootFailureObservation {
    fact: novarocks_execution_types::failure::FailureFact,
    detail: novarocks_execution_types::status::SafeDetail,
}
impl RootFailureObservation {
    pub fn new(
        fact: novarocks_execution_types::failure::FailureFact,
        detail: novarocks_execution_types::status::SafeDetail,
    ) -> Self {
        // SafeDetail bounds text length, but a caller-supplied String may
        // retain a much larger backing. A retained root record owns only its
        // bounded text, independently of that caller's original allocation.
        let detail = novarocks_execution_types::status::SafeDetail::truncating(detail.as_str());
        Self { fact, detail }
    }
    /// Freeze outside host/ingress locks: projecting a domain source is the
    /// originating owner's operation, never a retained metadata getter's job.
    pub fn from_failure(cause: &crate::runtime::task::ExecutionFailure) -> Self {
        use novarocks_execution_types::failure::FailureProjection;
        let fact = cause.failure_fact();
        Self::new(fact, cause.safe_detail_for_fact(fact))
    }
    pub const fn fact(&self) -> novarocks_execution_types::failure::FailureFact {
        self.fact
    }
    pub fn detail(&self) -> &novarocks_execution_types::status::SafeDetail {
        &self.detail
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootProducerState {
    Accepting,
    /// No more input is allowed; encoding/publication may still be running.
    Finishing,
    /// End is published, the encoder actually exited, and its exact context
    /// holds every retained result owner. Consumer progress is independent.
    NodeExecutionHeld,
    /// The producer is closed or has formed a failure whose original Task
    /// handoff/publication is still pending. Absence of that receipt is never
    /// normal completion; live drivers wait on their actual Task stop signal.
    AwaitTerminalControl,
    Failed(RootFailureObservation),
}

/// Physical completion of the entire accepted producer job. Logical End,
/// cancellation, and encoder handoff do not establish this fact. An unresolved
/// owner retains its original obligation and cannot subsequently become Exited.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootWorkExitProgress {
    Pending,
    Exited,
    Unresolved,
}

/// Encodes a Root's rows on the driver that produced them. One Root Sink owns
/// one writer. The host behind it keeps the published segments for readers.
pub trait RootResultWriter: Send {
    /// The executor admitted the driver and runs it. A writer that stops
    /// without this belonged to a preparation that was rolled back.
    fn start(&mut self);
    /// Whether another batch may be taken. Ask only while no batch is held.
    fn gate(&mut self) -> ExecutionResult<RootInputGate>;
    fn accept(&mut self, input: Chunk) -> ExecutionResult<()>;
    /// Run one bounded encoding step, or publish End after `finish`.
    fn advance(&mut self) -> ExecutionResult<RootWriterStep>;
    /// No batch will follow. Later steps publish the last segment and End.
    fn finish(&mut self);
    /// Discard what was not published and tell readers that nothing follows.
    /// Published segments stay readable. Calling it again has no effect.
    fn stop(&mut self);
    /// Notified when retained output drains, reads close or the pool recovers.
    fn writable(&self) -> Arc<Observable>;
}

/// A refusal carries the generation of `writable` read before the decision,
/// so a notification that raced the decision ends the wait at once.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootInputGate {
    Open,
    /// Unacknowledged output is at its watermark.
    Full(u64),
    /// The worker pool restricts this Task's new input.
    Restricted(u64),
    /// Reads are closed. The Task's own stop signal follows.
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootWriterStep {
    /// The held batch has more to encode.
    Progress,
    /// The held batch is encoded and released.
    InputDone,
    /// The next segment waits for `writable`, as in `RootInputGate::Full`.
    Full(u64),
    /// End is published.
    Complete,
    Closed,
}
