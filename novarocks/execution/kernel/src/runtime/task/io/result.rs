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

/// Encodes a Root's rows on the driver that produced them. One Root Sink owns
/// one writer. The host behind it keeps the published segments for readers.
pub trait RootResultWriter: Send {
    /// The executor admitted the driver and runs it. A writer that stops
    /// without this belonged to a preparation that was rolled back.
    fn start(&mut self);
    /// Whether another batch may be taken. Ask only while no batch is held.
    fn gate(&mut self) -> ExecutionResult<RootInputGate>;
    fn accept(&mut self, input: Chunk) -> ExecutionResult<()>;
    #[cfg(novarocks_dev_controls)]
    fn observe_input(
        &mut self,
        _observation: Arc<dyn crate::runtime::memory_test_control::RootInputObservation>,
    ) {
    }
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
