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

//! Page streams the host polls, and what closing one means.
//!
//! A connector read is a [`ConnectorPageStream`]: the host polls it with its
//! own task context, so a read waiting for I/O parks the host driver instead
//! of a thread. Three small, runtime-neutral pieces make that safe:
//!
//! - [`ConnectorTurn`] lets a provider cooperate at existing work boundaries
//!   when the host's current turn has reached its end.
//! - [`ConnectorSourceOperations`] records every operation a source started
//!   before any work is submitted for it, so that closing the source can
//!   stop them all and observe their actual exit.
//! - [`ConnectorPageStream::close`] consumes the stream, seals its
//!   operations and returns a future that only observes their exit.
//!   Dropping that future, or never polling it, changes no responsibility.
//!
//! No runtime type crosses this interface. The host does poll a stream, and
//! call its methods, inside a Tokio runtime context, so a stream may create
//! timers and use its I/O drivers. Entering that context grants no work or
//! spawn authority: concurrent operations use the connector's admitted
//! operation and I/O entries. A stream never blocks the thread that polls it.

// Design: ADR-0159 (docs/adr/ADR-0159-driver-polled-connector-scan-streams.md)

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Instant;

use futures::Stream;
use futures::future::BoxFuture;

use super::page_source::{
    ConnectorPreparationControl, ConnectorPreparationProgress, PageSourceMetrics, SourcePage,
};
use crate::connector::ConnectorError;
#[cfg(test)]
use crate::connector::ConnectorErrorKind;

/// Settings and result of the first nonempty batch from a physical decoder.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FileReaderFirstBatch {
    pub max_read_rows: usize,
    pub max_read_bytes: u64,
    pub reader_batch_rows: usize,
    pub decoded_rows: usize,
}

/// A connector read the host polls for pages.
///
/// `Poll::Pending` means the stream registered the context's waker and will
/// wake it when it can make progress: it is never end of stream, and neither
/// is an empty page. `Ready(None)` means no more pages; background work may
/// still be ending, which [`Self::close`] observes. After an error the host
/// polls the stream no more.
pub trait ConnectorPageStream: Stream<Item = Result<SourcePage, ConnectorError>> + Send {
    fn metrics(&self) -> PageSourceMetrics;

    fn first_file_batch(&self) -> Option<FileReaderFirstBatch> {
        None
    }

    fn memory_usage_bytes(&self) -> u64;

    /// Advances future units of this stream within the supplied speculative
    /// capacity, without moving its current decode cursor or waiting. A
    /// stream without successor preparation returns `Deferred`.
    fn advance_successor_preparation(
        self: Pin<&mut Self>,
        _remaining_input_bytes: u64,
        _remaining_candidates: usize,
    ) -> Result<ConnectorPreparationProgress, ConnectorError> {
        Ok(ConnectorPreparationProgress::Deferred)
    }

    fn successor_preparation_input_bytes(&self) -> u64 {
        0
    }

    fn successor_preparation_candidate_count(&self) -> usize {
        0
    }

    /// Independent control over speculative successors only. It never stops
    /// the stream's own demand reads.
    fn successor_preparation_control(&self) -> Option<Arc<dyn ConnectorPreparationControl>> {
        None
    }

    /// Ends delivery, seals the source's operations and asks each one to
    /// stop, all before returning. The returned future resolves once every
    /// operation the source started has exited, with the first real error;
    /// it observes only, so dropping it does not stop or leak anything.
    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>>;
}

/// A page stream owned by the one host driver that polls it.
pub type OwnedConnectorPageStream = Pin<Box<dyn ConnectorPageStream>>;

/// Cooperative CPU budget for the work one host scheduling turn does inside
/// its streams.
///
/// The host refills the budget once per turn and hands the same budget to
/// every stream and nested stream it polls in that turn. A provider calls
/// [`Self::consume`] at its natural units of CPU work (a decoded batch, a
/// merged key run, a skipped empty batch). While the turn has budget the
/// call resolves at once. When the budget runs out it wakes the task and
/// returns `Pending` once, which ends the host's turn; the provider resumes
/// after the host polls it again in a later, refilled turn.
///
/// This is a cooperation point, not preemption: work between two
/// consumptions runs to completion.
#[derive(Clone, Default)]
pub struct ConnectorPollBudget {
    inner: Arc<PollBudgetInner>,
}

#[derive(Default)]
struct PollBudgetInner {
    remaining: AtomicU64,
    exhaustions: AtomicU64,
}

impl ConnectorPollBudget {
    pub fn new() -> Self {
        Self::default()
    }

    /// Host: sets the budget of a new scheduling turn.
    pub fn refill(&self, units: u64) {
        self.inner.remaining.store(units, Ordering::Release);
    }

    /// Units left in the current turn.
    pub fn remaining(&self) -> u64 {
        self.inner.remaining.load(Ordering::Acquire)
    }

    /// How many times a stream ran out of budget and yielded, so a host can
    /// tell a CPU yield from waiting for I/O.
    pub fn exhaustions(&self) -> u64 {
        self.inner.exhaustions.load(Ordering::Acquire)
    }

    /// Provider: spends `units` of CPU work; see [`ConnectorPollBudget`].
    pub fn consume(&self, units: u64) -> BudgetConsume {
        BudgetConsume {
            budget: self.clone(),
            units,
            yielded: false,
        }
    }

    pub fn try_take(&self, units: u64) -> bool {
        self.inner
            .remaining
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(units)
            })
            .is_ok()
    }
}

impl fmt::Debug for ConnectorPollBudget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorPollBudget")
            .field("remaining", &self.remaining())
            .field("exhaustions", &self.exhaustions())
            .finish()
    }
}

/// Future returned by [`ConnectorPollBudget::consume`].
#[must_use = "budget is only spent when the consumption is awaited"]
pub struct BudgetConsume {
    budget: ConnectorPollBudget,
    units: u64,
    yielded: bool,
}

impl Future for BudgetConsume {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            // Resumed in a later turn: charge that turn for the work that
            // is about to run, without yielding a second time.
            let units = self.units;
            let _ = self.budget.inner.remaining.fetch_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |remaining| Some(remaining.saturating_sub(units)),
            );
            return Poll::Ready(());
        }
        if self.budget.try_take(self.units) {
            return Poll::Ready(());
        }
        self.budget.inner.remaining.store(0, Ordering::Release);
        self.budget.inner.exhaustions.fetch_add(1, Ordering::AcqRel);
        self.yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Host-owned time limit and cooperation counter for one driver's streams.
struct ConnectorTurnState {
    epoch: Instant,
    turn_end_nanos: AtomicU64,
    yields: AtomicU64,
}

impl ConnectorTurnState {
    fn elapsed_nanos(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.epoch).as_nanos()).unwrap_or(u64::MAX)
    }

    fn elapsed(&self) -> bool {
        self.elapsed_nanos(Instant::now()) >= self.turn_end_nanos.load(Ordering::Acquire)
    }
}

/// The host's unique authority to start a turn for a set of connector streams.
pub struct ConnectorTurnControl(Arc<ConnectorTurnState>);

impl ConnectorTurnControl {
    pub fn new() -> (Self, ConnectorTurn) {
        let state = Arc::new(ConnectorTurnState {
            epoch: Instant::now(),
            turn_end_nanos: AtomicU64::new(u64::MAX),
            yields: AtomicU64::new(0),
        });
        (Self(Arc::clone(&state)), ConnectorTurn(state))
    }

    /// Freeze the host's end time before polling any stream in this turn.
    pub fn begin(&mut self, turn_end: Instant) {
        self.0
            .turn_end_nanos
            .store(self.0.elapsed_nanos(turn_end), Ordering::Release);
    }

    pub fn observation(&self) -> ConnectorTurnObservation {
        ConnectorTurnObservation(Arc::clone(&self.0))
    }
}

/// Host-side observation used to distinguish a CPU yield from an I/O wait.
#[derive(Clone)]
pub struct ConnectorTurnObservation(Arc<ConnectorTurnState>);

impl ConnectorTurnObservation {
    pub fn yields(&self) -> u64 {
        self.0.yields.load(Ordering::Acquire)
    }
}

/// Provider authority to cooperate at an existing work boundary.
#[derive(Clone)]
pub struct ConnectorTurn(Arc<ConnectorTurnState>);

impl ConnectorTurn {
    pub fn cooperate(&self) -> Cooperate {
        Cooperate {
            turn: self.clone(),
            phase: CooperationPhase::Check,
        }
    }
}

impl fmt::Debug for ConnectorTurn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorTurn")
            .finish_non_exhaustive()
    }
}

enum CooperationPhase {
    Check,
    YieldOnPoll,
    Ready,
}

/// One cooperation point. It self-wakes and returns Pending at most once.
#[must_use = "cooperation takes effect when the returned future is polled"]
pub struct Cooperate {
    turn: ConnectorTurn,
    phase: CooperationPhase,
}

impl Cooperate {
    /// Adapt this same point to a file reader's optional wait. A running turn
    /// needs no boxed future. A chosen yield is charged only when polled.
    pub fn into_optional_wait(mut self) -> Option<BoxFuture<'static, ()>> {
        if matches!(self.phase, CooperationPhase::Check) && self.turn.0.elapsed() {
            self.phase = CooperationPhase::YieldOnPoll;
            return Some(Box::pin(self));
        }
        None
    }
}

impl Future for Cooperate {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let should_yield = match std::mem::replace(&mut self.phase, CooperationPhase::Ready) {
            CooperationPhase::Check => self.turn.0.elapsed(),
            CooperationPhase::YieldOnPoll => true,
            CooperationPhase::Ready => false,
        };
        if should_yield {
            self.turn.0.yields.fetch_add(1, Ordering::AcqRel);
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
}

#[path = "source_operations.rs"]
mod source_operations;
#[cfg(test)]
use source_operations::StopRequest;
pub use source_operations::{
    ConnectorOperationExit, ConnectorOperationTicket, ConnectorSourceExit,
    ConnectorSourceExitProof, ConnectorSourceFailure, ConnectorSourceFailureEvent,
    ConnectorSourceFailureReceiver, ConnectorSourceOperations, ConnectorWorkDelivery,
    ConnectorWorkObservation,
};

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use super::*;

    #[derive(Default)]
    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn poll_once<F: Future + Unpin>(future: &mut F, wakes: &Arc<CountingWaker>) -> Poll<F::Output> {
        let waker = Waker::from(Arc::clone(wakes));
        let mut context = Context::from_waker(&waker);
        Pin::new(future).poll(&mut context)
    }

    #[test]
    fn budget_yields_once_when_the_turn_runs_out_and_resumes_next_turn() {
        let budget = ConnectorPollBudget::new();
        budget.refill(3);
        let wakes = Arc::new(CountingWaker::default());

        let mut first = budget.consume(2);
        assert!(poll_once(&mut first, &wakes).is_ready());
        assert_eq!(budget.remaining(), 1);

        let mut second = budget.consume(2);
        assert!(
            poll_once(&mut second, &wakes).is_pending(),
            "a turn that ran out ends"
        );
        assert_eq!(
            wakes.0.load(Ordering::Acquire),
            1,
            "the yield wakes its own task"
        );
        assert_eq!(budget.remaining(), 0);
        assert_eq!(budget.exhaustions(), 1);
        assert!(
            poll_once(&mut budget.consume(1), &wakes).is_pending(),
            "nothing else runs in the exhausted turn"
        );

        budget.refill(10);
        assert!(
            poll_once(&mut second, &wakes).is_ready(),
            "the next turn resumes the yielded work"
        );
        assert_eq!(budget.remaining(), 8, "and pays for it");
    }

    #[test]
    fn a_sealed_source_stops_its_operations_refuses_new_ones_and_exits_when_they_end() {
        let operations = ConnectorSourceOperations::for_test();
        let mut failures = operations.claim_failure_receiver().unwrap();
        let stopped = Arc::new(AtomicUsize::new(0));
        let stop = {
            let stopped = Arc::clone(&stopped);
            Arc::new(move || {
                stopped.fetch_add(1, Ordering::AcqRel);
            }) as StopRequest
        };
        let first = operations.admit(Arc::clone(&stop)).expect("admitted");
        let second = operations.admit(stop).expect("admitted");
        let wakes = Arc::new(CountingWaker::default());
        let mut exit = operations.exited();
        assert!(
            poll_once(&mut exit, &wakes).is_pending(),
            "an open source has not exited"
        );

        operations.seal();
        operations.seal();
        assert_eq!(
            stopped.load(Ordering::Acquire),
            2,
            "sealing stops each operation once"
        );
        assert!(operations.admit(Arc::new(|| {})).is_err());
        assert!(poll_once(&mut exit, &wakes).is_pending());

        first.end(ConnectorOperationExit::WorkFailed(ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "object store went away",
        )));
        assert!(poll_once(&mut exit, &wakes).is_pending());
        drop(second);
        assert_eq!(
            wakes.0.load(Ordering::Acquire),
            1,
            "the last exit wakes the observer"
        );
        let Poll::Ready(result) = poll_once(&mut exit, &wakes) else {
            panic!("every operation ended");
        };
        assert_eq!(result, ConnectorSourceExitProof::Exited);
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        let Poll::Ready(Some(ConnectorSourceFailureEvent::Required(error))) =
            failures.poll_event(&mut cx)
        else {
            panic!("the actual work author supplies the original failure once");
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
        assert!(matches!(failures.poll_event(&mut cx), Poll::Ready(None)));
        let Poll::Ready(again) = poll_once(&mut operations.exited(), &wakes) else {
            panic!("exit is observable again");
        };
        assert_eq!(again, ConnectorSourceExitProof::Exited);
    }

    #[test]
    fn sealing_a_source_seals_its_child_and_exits_only_after_the_child_did() {
        let parent = ConnectorSourceOperations::for_test();
        let mut failures = parent.claim_failure_receiver().unwrap();
        let child = parent.child().expect("child admitted");
        assert_eq!(parent.live_operations(), 1, "the child is one operation");
        let stopped = Arc::new(AtomicUsize::new(0));
        let leaf = child
            .admit({
                let stopped = Arc::clone(&stopped);
                Arc::new(move || {
                    stopped.fetch_add(1, Ordering::AcqRel);
                })
            })
            .expect("leaf admitted");

        parent.seal();
        assert!(child.is_sealed(), "the parent's seal reaches the child");
        assert_eq!(stopped.load(Ordering::Acquire), 1);
        assert!(child.admit(Arc::new(|| {})).is_err());
        assert!(!parent.is_exited(), "the child's leaf still runs");

        leaf.end(ConnectorOperationExit::WorkFailed(ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "leaf exit failed",
        )));
        assert!(child.is_exited());
        assert!(parent.is_exited(), "the child's exit ended its operation");
        let wakes = Arc::new(CountingWaker::default());
        let Poll::Ready(result) = poll_once(&mut parent.exited(), &wakes) else {
            panic!("the parent exited");
        };
        assert_eq!(result, ConnectorSourceExitProof::Exited);
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        let Poll::Ready(Some(ConnectorSourceFailureEvent::Required(error))) =
            failures.poll_event(&mut cx)
        else {
            panic!("the child's actual work cause reaches the parent");
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
    }

    #[test]
    fn a_child_admitted_while_its_parent_seals_ends_with_the_parent() {
        for _ in 0..200 {
            let parent = ConnectorSourceOperations::for_test();
            let child = std::thread::scope(|scope| {
                let admitting = scope.spawn(|| parent.child());
                let sealing = scope.spawn(|| parent.seal());
                sealing.join().expect("sealing thread");
                admitting.join().expect("admitting thread")
            });
            // Whether the child was refused or admitted and then sealed, the
            // parent is exited without waiting for the child to be dropped.
            assert!(parent.is_exited());
            if let Ok(child) = child {
                assert!(child.is_sealed());
            }
        }
    }

    #[test]
    fn closing_a_child_leaves_its_parent_open() {
        let parent = ConnectorSourceOperations::for_test();
        let first = parent.child().expect("first child");
        first.seal();
        assert!(first.is_exited());
        assert_eq!(parent.live_operations(), 0, "an exited child ended");
        assert!(!parent.is_sealed());

        let second = parent.child().expect("the parent still admits");
        drop(second);
        assert_eq!(
            parent.live_operations(),
            0,
            "a child dropped unsealed ends as a clean exit"
        );
        parent.seal();
        assert!(parent.is_exited());
        assert!(parent.child().is_err(), "a sealed parent admits no child");
    }

    #[test]
    fn admission_racing_the_seal_is_either_stopped_or_refused() {
        for _ in 0..200 {
            let operations = ConnectorSourceOperations::for_test();
            let stopped = Arc::new(AtomicUsize::new(0));
            let admitted = std::thread::scope(|scope| {
                let admitting = scope.spawn(|| {
                    let stopped = Arc::clone(&stopped);
                    operations.admit(Arc::new(move || {
                        stopped.fetch_add(1, Ordering::AcqRel);
                    }) as StopRequest)
                });
                let sealing = scope.spawn(|| operations.seal());
                sealing.join().expect("sealing thread");
                admitting.join().expect("admitting thread")
            });
            assert_eq!(
                stopped.load(Ordering::Acquire),
                usize::from(admitted.is_ok()),
                "an admitted operation is stopped by the seal; a refused one never started"
            );
            drop(admitted);
            assert!(operations.is_exited());
        }
    }
}

#[cfg(test)]
mod source_stop_tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;

    fn poll_exit(exit: &mut ConnectorSourceExit) -> Poll<ConnectorSourceExitProof> {
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        Pin::new(exit).poll(&mut cx)
    }
    #[test]
    fn panicking_stop_keeps_sibling_stop_and_actual_exit_responsibilities() {
        for original in [
            None,
            Some(ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                "original operation failed",
            )),
        ] {
            let operations = ConnectorSourceOperations::for_test();
            let mut failures = operations.claim_failure_receiver().unwrap();
            if let Some(error) = &original {
                operations
                    .admit(Arc::new(|| {}))
                    .unwrap()
                    .end(ConnectorOperationExit::WorkFailed(error.clone()));
            }
            let stopped = Arc::new(AtomicUsize::new(0));
            let first = operations
                .admit(Arc::new(|| panic!("source stop failed")))
                .unwrap();
            let counter = stopped.clone();
            let second = operations
                .admit(Arc::new(move || {
                    counter.fetch_add(1, Ordering::AcqRel);
                }))
                .unwrap();
            let mut exit = operations.exited();
            assert!(poll_exit(&mut exit).is_pending());
            let sealed =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| operations.seal()));
            assert!(
                sealed.is_ok(),
                "one failed stop must not skip a sibling stop"
            );
            assert!(operations.is_sealed());
            assert_eq!(stopped.load(Ordering::Acquire), 1);
            assert!(!operations.is_exited());
            assert!(poll_exit(&mut exit).is_pending());
            first.end(ConnectorOperationExit::Exited);
            assert!(poll_exit(&mut exit).is_pending());
            second.end(ConnectorOperationExit::Exited);
            assert_eq!(
                operations.live_operations(),
                0,
                "both actual operations ended; the failed callback still has unknown custody"
            );
            assert_eq!(
                poll_exit(&mut exit),
                Poll::Ready(ConnectorSourceExitProof::Unresolved)
            );
            assert!(!operations.is_exited());
            let mut cx = Context::from_waker(futures::task::noop_waker_ref());
            if let Some(expected) = original {
                let Poll::Ready(Some(ConnectorSourceFailureEvent::Required(actual))) =
                    failures.poll_event(&mut cx)
                else {
                    panic!("the original work failure remains independent");
                };
                assert_eq!(actual, expected);
            }
            let Poll::Ready(Some(ConnectorSourceFailureEvent::CleanupUnresolved(actual))) =
                failures.poll_event(&mut cx)
            else {
                panic!("stop callback panic is cleanup plus unresolved health");
            };
            use novarocks_failure_types::FailureProjection;
            assert_eq!(
                actual.failure_fact(),
                ConnectorSourceFailure::StopCallbackPanicked.failure_fact()
            );
            assert!(matches!(failures.poll_event(&mut cx), Poll::Ready(None)));
            operations.seal();
            assert_eq!(stopped.load(Ordering::Acquire), 1);
            assert_eq!(
                poll_exit(&mut operations.exited()),
                Poll::Ready(ConnectorSourceExitProof::Unresolved)
            );
        }
    }
    #[test]
    fn ending_the_last_ticket_inside_stop_cannot_publish_exit_before_that_stop_returns() {
        let operations = ConnectorSourceOperations::for_test();
        let ticket = Arc::new(Mutex::new(None::<ConnectorOperationTicket>));
        let entered = Arc::new(Barrier::new(2));
        let resume = Arc::new(Barrier::new(2));
        let stop_ticket = ticket.clone();
        let stop_entered = entered.clone();
        let stop_resume = resume.clone();
        *ticket.lock().unwrap() = Some(
            operations
                .admit(Arc::new(move || {
                    stop_ticket
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap()
                        .end(ConnectorOperationExit::Exited);
                    stop_entered.wait();
                    stop_resume.wait();
                }))
                .unwrap(),
        );
        let mut exit = operations.exited();
        assert!(poll_exit(&mut exit).is_pending());
        let (exited_during_stop, poll_during_stop) = std::thread::scope(|scope| {
            let stop = scope.spawn(|| operations.seal());
            entered.wait();
            let observations = (operations.is_exited(), poll_exit(&mut exit));
            // Release and join before asserting, so a failing oracle leaves no
            // blocked thread or ticket behind.
            resume.wait();
            stop.join().unwrap();
            observations
        });
        assert!(
            !exited_during_stop,
            "the stop callback itself still owns work"
        );
        assert!(poll_during_stop.is_pending());
        assert!(operations.is_exited());
        assert_eq!(
            poll_exit(&mut exit),
            Poll::Ready(ConnectorSourceExitProof::Exited)
        );
    }
}
