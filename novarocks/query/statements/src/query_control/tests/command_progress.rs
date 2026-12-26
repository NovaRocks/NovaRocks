// SPDX-License-Identifier: Apache-2.0

//! The shared scanner is deliberately idle throughout command execution.
use super::*;
use crate::{
    api::StatementBackendHealthFailure,
    cancellation::StatementDecision,
    reclaim::{DetachedQuery, QueryReclaimer, RemainingQueryWork},
    session_control::{
        GovernedActionContext, GovernedStatementAction, GovernedStatementResidual,
        ResidualDisposition, StatementActionValue, StatementActionWaiter,
        StatementCommandCompletion, StatementCompletionProjection, StatementProgressCursor,
        StatementProgressSlot,
    },
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use futures::{FutureExt, task::AtomicWaker};
use std::{
    num::NonZeroUsize,
    sync::atomic::{AtomicUsize, Ordering},
    task::Wake,
};
use tokio::time::advance;

#[derive(Default)]
struct Receiver {
    cleanup: Mutex<Vec<RemainingQueryWork>>,
    held: Mutex<Vec<Box<dyn Send>>>,
    unhealthy: Mutex<Vec<Box<dyn Send>>>,
}
impl QueryReclaimer for Receiver {
    fn continue_cleanup(&self, _: DetachedQuery, work: RemainingQueryWork) {
        self.cleanup.lock().unwrap().push(work);
    }
    fn retain(&self, _: DetachedQuery, original: Box<dyn Send>) {
        self.unhealthy.lock().unwrap().push(original);
    }
    fn hold(&self, _: DetachedQuery, original: Box<dyn Send>) {
        self.held.lock().unwrap().push(original);
    }
}

#[derive(Clone, Copy, Default)]
enum Phase {
    #[default]
    Remote,
    Local,
    Done,
    Inventory,
    Panic,
}

#[derive(Default)]
struct Gate {
    phase: Mutex<Phase>,
    polls: AtomicUsize,
    wake: AtomicWaker,
    block: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
impl Gate {
    fn set(&self, phase: Phase) {
        *self.phase.lock().unwrap() = phase;
        self.wake.wake();
    }
}
struct Tail(Arc<Gate>);
impl GovernedStatementResidual for Tail {
    fn local_cleanup_pending(&self) -> bool {
        matches!(*self.0.phase.lock().unwrap(), Phase::Local)
    }
    fn poll_retirement(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResidualDisposition, StatementBackendHealthFailure>> {
        self.0.wake.register(cx.waker());
        self.0.polls.fetch_add(1, Ordering::SeqCst);
        let block = self.0.block.lock().unwrap().take();
        if let Some(block) = block {
            block();
        }
        let phase = *self.0.phase.lock().unwrap();
        match phase {
            Phase::Local | Phase::Remote => Poll::Pending,
            Phase::Done => Poll::Ready(Ok(ResidualDisposition::Retired)),
            Phase::Inventory => Poll::Ready(Ok(ResidualDisposition::Retained)),
            Phase::Panic => panic!("original residual failed"),
        }
    }
}
struct Action(Arc<Gate>);
impl GovernedStatementAction for Action {
    fn poll_action(
        &mut self,
        _: &mut GovernedActionContext<'_>,
        _: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        Poll::Ready(Ok(StatementActionValue::Ok(
            StatementCommandCompletion::new(3),
        )))
    }
    fn handoff_residual_in(
        &mut self,
        target: &mut Option<Box<dyn GovernedStatementResidual>>,
    ) -> Result<(), StatementBackendHealthFailure> {
        *target = Some(Box::new(Tail(self.0.clone())));
        Ok(())
    }
}

struct Command {
    slot: Arc<StatementProgressSlot>,
    receiver: Arc<Receiver>,
    service: QueryControlService,
    workload: WorkloadControl,
    decision: Arc<StatementDecision>,
    waiter: StatementActionWaiter,
    returned: Option<crate::cancellation::CommandReturn>,
}
impl Command {
    fn new(action: impl GovernedStatementAction) -> Self {
        let control = Arc::new(QueryApplicationControl::default());
        let service = QueryControlService::new(control.clone());
        let (workload, _) = local_workload();
        let receiver = Arc::new(Receiver::default());
        let service = service.with_reclaimer(receiver.clone());
        let slot = StatementProgressSlot::empty();
        slot.install(service.clone()).unwrap();
        let mut owner = Some(
            original_local_statement(&control, &service, &workload, 1)
                .now_or_never()
                .expect("the only command obtains the available result window"),
        );
        let decision = owner.as_ref().unwrap().decision().clone();
        let returned = Some(decision.start_command());
        let mut waiter = None;
        let mut action = Some(Box::new(action) as Box<dyn GovernedStatementAction>);
        service
            .publish_statement_action_in(
                &mut owner,
                &mut action,
                StatementCompletionProjection::new(
                    crate::session::StatementOutputShape::Rows,
                    novarocks_result_types::ClientPresentationFamily::TrinoJson(Default::default()),
                ),
                &mut waiter,
            )
            .unwrap()
            .finish()
            .unwrap();
        assert!(control.next_statement_action(None).is_none());
        assert!(slot.has_sources());
        Self {
            slot,
            receiver,
            service,
            workload,
            decision,
            waiter: waiter.unwrap(),
            returned,
        }
    }

    async fn deliver(&mut self) {
        self.finish_protocol(false).await;
    }

    async fn finish_protocol(&mut self, fail_delivery: bool) {
        let receipt = (&mut self.waiter).await.unwrap();
        let mut ready = None;
        receipt
            .take_ready_in(&mut ready)
            .unwrap_or_else(|_| panic!("transfer refused"))
            .finish()
            .unwrap();
        let ready = ready.unwrap();
        let StatementActionValue::Ok(value) = ready.result.unwrap() else {
            panic!("missing completion")
        };
        assert_eq!(value.count(), Some(3));
        drop(self.returned.take());
        self.service.command_joined(&self.decision);
        if fail_delivery {
            assert!(self.decision.protocol_fail(QueryServiceError::new(
                QueryServiceErrorKind::Internal,
                "failed to publish the count",
            )));
        }
        ready.owner.finish();
        assert_eq!(self.workload.snapshot().admitted_queries, 0);
        assert_eq!(self.workload.snapshot().root_responsibilities, 1);
    }
}

#[derive(Default)]
struct Signal(AtomicUsize);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn subscribe(slot: &StatementProgressSlot) -> Arc<Signal> {
    slot.close();
    let count = Arc::new(Signal::default());
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    let mut cursor = StatementProgressCursor::default();
    let budget = NonZeroUsize::new(1).unwrap();
    assert!(slot.poll_turn(&mut cursor, budget, &mut cx).is_ready());
    assert!(slot.poll_turn(&mut cursor, budget, &mut cx).is_pending());
    assert!(slot.has_sources());
    count
}

#[tokio::test(start_paused = true)]
async fn command_and_residual_finish_without_scanning_and_wake_the_last_drain() {
    for phase in [Phase::Done, Phase::Inventory, Phase::Panic] {
        let gate = Arc::new(Gate::default());
        let mut command = Command::new(Action(gate.clone()));
        let mut observer = Box::pin(command.waiter.monitor());
        command.deliver().await;
        let mut driver = Box::pin(command.waiter.residual_driver().unwrap());
        assert!(futures::poll!(&mut driver).is_pending());
        let signal = subscribe(&command.slot);
        advance(command.service.termination_timeout()).await;
        assert!(futures::poll!(&mut observer).is_pending());
        gate.set(phase);
        driver.await;
        observer.await;
        assert_eq!(gate.polls.load(Ordering::SeqCst), 2);
        assert!(signal.0.load(Ordering::SeqCst) > 0);
        assert!(!command.slot.has_sources());
        let receiver = &command.receiver;
        assert!(receiver.cleanup.lock().unwrap().is_empty());
        assert_eq!(
            receiver.held.lock().unwrap().len(),
            usize::from(matches!(phase, Phase::Inventory))
        );
        assert_eq!(
            receiver.unhealthy.lock().unwrap().len(),
            usize::from(matches!(phase, Phase::Panic))
        );
        assert_eq!(
            command.workload.snapshot().root_responsibilities,
            usize::from(!matches!(phase, Phase::Done))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn expired_local_timer_cannot_detach_remote_wait_or_a_new_local_phase() {
    let gate = Arc::new(Gate::default());
    let mut command = Command::new(Action(gate.clone()));
    command.deliver().await;
    let mut observer = Box::pin(command.waiter.monitor());
    let mut driver = Box::pin(command.waiter.residual_driver().unwrap());
    let timeout = command.service.termination_timeout();
    gate.set(Phase::Local);
    assert!(futures::poll!(&mut driver).is_pending());
    assert!(futures::poll!(&mut observer).is_pending());
    advance(timeout).await;
    gate.set(Phase::Remote);
    assert!(futures::poll!(&mut driver).is_pending());
    assert!(futures::poll!(&mut observer).is_pending());
    advance(timeout).await;
    gate.set(Phase::Local);
    assert!(futures::poll!(&mut driver).is_pending());
    assert!(futures::poll!(&mut observer).is_pending());
    assert!(command.receiver.cleanup.lock().unwrap().is_empty());
    assert!(command.slot.has_sources());
    advance(timeout).await;
    observer.await;
    assert!(!command.slot.has_sources());
    let mut cleanup = command.receiver.cleanup.lock().unwrap().pop().unwrap();
    assert!(futures::poll!(&mut cleanup).is_pending());
    gate.set(Phase::Inventory);
    driver.await;
    let original = cleanup.await.unwrap_err();
    assert!(command.receiver.held.lock().unwrap().is_empty());
    assert_eq!(command.workload.snapshot().root_responsibilities, 1);
    drop(original);
}

#[tokio::test(start_paused = true)]
async fn cut_stops_reentry_and_waits_for_the_borrowed_residual() {
    let gate = Arc::new(Gate::default());
    let mut command = Command::new(Action(gate.clone()));
    command.deliver().await;
    let mut observer = Box::pin(command.waiter.monitor());
    let mut driver = Box::pin(command.waiter.residual_driver().unwrap());
    gate.set(Phase::Local);
    assert!(futures::poll!(&mut driver).is_pending());
    assert!(futures::poll!(&mut observer).is_pending());
    let (enter, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    *gate.block.lock().unwrap() = Some(Box::new(move || {
        let _ = enter.send(());
        let _ = wait.recv();
    }));
    #[expect(
        clippy::disallowed_methods,
        reason = "Block a single test turn while the paused-clock supervisor takes over"
    )]
    let original = tokio::task::spawn_blocking(move || driver.as_mut().now_or_never());
    entered.await.unwrap();
    advance(command.service.termination_timeout()).await;
    observer.await;
    assert!(!command.slot.has_sources());
    let mut cleanup = command.receiver.cleanup.lock().unwrap().pop().unwrap();
    assert!(futures::poll!(&mut cleanup).is_pending());
    assert_eq!(gate.polls.load(Ordering::SeqCst), 2);
    drop(release);
    original.await.unwrap();
    gate.set(Phase::Done);
    assert_eq!(cleanup.await.ok(), Some("retired"));
    assert_eq!(gate.polls.load(Ordering::SeqCst), 3);
    assert_eq!(command.workload.snapshot().root_responsibilities, 0);
}

#[tokio::test(start_paused = true)]
async fn bound_command_cut_transfers_the_original_and_wakes_drain_once() {
    let (send, gate) = futures::channel::oneshot::channel();
    let drops = Arc::new(AtomicUsize::new(0));
    let mut command = Command::new(OriginalStatementGate {
        gate,
        drops: drops.clone(),
    });
    assert!(futures::poll!(&mut command.waiter).is_pending());
    let signal = subscribe(&command.slot);
    command.decision.fail(QueryServiceError::new(
        QueryServiceErrorKind::Internal,
        "original",
    ));
    command
        .decision
        .shorten_cleanup(tokio::time::Instant::now());
    assert!(
        command
            .service
            .cut_statement(&command.decision, None)
            .is_none()
    );
    let (_, work) = command.service.cut_command(&command.decision).unwrap();
    assert!(command.service.cut_command(&command.decision).is_none());
    assert!(signal.0.load(Ordering::SeqCst) > 0);
    assert!(!command.slot.has_sources());
    assert!(command.waiter.await.is_err());
    drop(command.returned.take());
    command.service.command_joined(&command.decision);
    send.send(()).unwrap();
    assert_eq!(work.unwrap().await.ok(), Some("retired"));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn cut_can_acquire_a_command_during_the_last_business_turn() {
    struct LastTurn(
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    );
    struct Borrowed(Option<LastTurn>);
    impl GovernedStatementAction for Borrowed {
        fn poll_action(
            &mut self,
            _: &mut GovernedActionContext<'_>,
            _: &mut Context<'_>,
        ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
            let LastTurn(entered, release) = self.0.take().expect("no second business turn");
            let _ = entered.send(());
            let _ = release.recv();
            Poll::Ready(Ok(StatementActionValue::Ok(
                StatementCommandCompletion::new(3),
            )))
        }
    }
    let (enter, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let mut command = Command::new(Borrowed(Some(LastTurn(enter, wait))));
    let mut waiter = command.waiter;
    #[expect(
        clippy::disallowed_methods,
        reason = "Block a single test turn while the paused-clock supervisor takes over"
    )]
    let original = tokio::task::spawn_blocking(move || {
        let late = (&mut waiter).now_or_never();
        assert!(!matches!(late, Some(Ok(_))));
    });
    entered.await.unwrap();
    command.decision.fail(QueryServiceError::new(
        QueryServiceErrorKind::Internal,
        "cut during business",
    ));
    advance(command.service.termination_timeout()).await;
    let (_, work) = command.service.cut_command(&command.decision).unwrap();
    let mut cleanup = work.unwrap();
    assert!(futures::poll!(&mut cleanup).is_pending());
    assert!(!command.slot.has_sources());
    drop(release);
    original.await.unwrap();
    drop(command.returned.take());
    command.service.command_joined(&command.decision);
    assert_eq!(cleanup.await.ok(), Some("retired"));
    assert_eq!(command.workload.snapshot().root_responsibilities, 0);
}

#[tokio::test(start_paused = true)]
async fn failed_delivery_uses_the_shorter_cut_even_during_a_remote_wait() {
    let gate = Arc::new(Gate::default());
    let mut command = Command::new(Action(gate.clone()));
    command.finish_protocol(true).await;
    let first = command.decision.first().unwrap();
    let mut observer = Box::pin(command.waiter.monitor());
    let mut driver = Box::pin(command.waiter.residual_driver().unwrap());
    assert!(futures::poll!(&mut driver).is_pending());
    assert!(futures::poll!(&mut observer).is_pending());
    command
        .decision
        .shorten_cleanup(tokio::time::Instant::now());
    observer.await;
    assert!(!command.slot.has_sources());
    command.slot.close();
    assert!(!command.slot.has_sources());
    driver.await;
    gate.set(Phase::Done);
    let work = command.receiver.cleanup.lock().unwrap().pop().unwrap();
    assert_eq!(work.await.ok(), Some("retired"));
    assert_eq!(command.decision.first().unwrap(), first);
    assert_eq!(command.workload.snapshot().root_responsibilities, 0);
}

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_command_cut_and_return_share_the_original_decision() {
    use loom::sync::Mutex as ModelMutex;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _entered = runtime.enter();
    loom::model(|| {
        let gate = Arc::new(Gate::default());
        gate.set(Phase::Done);
        let mut command = Command::new(Action(gate));
        command.decision.fail(QueryServiceError::new(
            QueryServiceErrorKind::Internal,
            "expired",
        ));
        command
            .decision
            .shorten_cleanup(tokio::time::Instant::now());
        // Loom orders entries to the real decision critical sections.
        let order = loom::sync::Arc::new(ModelMutex::new(false));
        let concurrent = order.clone();
        let returned = command.returned.take();
        let worker = loom::thread::spawn(move || {
            let mut done = concurrent.lock().unwrap();
            drop(returned);
            *done = true;
        });
        let cut = {
            let done = order.lock().unwrap();
            let cut = command.service.cut_command(&command.decision);
            assert_eq!(cut.is_some(), !*done);
            cut
        };
        worker.join().unwrap();
        assert!(command.service.cut_command(&command.decision).is_none());
        command.service.command_joined(&command.decision);
        if let Some((_, Some(work))) = cut {
            assert_eq!(futures::executor::block_on(work).ok(), Some("retired"));
        }
    });
}

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_expiry_rechecks_phase_and_takeover_waits_for_turn_return() {
    use loom::sync::{Arc, Mutex};
    #[derive(Default)]
    struct Source {
        driving: bool,
        detached: bool,
        fresh_phase: bool,
        returned_after_cut: bool,
    }
    loom::model(|| {
        let source = Arc::new(Mutex::new(Source::default()));
        let original = source.clone();
        let driver = loom::thread::spawn(move || {
            {
                let mut state = original.lock().unwrap();
                if state.detached {
                    return;
                }
                state.driving = true;
            }
            let mut state = original.lock().unwrap();
            state.fresh_phase = true;
            state.driving = false;
            state.returned_after_cut = state.detached;
        });
        // A signalled timer is stale if the turn already changed local_since.
        let waiting = {
            let mut state = source.lock().unwrap();
            if !state.fresh_phase {
                state.detached = true;
            }
            state.driving
        };
        driver.join().unwrap();
        let state = source.lock().unwrap();
        assert!(!state.driving);
        assert_eq!(waiting, state.returned_after_cut);
        assert_eq!(state.detached && state.fresh_phase, waiting);
    });
}

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_last_removal_after_subscription_wakes_drain() {
    use loom::sync::atomic::{AtomicBool, Ordering};
    use loom::sync::{Arc, Mutex};
    loom::model(|| {
        let registered = Arc::new(Mutex::new(true));
        let subscribed = Arc::new(AtomicBool::new(false));
        let seen = subscribed.clone();
        let source = registered.clone();
        let retire = loom::thread::spawn(move || {
            *source.lock().unwrap() = false;
            seen.load(Ordering::Acquire)
        });
        subscribed.store(true, Ordering::Release);
        let pending = *registered.lock().unwrap();
        let notified = retire.join().unwrap();
        assert!(!pending || notified);
    });
}
