// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Original-port component tests; scripted runtime exit is not FA Source proof.
use super::*;
use crate::api::{BackendInstalledAttemptPort, StatementBackendHealthFailure};
use crate::coordination::LogicalExecutionRuntimeRegistry;
use novarocks_coordination::delivery::{BoundedRootReadPort, RetainedRootReply};
use novarocks_coordination::delivery::{RootRelayBinding, RootRelayFrontier};
use novarocks_execution_types::root_result::{
    RootReadOutcome, RootReadResponse, RootResultRead, RootResultReply,
};
use novarocks_result_types::{RootOutputKind, RootProfileId};
use novarocks_workload_control::{
    ResourceConfig, ResultWindowAlias, ResultWindowClass, RootWork, WorkClass, WorkRequest,
    WorkloadConfig, WorkloadControl,
};

struct Probe {
    root: TaskIdentity,
    ack_polls: Arc<AtomicUsize>,
    ack_failure: AtomicBool,
}
impl BoundedRootReadPort for Probe {
    fn read(&self, request: RootResultRead, window: ResultWindowAlias) -> RootAckFuture {
        let polls = self.ack_polls.clone();
        let failure = self.ack_failure.load(Ordering::SeqCst);
        Box::pin(async move {
            polls.fetch_add(1, Ordering::SeqCst);
            if failure {
                return Err(ack_failure());
            }
            Ok(RetainedRootReply::try_new(
                RootReadResponse::Reply(RootResultReply {
                    root_task: request.root_task(),
                    profile: request.profile(),
                    kind: request.kind(),
                    accepted_consumed: request.consumed(),
                    outcome: RootReadOutcome::AckOnly,
                }),
                window,
                0,
            )
            .unwrap())
        })
    }
}
struct Installed(AtomicUsize);
impl BackendInstalledAttemptPort for Installed {
    fn resources_exited(
        &self,
        _: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), StatementBackendHealthFailure>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        // Explicit no-I/O component owner. This is not a real AP exit oracle.
        Box::pin(async { Ok(()) })
    }
}
struct Fixture {
    backend: Arc<BackendExecutor>,
    probe: Arc<Probe>,
    installed: Arc<Installed>,
    registry: LogicalExecutionRuntimeRegistry,
    runtime_exit: Box<dyn FnOnce() + Send>,
    work: RootWork,
    control: WorkloadControl,
}
impl Fixture {
    fn new() -> Self {
        let control = WorkloadControl::try_new(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 1 << 20,
                control_bytes: 1 << 12,
                per_scope_bytes: 1 << 18,
            },
        )
        .unwrap();
        let capacity = control.result_handles();
        control.mark_ready().unwrap();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let schedule = Arc::new(schedule());
        let root = schedule.root();
        let registry = LogicalExecutionRuntimeRegistry::new();
        let handle = registry.handle();
        let (registration, activation, runtime_exit) =
            crate::coordination::runtime_registry::install_backend_component_runtime(
                &handle,
                execution(1),
                schedule.node_executions().to_vec(),
            );

        let installed = Arc::new(Installed(AtomicUsize::new(0)));
        let backend = Arc::new(BackendExecutor::new(
            installed.clone(),
            Arc::new(AsyncMutex::new(OriginalBackendPreparation::default())),
            Weak::new(),
            handle.clone(),
            registration.clone(),
            activation,
            schedule.clone(),
            Arc::new(FixedClock(MonotonicInstant::ORIGIN)),
            work.owner.scope().cancellation().unwrap(),
        ));
        let probe = Arc::new(Probe {
            root,
            ack_polls: Arc::new(AtomicUsize::new(0)),
            ack_failure: AtomicBool::new(false),
        });
        let window = capacity
            .try_acquire(&work.owner.scope(), ResultWindowClass::Client)
            .unwrap();
        let binding = RootRelayBinding {
            port: probe.clone(),
            frontier: RootRelayFrontier::new(
                root,
                RootProfileId::V1,
                RootOutputKind::CountOnly,
                None,
            )
            .unwrap(),
            window: window.retain_alias(),
            max_wait: Duration::from_millis(1),
            error_window: Duration::from_secs(60),
        };
        let mut reservation = handle
            .reserve_active_backend_owner(&registration, execution(1), schedule.node_executions())
            .unwrap();
        let mut pending = None;
        reservation.receive_activated_in(
            &mut pending,
            crate::api::ActivatedAttempt::relayed_rows(activation, binding),
        );
        reservation
            .stage_activated_in(activation, root, &mut pending)
            .unwrap();
        let (owner, rows) = reservation.finish_activated_in(&mut pending).unwrap();
        let rows = rows.expect("the same original row binding returns from its slot");
        assert!(pending.is_none());
        {
            let mut storage = backend.lock();
            storage.prepared.activation_started = Some(activation);
            storage.active = Some(ActiveOriginal {
                owner: Arc::new(AsyncMutex::new(owner)),
                rows: Some(rows),
                terminal_cut: Some((
                    MonotonicInstant::ORIGIN,
                    MonotonicInstant::from_origin(Duration::from_secs(1)),
                )),
                computation_ready: None,
                run_started: false,
                resources_exited: false,
                cleanup_adopted: false,
                dormant_retired_for_cleanup: false,
                cleanup_failure: Arc::new(CleanupFailure::default()),
            });
        }
        drop(window);
        Self {
            backend,
            probe,
            installed,
            registry,
            runtime_exit: Box::new(runtime_exit),
            work,
            control,
        }
    }
    async fn close(self) {
        assert!(matches!(
            self.backend
                .execute(BackendEffect::FinishResources {
                    activation: self.backend.initial_activation
                })
                .await,
            BackendFact::Applied
        ));
        assert_eq!(self.installed.0.load(Ordering::SeqCst), 1);
        assert_eq!(self.registry.active_backend_custody_count(), 0);
        let Self {
            backend,
            probe,
            installed: _,
            mut registry,
            runtime_exit,
            work,
            control,
        } = self;
        drop(backend);
        runtime_exit();
        registry
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        drop(probe);
        work.business.release();
        work.owner.complete();
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }
}
#[tokio::test]
async fn a_pending_or_refused_final_ack_does_not_hold_resource_release() {
    for ack_refuses in [false, true] {
        let f = Fixture::new();
        f.probe.ack_failure.store(ack_refuses, Ordering::SeqCst);
        let rows = f
            .backend
            .take_rows(f.backend.initial_activation)
            .unwrap()
            .unwrap();
        let request = RootResultRead::try_new(
            f.probe.root,
            RootProfileId::V1,
            RootOutputKind::CountOnly,
            None,
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        let mut incoming = Some(f.probe.read(request, rows.binding.window.clone()));
        f.backend
            .stage_root_ack_in(f.backend.initial_activation, f.probe.root, &mut incoming)
            .unwrap();
        assert!(incoming.is_none());
        assert_eq!(f.probe.ack_polls.load(Ordering::SeqCst), 0);
        let activation = f.backend.initial_activation;
        assert!(matches!(
            f.backend
                .execute(BackendEffect::FinishResources { activation })
                .await,
            BackendFact::Applied
        ));
        assert_eq!(f.installed.0.load(Ordering::SeqCst), 1);
        assert_eq!(f.probe.ack_polls.load(Ordering::SeqCst), 0);
        assert!(!f.backend.tails_exited(activation));
        let obligation = std::future::poll_fn(|cx| f.backend.poll_tail_work(cx)).await;
        let (future, joined) = obligation.into_future();
        // This is the actual component Tokio Join, not a credentialed FA Join.
        #[expect(
            clippy::disallowed_methods,
            reason = "This component test retains and joins the original backend future or thread to observe its real body and capture exit."
        )]
        tokio::spawn(future).await.unwrap();
        assert!(!f.backend.tails_exited(f.backend.initial_activation));
        f.backend.tail_joined(joined, Ok(())).unwrap();
        assert!(f.backend.tails_exited(f.backend.initial_activation));
        assert!(
            !f.backend.has_unhandled_failure(),
            "ordinary optional ACK refusal stays diagnostic"
        );
        drop(rows);
        f.close().await;
    }
}

// Physical original-tail tier: the installed port above is explicitly no-I/O.
// No AP exit, Ready, or remote closure is manufactured by this component.
#[tokio::test]
async fn original_ack_join_survives_cancelled_wait_while_original_resource_cleanup_completes() {
    struct Originals {
        fixture: Option<Fixture>,
        incoming: Option<RootAckFuture>,
        rows: Option<crate::api::BackendRowsAttemptRuntime>,
        join: Option<tokio::task::JoinHandle<()>>,
        join_failure: Option<tokio::task::JoinError>,
        receipt: Option<OriginalTailJoinObligation>,
        release: Option<tokio::sync::oneshot::Sender<()>>,
    }
    struct KeepWhole(Option<Box<Originals>>);
    impl Drop for KeepWhole {
        fn drop(&mut self) {
            if std::thread::panicking() {
                static ORIGINALS: std::sync::OnceLock<Mutex<Vec<Box<dyn std::any::Any + Send>>>> =
                    std::sync::OnceLock::new();
                if let Some(original) = self.0.take() {
                    ORIGINALS
                        .get_or_init(Default::default)
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .push(original);
                }
            }
        }
    }
    struct CaptureDrop(Arc<AtomicUsize>);
    impl Drop for CaptureDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let mut whole = KeepWhole(Some(Box::new(Originals {
        fixture: Some(Fixture::new()),
        incoming: None,
        rows: None,
        join: None,
        join_failure: None,
        receipt: None,
        release: None,
    })));
    let original = whole.0.as_mut().unwrap();
    let f = original.fixture.as_ref().unwrap();
    let activation = f.backend.initial_activation;
    original.rows = f.backend.take_rows(activation).unwrap();
    let request = RootResultRead::try_new(
        f.probe.root,
        RootProfileId::V1,
        RootOutputKind::CountOnly,
        None,
        1,
        Duration::from_millis(1),
    )
    .unwrap();
    // Admission is authored by the SAME original port. The
    // test's physical dependency holds that very future, never a fake result.
    let ack = f.probe.read(
        request,
        original.rows.as_ref().unwrap().binding.window.clone(),
    );
    let (release, held) = tokio::sync::oneshot::channel();
    original.release = Some(release);
    let entered = Arc::new(AtomicBool::new(false));
    let entered_ack = entered.clone();
    let drops = Arc::new(AtomicUsize::new(0));
    let capture = CaptureDrop(drops.clone());
    original.incoming = Some(Box::pin(async move {
        let _capture = capture;
        entered_ack.store(true, Ordering::SeqCst);
        held.await
            .expect("the same original ACK dependency must be released");
        ack.await
    }));
    f.backend
        .stage_root_ack_in(activation, f.probe.root, &mut original.incoming)
        .unwrap();
    assert!(original.incoming.is_none());
    assert_eq!(f.probe.ack_polls.load(Ordering::SeqCst), 0);
    // The caller releases its row binding. The fixed ACK slot alone now holds
    // the original response window; no caller clone can explain its retention.
    drop(original.rows.take());
    let obligation = std::future::poll_fn(|cx| f.backend.poll_tail_work(cx)).await;
    let (future, receipt) = obligation.into_future();
    original.receipt = Some(receipt);
    #[expect(
        clippy::disallowed_methods,
        reason = "This component test retains and joins the original backend future or thread to observe its real body and capture exit."
    )]
    let join = tokio::spawn(future);
    original.join = Some(join);
    for _ in 0..64 {
        if entered.load(Ordering::SeqCst) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        entered.load(Ordering::SeqCst),
        "the actual ACK task must reach its dependency"
    );
    assert!(!original.join.as_ref().unwrap().is_finished());
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(!f.backend.tails_exited(activation));
    {
        let mut wait = Box::pin(async { original.join.as_mut().unwrap().await });
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        // Cancel only this borrow, retaining the SAME Join and unique receipt.
    }
    assert!(!original.join.as_ref().unwrap().is_finished());
    assert!(original.receipt.is_some());
    assert!(matches!(
        f.backend
            .execute(BackendEffect::FinishResources { activation })
            .await,
        BackendFact::Applied
    ));
    assert_eq!(f.installed.0.load(Ordering::SeqCst), 1);
    assert_eq!(f.registry.active_backend_custody_count(), 0);
    assert!(
        !f.backend.tails_exited(activation),
        "resource cleanup is not ACK Join"
    );
    assert_eq!(f.probe.ack_polls.load(Ordering::SeqCst), 0);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    original.release.take().unwrap().send(()).unwrap();
    // Resume the same original Join after cancellation of its earlier await.
    if let Err(failure) = original.join.as_mut().unwrap().await {
        original.join_failure = Some(failure);
        panic!("the same actual ACK Join failed; its original cause remains in custody");
    }
    drop(original.join.take());
    assert_eq!(f.probe.ack_polls.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(
        !f.backend.tails_exited(activation),
        "actual Join still needs its exact receipt"
    );
    f.backend
        .tail_joined(original.receipt.take().unwrap(), Ok(()))
        .unwrap();
    assert!(f.backend.tails_exited(activation));
    assert!(!f.backend.has_unhandled_failure());
    // Reuses the original fixture's truthful component runtime teardown. It
    // does not certify an actual FA/AP Scope exit from the no-I/O port above.
    original.fixture.take().unwrap().close().await;
}

#[tokio::test]
async fn writer_records_run_and_ready_without_calling_installed_ports() {
    use novarocks_coordination_types::AttemptComputationCut;
    use novarocks_execution_types::root_result::RootResultEnd;
    let f = Fixture::new();
    let activation = f.backend.initial_activation;
    for effect in [
        BackendEffect::ActivateAttempt { activation },
        BackendEffect::FinishResources { activation },
        BackendEffect::AbandonResources { activation },
        BackendEffect::RetirePreparation,
    ] {
        assert!(matches!(f.backend.start(effect), ExecutorStep::Wait(_)));
    }
    assert!(
        matches!(f.backend.start(BackendEffect::RunAttempt { activation }), ExecutorStep::Done(BackendFact::RunCompleted { activation: actual }) if actual == activation)
    );
    let cut = MonotonicInstant::ORIGIN;
    let deadline = MonotonicInstant::from_origin(Duration::from_secs(1));
    for effect in [
        BackendEffect::RecordTerminalCut {
            activation,
            cut,
            remote_deadline: deadline,
        },
        BackendEffect::RecordComputationReady {
            cut: AttemptComputationCut {
                activation,
                root: f.probe.root,
                cut,
                convergence_deadline: deadline,
                end: RootResultEnd {
                    sequence: std::num::NonZeroU64::MIN,
                    output_rows: 0,
                },
            },
        },
    ] {
        assert!(matches!(
            f.backend.start(effect),
            ExecutorStep::Done(BackendFact::Applied)
        ));
    }
    assert!(
        f.backend
            .original_computation_ready(activation)
            .unwrap()
            .is_some()
    );
    assert_eq!(f.installed.0.load(Ordering::SeqCst), 0);
    drop(f.backend.take_rows(activation).unwrap());
    f.close().await;
}

#[tokio::test]
async fn writer_joins_relay_start_and_stop_and_replies_in_place() {
    use novarocks_coordination::delivery::RelayExecutor;
    use novarocks_logical_execution::{
        LogicalRequestToken, LogicalSourceId,
        effect::{RelayEffect, RelayResponse},
    };
    let f = Fixture::new();
    let consumer = consumer_owner_for_join_fixture();
    let activation = activation();
    let relay = Arc::new(RelayExecutor::new(
        f.work.owner.scope(),
        f.backend.clone(),
        consumer,
    ));
    assert!(matches!(
        relay.start(RelayEffect::Start { activation }),
        ExecutorStep::Wait(_)
    ));
    assert!(matches!(
        relay.start(RelayEffect::Reply {
            source: LogicalSourceId::new(std::num::NonZeroU64::MIN),
            token: LogicalRequestToken::new(std::num::NonZeroU64::MIN),
            activation,
            response: RelayResponse::Applied
        }),
        ExecutorStep::Done(_)
    ));
    let ExecutorStep::Wait(stopped) = relay.start(RelayEffect::Stop { activation }) else {
        panic!("delivery joins must remain asynchronous")
    };
    let _ = stopped.await;
    drop(relay);
    drop(f.backend.take_rows(f.backend.initial_activation).unwrap());
    f.close().await;
}
