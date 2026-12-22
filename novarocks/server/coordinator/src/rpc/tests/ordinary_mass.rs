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

use super::*;
use crate::{
    control_runtime::{
        actor::{CoordinatorActor, CoordinatorActorKind, CoordinatorEffect, CoordinatorInput},
        host::{
            CoordinatorLanePolicy, EffectExecutor, EffectSource, HostBinding, HostRegistry,
            PendingHandoff, PreparedEffectJob, SourceProgress,
        },
        metrics::CoordinatorHostObservations,
        transport_withdrawal::AttemptEffectEnvelope,
    },
    rpc::task_transport::tests::Loopback,
    task_execution::{
        clock::ProcessMonotonicClock,
        host::{
            failure_lifecycle::FailureLifecycle,
            failure_publication::{FailureContext, FailurePublications},
            failure_supervisor::{FailureCleanupPort, FailureCleanupRequest, FailureSupervisor},
        },
        intent::OperationAcknowledgement,
    },
};
use novarocks_attempt::{
    effect::{
        AttemptEffect, DispatchBatch, EffectBody, EffectClass, OperationIntent as ProtocolIntent,
    },
    input::{AttemptInput, ExecutorFact},
    operation::OperationDispatchResult as PassiveDispatch,
};
use novarocks_control_runtime::{
    actor::ActorConfig,
    actor_turn::{
        ActorHostTurn, ActorRuntime, EffectTicket, InputPhase, ProcessClock,
        ReservedInputObligation,
    },
    causal_input::CausalInputObligation,
    history::HistoryCapture,
    obligation::WorkObligation,
    transaction::RuntimeError,
};
use novarocks_control_runtime_core::{
    capacity::CapacityError,
    history::HistoryFact,
    identity::{ActorId, InputId, Tick},
    mailbox::InputClass,
    scope::ScopeError,
};
use novarocks_coordination_types::{AttemptActionId, AttemptActivationIdentity, MonotonicInstant};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, NodeExecutionRef, OperationOutcome,
};

type Position = CausalInputObligation<CoordinatorActor>;
type CanonicalReports = Arc<Mutex<VecDeque<(transport::SendKey, OperationAcknowledgement)>>>;

struct ScopeOwner {
    scope: ScopeHandle,
    parent: WorkObligation,
    payer: ReservationObligation,
    reports: CanonicalReports,
    closing: bool,
    exited: bool,
    paid: bool,
}

impl EffectSource for ScopeOwner {
    fn prepay_result(&mut self, _: &CoordinatorEffect) -> Option<Position> {
        unreachable!("the original RPC Source owns all test effects")
    }

    fn bind_job(
        &mut self,
        _: &ActorRuntime<CoordinatorActor>,
        _: &ActorHostTurn<CoordinatorActor>,
        _: &EffectTicket<CoordinatorEffect>,
        _: Position,
    ) -> PreparedEffectJob {
        unreachable!("the original RPC Source owns all test jobs")
    }

    fn return_unclaimed_result(&mut self, _: Position) {
        unreachable!()
    }

    fn core_consumed(&mut self, _: &[InputId]) {}

    fn retain_transport_failure(&mut self, original: Box<dyn std::any::Any + Send>) {
        std::panic::resume_unwind(original);
    }

    fn retain_transport_release(&mut self, original: Box<dyn std::any::Any + Send>) {
        let report = original
            .downcast::<transport::SendReportReturn>()
            .unwrap_or_else(|original| std::panic::resume_unwind(original));
        let transport::SendReportReturn::Receipt {
            key,
            receipt,
            delivery_error: None,
            ..
        } = *report
        else {
            panic!("expected the original delivered RPC receipt");
        };
        assert!(receipt.unpublished.is_none());
        assert_eq!(receipt.original.operation_id(), key.operation);
        self.reports
            .lock()
            .unwrap()
            .push_back((key, receipt.original));
    }

    fn owner_failed_pending(&mut self, original: PendingHandoff) {
        std::panic::resume_unwind(Box::new(original));
    }

    fn close_external(&mut self) {
        self.scope.close_external().unwrap();
        self.closing = true;
    }

    fn result_admission_closed(&self) -> bool {
        self.closing
    }

    fn progress_retirement(
        &mut self,
        _: &ActorRuntime<CoordinatorActor>,
        _: &ActorHostTurn<CoordinatorActor>,
        _: Tick,
        budget: usize,
    ) -> SourceProgress {
        let mut units = 0;
        if self.closing && budget != 0 {
            if !self.exited {
                self.parent.body_exited().unwrap();
                self.parent.captures_exited().unwrap();
                self.exited = true;
                units += 1;
            }
            units += self.scope.reap_ready(budget - units).unwrap();
            if !self.paid && units < budget {
                match self.payer.finish() {
                    Ok(()) => {
                        self.paid = true;
                        units += 1;
                    }
                    Err(RuntimeError::Capacity(CapacityError::Scope(
                        ScopeError::ChildrenRemain,
                    ))) => {}
                    Err(error) => panic!("original scope could not finish: {error:?}"),
                }
            }
        }
        let retired = self.paid && self.scope.join_ready().unwrap();
        SourceProgress {
            units,
            progressed: units != 0,
            more: units != 0 && !retired,
            retired,
        }
    }
}

struct NoFailure;
impl FailureCleanupPort for NoFailure {
    fn prepare(
        &self,
        _: crate::task_execution::host::failure_lifecycle::NodeCleanup,
        _: Option<novarocks_coordination_types::MonotonicInstant>,
    ) -> futures::future::BoxFuture<
        'static,
        crate::task_execution::host::failure_supervisor::NodeResult,
    > {
        panic!("the original Host must stay healthy")
    }
    fn finish(
        self: Box<Self>,
        _: FailureCleanupRequest,
        _: Vec<transport::FailureAttempt>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        panic!("the original Host must stay healthy")
    }
}

struct OnlyRpc;
impl EffectExecutor for OnlyRpc {
    fn handoff(&self, original: PreparedEffectJob) -> Result<(), PreparedEffectJob> {
        Err(original)
    }
}

struct SendTrace {
    send: Arc<AttemptEffectEnvelope>,
    key: transport::SendKey,
}

fn control_send(protocol: &ProtocolIntent, generation_ordinal: u64) -> SendTrace {
    let id = |value| AttemptActionId::new(NonZeroU64::new(value).unwrap());
    let generation_id = id(generation_ordinal);
    let key = transport::SendKey {
        operation: protocol.operation_id(),
        generation: generation_id,
    };
    let backend = protocol.worker_process_id();
    let send = AttemptEffectEnvelope::new(AttemptEffect {
        id: generation_id,
        class: EffectClass::Settlement,
        body: EffectBody::SendBatch {
            batch: DispatchBatch {
                backend,
                lane: protocol.lane(),
                control_progress: true,
                operations: Box::new([protocol.clone()]),
                deadline: MonotonicInstant::from_origin(Duration::from_secs(60)),
            },
        },
    });
    SendTrace { send, key }
}

#[tokio::test]
async fn rpc_apply_results_and_both_original_joins_retire_while_ordinary_stays_filled() {
    let history = HistoryCapture::new(4096);
    let roles = Roles::with_history(Some(history.clone()));
    let mut peer = Loopback::start().await;
    let handle = Handle::current();
    let mut data = CoordinatorDataRuntime::new(handle.clone());
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let execution =
        QueryExecutionId::new(QueryId::new(0x7a5c, 7), AttemptId::new(1).unwrap()).unwrap();
    let activation = AttemptActivationIdentity::from_parts(1, execution, 1);
    let node_execution = NodeExecutionRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backend,
    );
    // Hold every actual Tonic Buffer position on the same process's
    // ordinary connections. The pending calls keep their own waiter until
    // cancellation or return of the original position.
    use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
    use novarocks_rpc_transport::rpc_lane::{
        TONIC_PENDING_PER_CONNECTION, coordinator_lane_connections,
    };
    let method = RpcMethod::ApplyTaskOperations;
    let ordinary = Client::for_backend(peer.descriptor(backend), data.clone());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut held = Vec::new();
    for _ in 0..coordinator_lane_connections(CoordinatorRpcLane::Submission) {
        let (_, acquired) = ordinary
            .grpc_with_channel_identity_for_test(method)
            .await
            .unwrap();
        let mut positions = Vec::new();
        for _ in 0..TONIC_PENDING_PER_CONNECTION {
            positions.push(
                ordinary
                    .reserve_acquired_for_test(&acquired, method, deadline)
                    .await
                    .unwrap(),
            );
        }
        held.push((acquired, positions));
    }
    let mut blocked = Box::pin(ordinary.ready_call_for_test(method, deadline));
    let mut cancelled = Box::pin(ordinary.ready_call_for_test(method, deadline));
    assert!(futures::poll!(&mut blocked).is_pending());
    assert!(futures::poll!(&mut cancelled).is_pending());
    drop(cancelled);
    let mut healthy = Loopback::start().await;
    healthy
        .probe_ordinary_submission(&data, novarocks_cluster_types::testkit::worker_process_id())
        .await;
    assert_eq!(healthy.applied_requests().len(), 1);
    assert!(peer.applied_requests().is_empty());
    assert!(futures::poll!(&mut blocked).is_pending());
    peer.expect_transport_unknown();
    peer.accept_abort(node_execution);
    let protocol = ProtocolIntent::AbortNodeExecution(AbortNodeExecution::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        AbortCause::QueryFailed,
    ));

    let (mut parent, payer) = roles
        .scope
        .reserve_next(
            generation(),
            ReservationResources::work_only(),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    parent.start().unwrap();
    let (mut ordinary_work, mut ordinary_payer) = roles
        .scope
        .reserve_next(
            generation(),
            ReservationResources::work_only(),
            WorkKind::Business,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Business)
        .unwrap();
    ordinary_work.start().unwrap();
    let first = control_send(&protocol, 1);
    let replay = control_send(&protocol, 3);
    let sends = [
        (first.key, first.send.protocol.id, true),
        (replay.key, replay.send.protocol.id, false),
    ];
    let mailbox = [10, 8, 3, 8];
    let failure_work = roles.cleanup(parent.id());
    let inbox = custody::tests::WithdrawalInbox::with_failure_work(
        &roles.scope,
        [(first.send, None), (replay.send, None)],
        mailbox,
        Some(failure_work.work()),
    );
    let runtime = inbox.runtime();
    let registration = inbox.registration();
    let actor = registration.actor();
    let commands: [_; 2] = std::array::from_fn(|_| inbox.reserve_command(&parent));
    let standing: [_; 3] = std::array::from_fn(|n| {
        runtime
            .reserve_admitted_input_for(
                registration,
                ActorId::new(n as u64 + 9).unwrap(),
                InputClass::Ordinary,
                &ordinary_work,
            )
            .unwrap()
            .into_standing_input()
            .unwrap()
    });
    let mut payloads = transport::SendPayloads::new(BTreeMap::new());
    let work_ids = Arc::new(Mutex::new(Vec::new()));
    let observed = work_ids.clone();
    payloads.send_work_observer = Some(Box::new(move |work| observed.lock().unwrap().push(work)));
    let send_idle = [
        VecDeque::new(),
        VecDeque::from([inbox.reserve_result(&parent)]),
    ];
    let report_author = roles.cleanup(parent.id());
    let context = transport::SendContext {
        registration: registration.clone(),
        ledger: roles.ledger.clone(),
        scope: roles.scope.clone(),
        parent: payer.id(),
        transport: TransportBudget::DEFAULT,
        client: Client::for_endpoint(
            peer.control_endpoint.rpc_endpoint().clone(),
            RpcEndpointDomain::WorkerControl,
            backend,
            data.clone(),
        ),
        apply: data.apply_send_port().clone(),
        clock: Arc::new(ProcessMonotonicClock::default()),
        observer: observer(),
    };
    let executor =
        transport::ActorTransportExecutor::new(handle.clone(), data.control_executor().clone());
    let supervisor = FailureSupervisor::new(
        runtime.clone(),
        registration.clone(),
        failure_work,
        observer(),
        executor.clone(),
    );
    let host = HostRegistry::new(
        runtime.clone(),
        roles.ledger.clone(),
        Arc::new(CoordinatorHostObservations::new(Arc::new(
            ProcessClock::default(),
        ))),
    );
    let retirement = custody::TransportRetirements::new(
        runtime.clone(),
        registration.clone(),
        handle.clone(),
        1,
    );
    let reports = CanonicalReports::default();
    let mut exit = host
        .register(HostBinding {
            scope: roles.scope.clone(),
            registration: registration.clone(),
            kind: CoordinatorActorKind::Test,
            config: ActorConfig {
                mailbox,
                max_batches: 4,
                max_effects_per_step: 1,
                max_dependencies_per_effect: 0,
                turn_budget: 8,
                max_step_work: 1,
            },
            policy: CoordinatorLanePolicy::attempt(),
            source: Box::new(transport::AttemptTransportSource::new(
                executor.clone(),
                runtime.clone(),
                registration.clone(),
                (inbox.source(), inbox.source()),
                payloads,
                std::array::from_fn(|_| None),
                None,
                transport::AttemptSendSource {
                    requests: transport::FrozenSendRequests::default(),
                    contexts: Arc::new(BTreeMap::from([(backend, context)])),
                    report_author,
                    idle: send_idle,
                },
                (
                    FailureContext {
                        lifecycle: FailureLifecycle::freeze(
                            [node_execution].into_iter(),
                            std::time::Duration::from_secs(30),
                            Default::default(),
                        ),
                        publications: Arc::new(FailurePublications::new(
                            registration.clone(),
                            activation,
                            &roles.scope,
                        )),
                    },
                    transport::AttemptFailureBinding {
                        supervisor,
                        port: Box::new(NoFailure),
                    },
                ),
                Box::new(ScopeOwner {
                    scope: roles.scope.clone(),
                    parent,
                    payer,
                    reports: reports.clone(),
                    closing: false,
                    exited: false,
                    paid: false,
                }),
            )),
            executor: Arc::new(transport::AttemptTransportExecutor {
                actor_transport: executor,
                other: Arc::new(OnlyRpc),
            }),
            transport: Some(retirement),
            startup: None,
            membership: None,
            local_exit: None,
            ordered_observations: None,
        })
        .unwrap_or_else(|_| panic!("the original RPC Host registration"));

    inbox.select_command_source_for_test(&ordinary_work, true);
    let filled = standing.each_ref().map(|position| {
        let input = position
            .fill(CoordinatorInput::Attempt(Box::new(AttemptInput::Timer)))
            .unwrap();
        (position.id(), input)
    });
    let assert_held = || {
        for (ordinal, (standing_id, input)) in filled.into_iter().enumerate() {
            let custody = runtime.input_custody(actor, input).unwrap().unwrap();
            assert_eq!(custody.phase, InputPhase::Filled);
            assert_eq!(custody.class, InputClass::Ordinary);
            assert_eq!(custody.source, ActorId::new(ordinal as u64 + 9).unwrap());
            assert_eq!(custody.standing_input_id, Some(standing_id));
            assert!(!custody.runtime_metadata);
        }
        assert_eq!(
            runtime
                .input_inventory(actor, None, 32)
                .unwrap()
                .into_iter()
                .filter(|row| row.class == InputClass::Ordinary && row.phase == InputPhase::Filled)
                .count(),
            mailbox[InputClass::Ordinary.index()],
        );
    };
    let host_turn = || {
        while let Some(turn) = runtime.claim_host_actor() {
            host.drive(Tick(1), turn);
        }
    };
    let submit = |command: ReservedInputObligation<CoordinatorActor>| {
        assert_held();
        let input = command.fill(CoordinatorInput::Test(1)).unwrap();
        assert!(runtime.poll_one(Tick(1)).unwrap());
        assert_held();
        input
    };
    let lifecycle_ready = || {
        runtime
            .input_inventory(actor, None, 32)
            .unwrap()
            .into_iter()
            .any(|row| row.class == InputClass::Lifecycle && row.phase == InputPhase::Filled)
    };
    let wait = Duration::from_secs(3);
    for (send, (key, send_action, unknown)) in commands.into_iter().zip(sends) {
        let command = submit(send);
        let mut started = false;
        tokio::time::timeout(wait, async {
            loop {
                host_turn();
                assert_held();
                if lifecycle_ready() {
                    let (_, fact) = inbox
                        .try_commit_next()
                        .expect("original Send progress or receipt");
                    assert_held();
                    match fact {
                        ExecutorFact::SendStarted { effect, .. } => {
                            assert_eq!(effect, send_action);
                            assert!(!std::mem::replace(&mut started, true));
                        }
                        ExecutorFact::Operation(observed) => {
                            assert!(started);
                            assert_eq!(observed.generation, key.generation);
                            assert_eq!(observed.reply.operation_id(), key.operation);
                            if unknown {
                                assert_eq!(
                                    observed.reply.dispatch_result(),
                                    PassiveDispatch::TransportUnknown
                                );
                            } else {
                                assert_eq!(
                                    observed.reply.worker_outcome(),
                                    Some(OperationOutcome::Accepted)
                                );
                            }
                            break;
                        }
                        other => panic!("unexpected original RPC fact: {other:?}"),
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        runtime.retire_input(actor, command).unwrap();
        let (returned, original) = tokio::time::timeout(wait, async {
            loop {
                host_turn();
                assert_held();
                if let Some(original) = reports.lock().unwrap().pop_front() {
                    break original;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(returned, key);
        assert_eq!(original.kind(), protocol.kind());
        assert_eq!(
            original.worker_outcome(),
            (!unknown).then_some(OperationOutcome::Accepted)
        );
        if unknown {
            assert_eq!(
                original.dispatch_result(),
                crate::task_execution::operation::OperationDispatchResult::TransportUnknown
            );
        }
        drop(original);
        let work = *work_ids.lock().unwrap().last().unwrap();
        tokio::time::timeout(wait, async {
            while roles.scope.work_lifecycle(work).unwrap().is_some() {
                host_turn();
                assert_held();
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    assert_held();
    assert!(reports.lock().unwrap().is_empty());
    let wire = peer.applied_requests();
    assert_eq!(wire.len(), 2);
    assert_eq!(wire[0], wire[1]);
    assert_eq!(peer.control_requests(), 2);

    let receipt = history.drain(4096);
    assert!(
        receipt.complete && receipt.remaining == 0,
        "{:?}",
        receipt.error
    );
    let scope_id = roles.scope.id();
    let mut previous_retired = None;
    let works = work_ids.lock().unwrap().clone();
    assert_eq!(works.len(), 2);
    for work in works {
        let only = |predicate: fn(
            &HistoryFact,
            novarocks_control_runtime_core::identity::ScopeId,
            WorkId,
        ) -> bool| {
            let entries: Vec<_> = receipt
                .entries
                .iter()
                .filter(|entry| predicate(&entry.fact, scope_id, work))
                .collect();
            let [entry] = entries.as_slice() else {
                panic!("expected one original lifecycle fact: {work:?}")
            };
            entry.ordinal
        };
        let started = only(
            |fact, scope_id, work_id| matches!(fact, HistoryFact::Started { scope, work } if (*scope, *work) == (scope_id, work_id)),
        );
        let body = only(
            |fact, scope_id, work_id| matches!(fact, HistoryFact::BodyExited { scope, work } if (*scope, *work) == (scope_id, work_id)),
        );
        let captures = only(
            |fact, scope_id, work_id| matches!(fact, HistoryFact::CapturesExited { scope, work } if (*scope, *work) == (scope_id, work_id)),
        );
        let retired = only(
            |fact, scope_id, work_id| matches!(fact, HistoryFact::WorkRetired { scope, work } if (*scope, *work) == (scope_id, work_id)),
        );
        assert!(started < body && body < captures && captures < retired);
        assert!(previous_retired.is_none_or(|previous| previous < started));
        previous_retired = Some(retired);
    }

    assert!(futures::poll!(&mut blocked).is_pending());
    for (_, positions) in &mut held {
        positions.clear();
    }
    let (resumed, source) = blocked.await.unwrap();
    assert!(
        held.iter()
            .any(|(original, _)| original.same_generation_for_test(&source))
    );
    drop((resumed, source, held, ordinary));
    // Release these same original positions only after both RPC joins.
    inbox.select_command_source_for_test(&ordinary_work, false);
    for (_, input) in filled {
        let state = || runtime.input_custody(actor, input).unwrap().unwrap().phase;
        if state() == InputPhase::Filled {
            assert!(runtime.poll_one(Tick(1)).unwrap());
        }
        assert_eq!(state(), InputPhase::Committed);
        runtime.retire_input(actor, input).unwrap();
    }
    ordinary_work.body_exited().unwrap();
    ordinary_work.captures_exited().unwrap();
    for mut position in standing {
        position.close_after_exit().unwrap();
    }
    ordinary_payer.finish().unwrap();
    runtime.close_actor_admission(actor).unwrap();
    runtime.close_timer_source(actor).unwrap();
    exit.request_close().unwrap();
    tokio::time::timeout(wait, async {
        while !host.is_empty() {
            host_turn();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    exit.wait().await.unwrap();
    assert!(runtime.is_empty() && roles.ledger.is_empty());
    let deadline = Instant::now() + wait;
    data.drain_original_apply_until(deadline).await.unwrap();
    data.drain_rpc_outgoing_until(deadline).await.unwrap();
    assert!(peer.settle().await);
    assert!(healthy.settle().await);
}
