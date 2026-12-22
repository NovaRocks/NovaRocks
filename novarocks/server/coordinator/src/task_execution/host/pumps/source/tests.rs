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

//! Observe original pump holds, pending cuts and physical joins on the real source.

use super::*;
use crate::{
    query_execution::{
        split_assignment::SplitAssignmentSchedulerError,
        split_assignment_round::{failure_observation_plan, failure_observation_plan_with_close},
    },
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::{
        blocking_io::tests::until,
        error::TaskExecutionError,
        host::{
            custody::tests::WithdrawalInbox,
            pumps::{split::SplitPayloadRegistration, split_source::SplitPayloadError},
        },
    },
    wake::CountingWake,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_control_runtime::transaction::RuntimeLedger;
use novarocks_control_runtime_core::scope::WorkAdmission;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_execution_types::{AttemptId, QueryId};
use novarocks_rpc_codec::lifecycle::QueryExecutionId;
use std::{
    collections::BTreeMap,
    sync::{atomic::Ordering, mpsc},
    time::Duration,
};

struct NoPayloads;
impl SplitPayloadStore for NoPayloads {
    fn install(
        &mut self,
        _: &SplitPayloadRegistration,
    ) -> Result<Option<PayloadRef>, SplitPayloadError> {
        panic!("dormant split does not produce a delivery")
    }
    fn detach(&mut self, _: PayloadRef) -> Result<Option<Original>, SplitPayloadError> {
        panic!("dormant split has no retained request")
    }
}

struct CloseRelease(Option<mpsc::Sender<()>>);
impl CloseRelease {
    fn open(&mut self) {
        self.0.take().unwrap().send(()).unwrap();
    }
}
impl Drop for CloseRelease {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}

fn connector_resource_fact() -> novarocks_execution_types::failure::FailureFact {
    ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "fixture").failure_fact()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_source_joins_dormant_split_close_before_returning_its_roles() {
    let handle = Handle::current();
    let mut data = CoordinatorDataRuntime::new(handle.clone());
    let blocking = data.connector_blocking_io().clone();
    let execution =
        QueryExecutionId::new(QueryId::new(19, 25), AttemptId::new(1).unwrap()).unwrap();
    let (release, released) = mpsc::channel();
    let mut release = CloseRelease(Some(release));
    let (plan, enumerations, closes) =
        failure_observation_plan(execution, blocking, Some(released));
    let original = SplitPump::prepare(
        PayloadRef(NonZeroU64::MIN),
        execution,
        plan,
        BTreeMap::new(),
        Arc::new(CountingWake::default()),
        data.clone(),
        Arc::default(),
    )
    .unwrap();

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let (mut parent, mut payer) = scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    parent.start().unwrap();
    let inbox = WithdrawalInbox::with_commands(&scope, [], [16; 4]);
    let mut source = AttemptPumpSource::bind(
        inbox.runtime(),
        inbox.registration(),
        inbox.source(),
        &parent,
        &payer,
        ConsumerId::new(1).unwrap(),
        None,
        None,
        Some(&original),
    )
    .unwrap();
    let wake = Waker::noop();
    let mut payloads = NoPayloads;
    assert!(
        source
            .progress_split(false, true, true, true, &mut payloads, &handle, wake, drop)
            .unwrap()
    );
    assert!(
        source
            .progress_split(false, true, true, true, &mut payloads, &handle, wake, drop)
            .unwrap()
    );
    until(|| closes.load(Ordering::SeqCst) == 1);
    assert!(
        !source
            .progress_split(false, true, true, true, &mut payloads, &handle, wake, drop)
            .unwrap()
    );
    source.progress(false, true, true, 4, true, drop);
    assert!(!source.is_drained());
    assert!(!scope.join_ready().unwrap());

    release.open();
    let mut original_failure = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !source.is_drained() {
            if let Err(error) =
                source.progress_split(false, true, true, true, &mut payloads, &handle, wake, drop)
            {
                assert!(original_failure.is_none());
                original_failure = Some(
                    *error
                        .downcast::<TaskExecutionError>()
                        .expect("original connector failure"),
                );
            }
            source.progress(false, true, true, 4, true, drop);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let original_failure = original_failure.expect("one original dormant close diagnostic");
    assert!(matches!(
        original_failure,
        TaskExecutionError::SplitAssignment(SplitAssignmentSchedulerError::SourceClose { .. })
    ));
    let projected = original_failure.preparation_input();
    assert_eq!(projected.fact(), connector_resource_fact());
    assert_eq!(
        projected.detail().as_str(),
        "closing the connector split source failed"
    );
    assert!(
        !source
            .progress_split(false, true, true, true, &mut payloads, &handle, wake, drop)
            .unwrap(),
        "the drained Source cannot report the same diagnostic again"
    );
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert_eq!(enumerations.load(Ordering::SeqCst), 0);
    inbox.assert_no_result();
    parent.body_exited().unwrap();
    parent.captures_exited().unwrap();
    payer.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 32).unwrap();
    assert!(scope.join_ready().unwrap());
    inbox
        .runtime()
        .close_actor_admission(inbox.registration().actor())
        .unwrap();
    while let Some(turn) = inbox.runtime().claim_host_actor() {
        turn.release(false).unwrap();
    }
    inbox
        .runtime()
        .seal_actor(inbox.registration().actor())
        .unwrap();
    inbox.finish();
    data.shutdown_connector_io_until(std::time::Instant::now() + std::time::Duration::from_secs(5))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_split_enumeration_settles_before_actual_connector_close_without_recovery() {
    use crate::task_execution::host::{
        adapter::tests::start, custody::TransportRetirements, transport::handoff_actor_transport,
    };
    use novarocks_attempt::port_output::{AttemptTerminal, AttemptToLogicalBody};
    use novarocks_attempt::{
        AttemptCore, AttemptStep, Core, InputSelection,
        effect::Publication,
        failure::AttemptFailure,
        input::{
            AttemptInputClaim, AttemptInputId, AttemptSourceCut, AttemptSourceId,
            PublicationApplied,
        },
        publication::SplitDiagnosticObservation,
    };

    use novarocks_coordination_types::{AttemptFailureClass, MonotonicInstant};
    use novarocks_execution_types::OperationKind;
    use novarocks_query::execution_error::QueryFailureReason;

    let mut frozen = start();
    let node_execution = *frozen.plan.headers.keys().next().unwrap();
    let execution = node_execution.query_execution_id();
    let activation = frozen.activation.identity;
    // The fixture runtime's original external Source is the transport callback role.
    std::mem::swap(
        &mut frozen.sources.transport,
        &mut frozen.sources.publication,
    );
    let sources = frozen.sources;
    let pump_ref = PayloadRef(NonZeroU64::new(100).unwrap());
    frozen.plan.pumps = Box::new([(pump_ref, PumpKind::SplitAssignment)]);
    let now = frozen.initial_now;
    assert_eq!(now, MonotonicInstant::ORIGIN);
    let mut core = <Core as AttemptCore>::new(
        frozen,
        crate::task_execution::manifest_projection::price_task,
    )
    .unwrap();
    let mut sequence = 100;
    let mut step = move |source: AttemptSourceId, input, original: Option<InputId>| {
        sequence += 1;
        let input_id =
            AttemptInputId(NonZeroU64::new(original.map_or(sequence, InputId::get)).unwrap());
        core.handle(
            now,
            AttemptInputClaim {
                source,
                input: input_id,
                backend_cut: Some(AttemptSourceCut {
                    source: sources.backend_source,
                    tail: None,
                }),
                selected_cut: Some(AttemptSourceCut {
                    source: sources.observation,
                    tail: None,
                }),
            },
            input,
        )
        .unwrap()
    };
    type Step = dyn FnMut(AttemptSourceId, AttemptInput, Option<InputId>) -> AttemptStep;
    let next = |step: &mut Step, mut turn: AttemptStep| {
        let mut retained = Vec::new();
        let mut applied = std::collections::VecDeque::new();
        loop {
            for effect in turn.effects {
                match effect.body {
                    EffectBody::Publish(Publication::ProtocolBatch(_)) => applied.push_back((
                        effect.id,
                        PublicationApplied::ProtocolBatch { published: true },
                    )),
                    EffectBody::Publish(Publication::Counter(_)) => {
                        applied.push_back((effect.id, PublicationApplied::Counter))
                    }
                    _ => retained.push(effect),
                }
            }
            let Some((effect, receipt)) = applied.pop_front() else {
                turn.effects = retained;
                return turn;
            };
            turn = step(
                sources.publication,
                AttemptInput::Executor(ExecutorFact::PublicationApplied {
                    effect,
                    result: Ok(receipt),
                }),
                None,
            );
        }
    };
    step(sources.actor, AttemptInput::Bootstrap, None);
    let first = step(sources.actor, AttemptInput::StartProtocol, None);
    let mut effects = next(&mut step, first).effects;
    let pump_index = effects
        .iter()
        .position(|effect| matches!(effect.body, EffectBody::StartPump { .. }))
        .unwrap();
    let started = effects.remove(pump_index);
    let EffectBody::StartPump {
        pump,
        kind: PumpKind::SplitAssignment,
    } = started.body
    else {
        panic!("Core must start the original split pump");
    };
    assert_eq!(pump, pump_ref);
    let action = started.id;

    let handle = Handle::current();
    let mut data = CoordinatorDataRuntime::new(handle.clone());
    let blocking = data.connector_blocking_io().clone();
    let (release, released) = mpsc::channel();
    let mut release = CloseRelease(Some(release));
    let (plan, enumerations, closes) =
        failure_observation_plan_with_close(execution, blocking, Some(released), false);
    let original = SplitPump::prepare(
        pump,
        execution,
        plan,
        BTreeMap::new(),
        Arc::new(CountingWake::default()),
        data.clone(),
        Arc::default(),
    )
    .unwrap();

    let ledger = RuntimeLedger::new(ResourceVector::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let (mut parent, mut payer) = scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Settlement,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    parent.start().unwrap();
    let started = AttemptEffectEnvelope::new(started);
    let inbox = WithdrawalInbox::with_commands(&scope, [(started.clone(), None)], [16; 4]);
    let runtime = inbox.runtime();
    let actor = inbox.registration().actor();
    assert_eq!(sources.transport.0.get(), inbox.source().get());
    let mut source = AttemptPumpSource::bind(
        runtime,
        inbox.registration(),
        inbox.source(),
        &parent,
        &payer,
        ConsumerId::new(1).unwrap(),
        None,
        None,
        Some(&original),
    )
    .unwrap();
    let position = source.prepay(&started).unwrap().unwrap();
    let ticket = inbox.command(&parent, action);
    let command = ticket.input;
    let mut job = source.bind_job(&ticket, position);
    let mut retirement = TransportRetirements::new(
        runtime.clone(),
        inbox.registration().clone(),
        handle.clone(),
        source.capacity(),
    );
    retirement
        .track(started, job.transport.take().unwrap())
        .unwrap_or_else(|_| panic!("original split Join"));
    handoff_actor_transport(&handle, job).unwrap_or_else(|_| panic!("original split handoff"));
    runtime
        .effect_completed(ticket)
        .unwrap_or_else(|_| panic!("original split handoff receipt"));
    runtime.retire_input(actor, command).unwrap();

    // The transport has neither written the original request nor delivered a receipt.
    let queued = effects
        .iter()
        .find(|effect| matches!(effect.body, EffectBody::SendBatch { .. }))
        .unwrap();
    let EffectBody::SendBatch { batch } = &queued.body else {
        unreachable!()
    };
    assert_eq!(batch.operations[0].kind(), OperationKind::CreationHeader);
    assert_eq!(batch.backend, node_execution.worker_process_id());
    assert!(
        effects
            .iter()
            .any(|effect| matches!(&effect.body,EffectBody::Port(port)
        if matches!(port.body,AttemptToLogicalBody::HeaderDispatch{send,..} if send==queued.id)))
    );
    let parked = step(sources.actor, AttemptInput::Timer, None);
    let parked = next(&mut step, parked);
    assert!(parked.effects.is_empty());
    assert_eq!(
        parked.selection,
        InputSelection::Prefer(sources.backend_source)
    );

    let (failed_input, observed) = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if closes.load(Ordering::SeqCst) == 1
                && let Some(report) = inbox.try_commit_next()
            {
                break report;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let ExecutorFact::PumpFailed {
        pump: original_pump,
        failure: first,
    } = &observed
    else {
        panic!("the original executor reports enumeration before close: {observed:?}");
    };
    assert_eq!(*original_pump, pump);
    let AttemptFailure::Host(first_host) = first else {
        panic!("the connector error stays in the original host record");
    };
    let first = first.clone();
    let reference = first_host.original;
    assert_eq!(reference.0.get(), action.get());
    assert_eq!(enumerations.load(Ordering::SeqCst), 1);
    assert!(!retirement.is_empty());
    assert!(!source.local_exited());
    assert!(!original.deliveries().producer_closed());
    let failed = step(
        sources.transport,
        AttemptInput::Executor(observed),
        Some(failed_input),
    );
    assert!(failed.stop_producing);
    source.core_consumed(runtime, &[failed_input]);
    assert_eq!(failed.round_result, Some(Err(first.clone())));
    let round = next(&mut step, failed);
    let mut terminal = None;
    for current in round.effects {
        match current.body {
            EffectBody::Port(port)
                if matches!(port.body, AttemptToLogicalBody::AttemptTerminal(_)) =>
            {
                terminal = Some(port);
            }
            EffectBody::Withdraw { effect } if effect == queued.id => {
                // No transport has started the retained request.
            }
            EffectBody::StopPump { pump: exact } if exact == pump => {
                original.request_stop();
            }
            EffectBody::ReleaseCreationPayload { task, .. } => {
                assert_eq!(task.query_execution_id(), execution);
            }
            other => {
                panic!("ordinary failure must publish without backend recovery: {other:?}")
            }
        }
    }
    let terminal = terminal
        .expect("ordinary terminal must publish while the original connector close is held");
    assert!(matches!(
        terminal.body,
        AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(ref held)) if held == &first
    ));
    assert_eq!(terminal.activation, activation);
    let selected = source.project_failure(reference).unwrap();
    let original_error = source.take_failure(reference).unwrap();
    assert!(matches!(
        original_error,
        OriginalHostFailure::Task(TaskExecutionError::SplitAssignment(
            SplitAssignmentSchedulerError::SourceEnumeration { .. }
        ))
    ));
    let canonical = novarocks_attempt::port_projection::project_attempt_message(
        &terminal,
        &mut |exact| (exact == reference).then(|| selected.clone()),
        &mut |_, _, _| None,
    )
    .unwrap();
    let novarocks_coordination_types::logical_port::AttemptToLogicalBody::AttemptTerminal(
        novarocks_coordination_types::logical_port::AttemptTerminal::Failed(terminal),
    ) = &canonical.body
    else {
        panic!("the original enumeration is a typed failure")
    };
    assert_eq!(terminal.input(), &selected);
    assert_eq!(selected.fact(), connector_resource_fact());
    assert_ne!(
        selected.fact(),
        QueryFailureReason::SplitAssignmentFailed.failure_fact()
    );
    assert_ne!(
        selected.fact().reason(),
        QueryFailureReason::BackendLost.failure_fact().reason()
    );
    assert_eq!(
        selected.detail().as_str(),
        "enumerating the connector split source failed"
    );
    assert!(!terminal.error().message().contains("opaque connector text"));
    assert_eq!(terminal.class(), AttemptFailureClass::ResourceGovernance);
    assert!(!retirement.is_empty());
    assert!(!source.local_exited());
    assert!(!original.deliveries().producer_closed());

    let wake = retirement.host_waker();
    let mut payloads = NoPayloads;
    assert!(
        source
            .progress_split(
                false,
                true,
                false,
                true,
                &mut payloads,
                &handle,
                &wake,
                drop
            )
            .unwrap()
    );
    assert!(!source.local_exited());
    release.open();
    let mut profiles = 0;
    let mut finishes = 0;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !source.is_drained() || !retirement.is_empty() {
            while let Some(turn) = runtime.claim_host_actor() {
                let original = retirement.progress(&turn, 4, |action, event| {
                    source
                        .transport_event(action, event)
                        .unwrap_or_else(|error| std::panic::resume_unwind(error));
                });
                let progress = source.progress(false, true, true, 4, true, drop);
                turn.release(original.more || progress.more).unwrap();
            }
            while let Some((envelope, input)) = inbox.try_commit_envelope() {
                assert_eq!(envelope.source, inbox.source());
                match input {
                    AttemptInput::Executor(ExecutorFact::SplitProfile {
                        pump: exact,
                        observation: SplitDiagnosticObservation::Failed,
                    }) => {
                        assert_eq!(envelope.class, InputClass::Ordinary);
                        assert_eq!(exact, pump);
                        profiles += 1;
                    }
                    AttemptInput::Executor(ExecutorFact::PumpFinished {
                        pump: exact,
                        result: Err(ref held),
                    }) => {
                        assert_eq!(envelope.class, InputClass::Lifecycle);
                        assert_eq!(exact, pump);
                        assert_eq!(held, &first);
                        finishes += 1;
                    }
                    other => {
                        panic!("unexpected split callback after the selected failure: {other:?}")
                    }
                }
                source.core_consumed(runtime, &[envelope.input]);
                retirement.original_input_progress();
            }
            if source.has_split_work() {
                source
                    .progress_split(
                        false,
                        true,
                        profiles == 1 && finishes == 1,
                        true,
                        &mut payloads,
                        &handle,
                        &wake,
                        drop,
                    )
                    .unwrap();
            }
            source.progress(false, true, profiles == 1 && finishes == 1, 4, true, drop);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!((profiles, finishes), (1, 1));
    assert_eq!(enumerations.load(Ordering::SeqCst), 1);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert!(original.deliveries().producer_closed());
    assert_eq!(terminal.input(), &selected);
    assert!(matches!(original_error, OriginalHostFailure::Task(_)));

    parent.body_exited().unwrap();
    parent.captures_exited().unwrap();
    payer.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 32).unwrap();
    assert!(scope.join_ready().unwrap());
    runtime.close_actor_admission(actor).unwrap();
    while let Some(turn) = runtime.claim_host_actor() {
        turn.release(false).unwrap();
    }
    runtime.seal_actor(actor).unwrap();
    inbox.finish();
    ledger.remove_scope(scope.id()).unwrap();
    assert!(ledger.is_empty());
    drop(original);
    data.shutdown_connector_io_until(std::time::Instant::now() + std::time::Duration::from_secs(5))
        .await
        .unwrap();
}
