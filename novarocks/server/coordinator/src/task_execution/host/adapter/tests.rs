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
use crate::task_execution::host::observations::{
    ObservationBudget,
    tests::{Bank, ManualClock},
};
use crate::task_execution::host::port::root_control::RootControlRequests;
use crate::task_execution::intent::OperationAcknowledgement;
use novarocks_attempt::start::OperationSize;
use novarocks_attempt::{
    config::{CoordinationBudgets, FrozenTransportLimits},
    effect::Publication,
    ids::IdSeed,
    input::PublicationApplied,
    start::{
        AttemptSources, FrozenAttemptPlan, FrozenCreation, FrozenHeader, FrozenTask,
        FrozenTaskGraph, PayloadRef,
    },
};
use novarocks_control_runtime::{causal_input::CausalInputObligation, transaction::RuntimeLedger};
use novarocks_control_runtime_core::scope::WorkKind;
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    owned_storage::{OwnedSlotKind, OwnedSlotNeed},
    scope::WorkAdmission,
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivation, AttemptActivationIdentity, AttemptCompletionPolicy,
    AttemptLifecyclePolicy,
};
use novarocks_execution_types::OperationKind;
use std::num::NonZeroUsize;

pub(crate) fn start() -> AttemptStart {
    let graph = crate::task_execution::tests::unstarted_chain_graph();
    let root = graph.root_identity();
    let original = graph.task(root.task_id()).unwrap();
    let node_execution = original.node_execution();
    let activation = AttemptActivationIdentity::from_parts(92, root.query_execution_id(), 1);
    let coordination = CoordinationBudgets::DEFAULT;
    let source = |id| AttemptSourceId(positive(id));
    AttemptStart {
        activation: AttemptActivation {
            identity: activation,
            policy: AttemptLifecyclePolicy {
                completion: AttemptCompletionPolicy::AcceptedRootSuccessSeal,
                retain_diagnostics: false,
                observe_task_summaries: false,
            },
        },
        plan: FrozenAttemptPlan {
            graph: FrozenTaskGraph {
                root,
                tasks: [(
                    root.task_id(),
                    FrozenTask {
                        identity: root,
                        node_execution,
                        fragment_id: original.fragment_id(),
                        split_plan_nodes: Box::new([]),
                        creation: FrozenCreation {
                            resource: PayloadRef(positive(1)),
                            size: OperationSize {
                                request: 256,
                                reply: 256,
                            },
                        },
                    },
                )]
                .into(),
                stages: [(root.stage_id(), Box::<[_]>::from([root]))].into(),
                edges: Default::default(),
            },
            writers: Default::default(),
            summary_sources: Default::default(),
            wait_caps: novarocks_execution_types::OperationWaitCaps::DEFAULT,
            max_error_duration: Duration::from_secs(20),
            statement_deadline: None,
            headers: [(
                node_execution,
                FrozenHeader {
                    material: PayloadRef(positive(2)),
                    size: OperationSize {
                        request: 256,
                        reply: 256,
                    },
                    has_runtime_filter: false,
                },
            )]
            .into(),
            coordination,
            transport: {
                let limits = novarocks_rpc_codec::TransportBudget::DEFAULT.message_limits();
                let field = |control| {
                    let method = crate::rpc::task_transport::wire::apply_method(control);
                    novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(
                        crate::rpc::transport::apply_response_limit(limits, method),
                    )
                };
                FrozenTransportLimits {
                    ordinary_request_max_bytes: limits.request_max_bytes(false),
                    ordinary_response_max_bytes: limits.response_max_bytes(false),
                    control_request_max_bytes: limits.request_max_bytes(true),
                    control_response_max_bytes: limits.response_max_bytes(true),
                    ordinary_response_limit_field_bytes: field(false),
                    control_response_limit_field_bytes: field(true),
                }
            },
            retry: Default::default(),
            pumps: Box::new([]),
            require_all_task_terminals: false,
        },
        ids: IdSeed::new(1, 100),
        initial_now: MonotonicInstant::from_origin(Duration::ZERO),
        sources: AttemptSources {
            actor: source(1),
            owner: source(1),
            publication: source(2),
            process: source(4),
            backend_source: source(5),
            observation: source(6),
            membership: source(8),
            subscription: source(9),
            transport: source(10),
            mailbox: [8; 4],
        },
        observe_dev_root: false,
        observe_lifecycle_diagnostics: false,
    }
}

/// Start the real protocol, acknowledging only the emitted original requests.
/// The returned subscriptions are selected by Core after header acceptance.
pub(crate) fn confirmed_streams(
    core: &mut novarocks_attempt::Core,
    sources: AttemptSources,
    now: MonotonicInstant,
) -> std::collections::BTreeMap<novarocks_execution_types::NodeExecutionRef, NonZeroU64> {
    installed_streams(core, sources, now, None)
}
pub(crate) fn installed_streams(
    core: &mut novarocks_attempt::Core,
    sources: AttemptSources,
    now: MonotonicInstant,
    record: Option<&mut crate::task_execution::host::publication::PublicationRecord>,
) -> std::collections::BTreeMap<novarocks_execution_types::NodeExecutionRef, NonZeroU64> {
    observe_installed_streams(core, sources, now, record, |_, _| {})
}

pub(crate) fn observe_installed_streams(
    core: &mut novarocks_attempt::Core,
    sources: AttemptSources,
    now: MonotonicInstant,
    mut record: Option<&mut crate::task_execution::host::publication::PublicationRecord>,
    mut opened: impl FnMut(AttemptActionId, Arc<novarocks_attempt::observation::SubscriptionRequest>),
) -> std::collections::BTreeMap<novarocks_execution_types::NodeExecutionRef, NonZeroU64> {
    use novarocks_attempt::{
        AttemptCore,
        effect::{OperationIntent, Publication, TaskDomainIntent},
        input::{
            AckPayload, AttemptInputClaim, AttemptInputId, OperationObservation, OperationReply,
            OperationReplyResult,
        },
        port_output::AttemptToLogicalBody,
    };
    use novarocks_execution_types::{
        CreateTaskReceipt, NodeExecutionReceipt, NodeExecutionState, OperationOutcome,
        TaskDomainReceipt, TaskStatus, UpdateTaskReceipt, operation::OperationResult,
    };
    let mut streams = std::collections::BTreeMap::new();
    let mut queue =
        std::collections::VecDeque::from([(sources.actor, AttemptInput::StartProtocol)]);
    let mut sequence = 1_000_000u64;
    while let Some((source, input)) = queue.pop_front() {
        sequence += 1;
        let step = core
            .handle(
                now,
                AttemptInputClaim {
                    source,
                    input: AttemptInputId(positive(sequence)),
                    backend_cut: None,
                    selected_cut: None,
                },
                input,
            )
            .unwrap();
        assert!(!step.stop_producing, "{step:?}");
        assert!(
            step.round_result.as_ref().is_none_or(Result::is_ok),
            "{step:?}"
        );
        for effect in step.effects {
            let applied = match effect.body {
                EffectBody::SendBatch { batch } => {
                    queue.push_back((
                        sources.transport,
                        AttemptInput::Executor(ExecutorFact::SendStarted {
                            effect: effect.id,
                            started_at: now,
                        }),
                    ));
                    for op in batch.operations.iter() {
                        let acknowledgement = match op {
                            OperationIntent::CreationHeader { node_execution, .. } => {
                                AckPayload::NodeExecution(NodeExecutionReceipt::new(
                                    *node_execution,
                                    NodeExecutionState::Active,
                                ))
                            }
                            OperationIntent::CreateTask { identity, .. } => {
                                AckPayload::Create(Box::new(CreateTaskReceipt::new(
                                    *identity,
                                    TaskStatus::created(*identity),
                                )))
                            }
                            OperationIntent::UpdateTask {
                                identity, domain, ..
                            } => {
                                let receipt = match domain.as_ref() {
                                    TaskDomainIntent::OpenExchangeEdges { edges } => {
                                        TaskDomainReceipt::OpenExchangeEdges {
                                            opened: edges.clone(),
                                        }
                                    }
                                    TaskDomainIntent::CloseExchangeDestination { destinations } => {
                                        TaskDomainReceipt::CloseExchangeDestination {
                                            destinations: destinations.clone(),
                                        }
                                    }
                                    other => panic!(
                                        "no split or dynamic input exists in the frozen preinstalled prefix: {other:?}"
                                    ),
                                };
                                AckPayload::Update(UpdateTaskReceipt::new(*identity, receipt))
                            }
                            other => panic!(
                                "unexpected operation during initial subscriptions: {other:?}"
                            ),
                        };
                        let reply = OperationReply {
                            operation_id: op.operation_id(),
                            kind: op.kind(),
                            result: OperationReplyResult::Worker(OperationResult::Verdict {
                                outcome: OperationOutcome::Accepted,
                                detail: None,
                                acknowledgement: Some(acknowledgement),
                            }),
                        };
                        queue.push_back((
                            sources.backend_source,
                            AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
                                generation: effect.id,
                                reply_contract_violation: false,
                                reply,
                            })),
                        ));
                    }
                    continue;
                }
                EffectBody::OpenSubscription(request) => {
                    assert!(
                        streams
                            .insert(request.node_execution, request.generation)
                            .is_none()
                    );
                    opened(effect.id, request);
                    continue;
                }
                EffectBody::Publish(publication) if record.is_some() => record
                    .as_deref_mut()
                    .unwrap()
                    .publish(&publication, None)
                    .unwrap(),
                EffectBody::Publish(Publication::ProtocolBatch(_)) => {
                    PublicationApplied::ProtocolBatch { published: true }
                }
                EffectBody::Port(port)
                    if matches!(port.body, AttemptToLogicalBody::RootStatus(_)) =>
                {
                    PublicationApplied::RootStatus
                }
                EffectBody::Publish(Publication::Counter(_)) => PublicationApplied::Counter,
                EffectBody::Port(port)
                    if matches!(port.body, AttemptToLogicalBody::HeaderDispatch { .. }) =>
                {
                    continue;
                }
                EffectBody::ReleaseCreationPayload { .. } => continue,
                other => panic!("unexpected initial subscription effect: {other:?}"),
            };
            queue.push_front((
                sources.publication,
                AttemptInput::Executor(ExecutorFact::PublicationApplied {
                    effect: effect.id,
                    result: Ok(applied),
                }),
            ));
        }
    }
    assert!(!streams.is_empty());
    streams
}

#[test]
fn original_runtime_commits_complete_batch_and_projects_isolated_failure() {
    let runtime = ActorRuntime::<CoordinatorActor>::new();
    let ledger = RuntimeLedger::new(ResourceVector::default());
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let reserve = |kind| {
        scope
            .reserve_next(
                generation,
                ReservationResources::for_work(ResourceVector::default()),
                kind,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(kind)
            .unwrap()
    };
    let (mut failure_work, mut failure_capacity) = reserve(WorkKind::Cleanup);
    let (mut original_work, mut original_capacity) = reserve(WorkKind::Settlement);
    original_work.start().unwrap();
    let control_scope = ledger.open_scope_next(None, generation).unwrap();
    let logical_actor = ActorId::new(31).unwrap();
    struct OriginalLogicalOwner;
    impl crate::control_runtime::actor::TestActor for OriginalLogicalOwner {
        fn handle(
            &mut self,
            _: Tick,
            _: novarocks_control_runtime_core::mailbox::InputEnvelope,
            _: CoordinatorInput,
            _: &mut novarocks_control_runtime::actor::ActorStep<'_, CoordinatorEffect>,
        ) {
            panic!("this exact passive LP registration receives no fixture business input");
        }
    }
    let logical = runtime
        .register_bound(
            logical_actor,
            control_scope.clone(),
            CoordinatorActor::Test(Box::new(OriginalLogicalOwner)),
            ActorConfig {
                mailbox: [8; 4],
                max_batches: 1,
                max_effects_per_step: 1,
                max_dependencies_per_effect: 1,
                turn_budget: 8,
                max_step_work: 1,
            },
        )
        .unwrap_or_else(|_| panic!("original distinct LP registration"));
    let mut start = start();
    start.sources.owner = AttemptSourceId(NonZeroU64::new(logical_actor.get()).unwrap());
    let members: Arc<[FrozenMember]> = start
        .plan
        .headers
        .keys()
        .map(|node_execution| FrozenMember {
            node_execution: *node_execution,
            endpoint: novarocks_execution_types::RuntimeEndpoint::new("127.0.0.1", 19091).unwrap(),
            observation: None,
        })
        .collect();
    let activation = start.activation.identity;
    let root = start.plan.graph.root;
    let sources = start.sources;
    let max_step_work = 1;
    let mut registered = AttemptActor::register(
        &runtime,
        start,
        &members,
        scope.clone(),
        ActorConfig {
            mailbox: sources.mailbox,
            max_batches: 8,
            max_effects_per_step: 1,
            max_dependencies_per_effect: 1,
            turn_budget: 4 * (max_step_work + 1),
            max_step_work,
        },
        &failure_work,
    )
    .unwrap();
    let registration = registered.original.clone();
    let actor = registration.actor();
    let membership = registered
        .bind_membership(&runtime, &original_work)
        .unwrap()
        .target;
    assert!(membership.registration.same_registration(&registration));
    assert!(Arc::ptr_eq(&membership.members, &members));
    assert!(matches!(
        registered.bind_membership(&runtime, &original_work),
        Err(AttemptRegistrationError::InvalidConfig(_))
    ));
    assert!(
        runtime
            .standing_input_inventory(actor, None, 8)
            .unwrap()
            .iter()
            .any(|row| row.source == runtime_source(sources.membership)
                && row.class == InputClass::Ordinary
                && row.in_flight.is_none())
    );
    let mut original = CausalInputObligation::reserve_admitted(
        &runtime,
        &registration,
        actor,
        InputClass::Lifecycle,
        &original_work,
    )
    .unwrap();
    let author = original.event_author().unwrap();
    registered
        .bind(AttemptEffectAuthors {
            business: author.clone(),
            publication: author.clone(),
            reply: author.clone(),
            cleanup: author.clone(),
            settlement: author,
        })
        .unwrap();

    let budget = ObservationBudget {
        queued_frames: 1,
        total_positions: 3,
        max_frame_bytes: 2048,
        control_bytes: 512,
        total_bytes: 2560,
    };
    let (mut observation_work, mut observation_capacity) = scope
        .reserve_next(
            generation,
            ReservationResources::new(
                ResourceVector::default(),
                OwnedSlotNeed {
                    work_headers: 1,
                    inputs: budget.total_positions,
                    ..Default::default()
                },
            ),
            WorkKind::Cleanup,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    observation_work.start().unwrap();
    let positions = (0..budget.total_positions)
        .map(|_| {
            let mut slot = observation_capacity
                .take_position(OwnedSlotKind::Input)
                .unwrap();
            slot.bind().unwrap();
            slot
        })
        .collect();
    let lookalike =
        RootControlBinding::for_registered_source(registration.clone(), activation, root).unwrap();
    assert!(!registered.root_control_binding().same_original(&lookalike));
    let pool = Bank::make(budget, positions, registered.root_control_binding().clone());
    let clock = Arc::new(ManualClock::default());
    let inventory = || runtime.standing_input_inventory(actor, None, 16).unwrap();
    let before = inventory();
    let (mut root_control_work, mut root_control_capacity) = control_scope
        .reserve_next(
            generation,
            ReservationResources::work_only(),
            WorkKind::Settlement,
            WorkAdmission::External,
        )
        .unwrap()
        .bind(WorkKind::Settlement)
        .unwrap();
    root_control_work.start().unwrap();
    let mut bind = |source: Arc<dyn ObservationSourcePool>| {
        registered.bind_observations(
            &runtime,
            &observation_work,
            &root_control_work,
            source,
            clock.clone(),
            Waker::noop().clone(),
        )
    };
    pool.refuse_metadata_once();
    assert!(matches!(bind(pool.clone()), Err(ObservationError::Budget)));
    assert_eq!(inventory(), before);
    let observations = bind(pool.clone()).unwrap();
    assert!(matches!(bind(pool.clone()), Err(ObservationError::Busy)));
    let [lifecycle, control] = observations.standing_ids().map(|id| {
        inventory()
            .into_iter()
            .find(|row| row.standing_input_id == id)
            .unwrap()
    });
    assert_eq!(lifecycle.source, runtime_source(sources.observation));
    assert_eq!(control.source, lifecycle.source);
    assert_eq!(lifecycle.class, InputClass::Lifecycle);
    assert_eq!(control.class, InputClass::Control);

    let before_progress = inventory();
    let read_progress = registered
        .bind_read_progress(&runtime, &observation_work, None)
        .unwrap();
    assert!(
        read_progress
            .keys()
            .eq(members.iter().map(|member| &member.node_execution))
    );
    let progress_positions: Vec<_> = inventory()
        .into_iter()
        .filter(|row| !before_progress.contains(row))
        .collect();
    assert_eq!(progress_positions.len(), members.len());
    assert!(progress_positions.iter().all(|row| {
        row.source == runtime_source(sources.subscription) && row.class == InputClass::Ordinary
    }));
    assert!(matches!(
        registered.bind_read_progress(&runtime, &observation_work, None),
        Err(ObservationError::Busy)
    ));
    for role in read_progress.values() {
        role.close_after_exit().unwrap();
    }

    let before_owner_controls = inventory();
    assert!(
        registered
            .prepare_port_controls(&runtime, &registration, &original_work)
            .is_err(),
        "the AP itself cannot substitute the frozen distinct logical owner"
    );
    assert_eq!(inventory(), before_owner_controls);
    let mut owner_controls = registered
        .prepare_port_controls(&runtime, &logical, &original_work)
        .unwrap();
    let owner_controls_inventory: Vec<_> = inventory()
        .into_iter()
        .filter(|row| !before_owner_controls.contains(row))
        .collect();
    assert_eq!(owner_controls_inventory.len(), 2);
    assert!(
        owner_controls_inventory
            .iter()
            .all(|row| row.source == logical.actor())
    );
    assert_eq!(
        owner_controls_inventory
            .iter()
            .filter(|row| row.class == InputClass::Control)
            .count(),
        2
    );
    assert_eq!(
        owner_controls_inventory
            .iter()
            .filter(|row| row.class == InputClass::Ordinary)
            .count(),
        0
    );
    assert!(
        registered
            .prepare_port_controls(&runtime, &logical, &original_work)
            .is_err()
    );

    let before_abort_route = inventory();
    let abort_ingress = registered
        .prepare_port_abort(&runtime, &logical, &original_work)
        .unwrap();
    let abort_positions: Vec<_> = inventory()
        .into_iter()
        .filter(|row| !before_abort_route.contains(row))
        .collect();
    assert_eq!(abort_positions.len(), members.len());
    assert!(
        abort_positions
            .iter()
            .all(|row| row.source == logical.actor() && row.class == InputClass::Control)
    );
    assert!(
        registered
            .prepare_port_abort(&runtime, &logical, &original_work)
            .is_err()
    );

    let post = |input: AttemptInput| CoordinatorInput::Attempt(Box::new(input));
    let mut startup = registered
        .reserve_standing(&runtime, actor, InputClass::Lifecycle, &original_work)
        .unwrap();
    let bootstrap = startup
        .fill(CoordinatorInput::AttemptStartup(StartupInput::Bootstrap))
        .unwrap();
    assert_eq!(startup.in_flight().unwrap(), Some(bootstrap));
    assert!(runtime.poll_one(Tick(1)).unwrap());
    for (_, input) in runtime.committed_batches(actor, None, 8).unwrap() {
        runtime.retire_input(actor, input).unwrap();
    }

    let initial = startup
        .fill(CoordinatorInput::AttemptStartup(
            StartupInput::StartProtocol,
        ))
        .unwrap();
    assert!(runtime.poll_one(Tick(1)).unwrap());
    let initial_batch = runtime.committed_effects(actor, initial).unwrap();
    assert_eq!(
        initial_batch.len(),
        2,
        "the publication and its processing notice must both fit"
    );
    let mut publication = None;
    for (descriptor, _) in initial_batch {
        let ticket = runtime.take_effect(actor, initial, descriptor.id).unwrap();
        if matches!(ticket.effect, CoordinatorEffect::AttemptNotice(_)) {
            runtime.effect_completed(ticket).unwrap();
        } else {
            assert!(publication.replace(ticket).is_none());
        }
    }
    let publication = publication.expect("initial protocol publication");
    let CoordinatorEffect::Attempt(effect) = &publication.effect else {
        panic!("expected the original Core publication");
    };
    assert!(matches!(
        effect.protocol.body,
        EffectBody::Publish(Publication::ProtocolBatch(_))
    ));
    assert_eq!(publication.descriptor.work, original_work.reference());
    let effect = effect.protocol.id;
    let input = publication.input;
    runtime.effect_completed(publication).unwrap();
    runtime.retire_input(actor, input).unwrap();
    assert_eq!(runtime.advance_time(Tick(1), 1).unwrap(), 0);
    assert!(
        !runtime.poll_one(Tick(1)).unwrap(),
        "handoff does not complete the original publisher"
    );

    let applied = runtime
        .reserve_admitted_input(
            actor,
            runtime_source(sources.publication),
            InputClass::Lifecycle,
            &original_work,
        )
        .unwrap()
        .fill(post(AttemptInput::Executor(
            ExecutorFact::PublicationApplied {
                effect,
                result: Ok(PublicationApplied::ProtocolBatch { published: true }),
            },
        )))
        .unwrap();
    assert!(runtime.poll_one(Tick(1)).unwrap());
    let batch = runtime.committed_effects(actor, applied).unwrap();
    assert!(batch.len() >= 3);
    let mut dispatch = None;
    let mut header_send = false;
    for (descriptor, _) in batch {
        let effect = runtime.take_effect(actor, applied, descriptor.id).unwrap();
        if let CoordinatorEffect::Attempt(original) = &effect.effect {
            match &original.protocol.body {
                EffectBody::Port(port)
                    if matches!(
                        port.body,
                        novarocks_attempt::port_output::AttemptToLogicalBody::HeaderDispatch { .. }
                    ) =>
                {
                    dispatch = Some(descriptor.id)
                }
                EffectBody::SendBatch { batch } if batch.header().is_some() => {
                    assert_eq!(descriptor.dependencies, vec![dispatch.unwrap()]);
                    header_send = true;
                }
                _ => {}
            }
        }
        let receipt = runtime.effect_completed_with_receipt(effect).unwrap();
        runtime.acknowledge_completed_effect(&receipt).unwrap();
    }
    assert!(header_send);
    runtime.retire_input(actor, applied).unwrap();

    let wrong = runtime
        // This exact registered LP source is wrong for StartProtocol and
        // therefore still exercises actual isolated Core failure.
        .reserve_admitted_input(actor, logical.actor(), InputClass::Control, &original_work)
        .unwrap()
        .fill(post(AttemptInput::StartProtocol))
        .unwrap();
    let key = SendKey {
        operation: novarocks_execution_types::testkit::task_operation_id(),
        generation: AttemptActionId::new(NonZeroU64::MIN),
    };
    let mut receipt = registered
        .reserve_backend_receipt(&runtime, &original_work, key, OperationKind::CreateTask)
        .unwrap();
    let original_ack =
        OperationAcknowledgement::transport_unknown(key.operation, OperationKind::CreateTask);
    receipt
        .record(key, original_ack.clone(), false, None)
        .unwrap();
    assert!(
        runtime
            .standing_input_inventory(actor, None, 16)
            .unwrap()
            .iter()
            .any(|row| {
                row.source == runtime_source(sources.backend_source)
                    && row.class == InputClass::Lifecycle
                    && row.in_flight.is_none()
            })
    );
    assert!(runtime.poll_one(Tick(1)).unwrap());
    assert!(runtime.snapshot(actor).unwrap().failed);
    assert!(matches!(
        receipt.submit(None),
        Err(ActorTurnError::ActorFailed)
    ));
    let failed = runtime.take_failure_payload(actor).unwrap();
    assert!(failed.is_some());
    let actions: Vec<_> = runtime
        .committed_batches(actor, None, 8)
        .unwrap()
        .into_iter()
        .flat_map(|(_, input)| {
            runtime
                .committed_effects(actor, input)
                .unwrap()
                .into_iter()
                .map(move |(effect, _)| (input, effect))
        })
        .collect();
    let [(input, descriptor)] = actions.as_slice() else {
        panic!("only one effect from immutable failure authority");
    };
    let cleanup = runtime.take_effect(actor, *input, descriptor.id).unwrap();
    runtime.validate_failure_effect_ticket(&cleanup).unwrap();
    assert_eq!(cleanup.descriptor.work, failure_work.reference());
    assert!(matches!(&cleanup.effect, CoordinatorEffect::OwnerFailed {
        scope: original_scope, generation: failed, failed_input,
    } if *original_scope == scope.id() && *failed != generation && failed_input.input == wrong));
    failure_work
        .start_in_generation(cleanup.generation)
        .unwrap();
    {
        let session = runtime.claim_failure_publication(&cleanup).unwrap();
        assert!(session.registration().same_registration(&registration));
        assert_eq!(session.generation(), cleanup.generation);
    }
    runtime.effect_completed(cleanup).unwrap();
    runtime.retire_input(actor, *input).unwrap();
    runtime.retire_input(actor, wrong).unwrap();
    assert!(
        runtime.remove_actor(actor).is_err(),
        "handoff does not prove the Work exit"
    );

    original_work.body_exited().unwrap();
    original_work.captures_exited().unwrap();
    let std::task::Poll::Ready(Some(retained)) = receipt.retire_ready_after_exit().unwrap() else {
        panic!("the failure owner retains the raw acknowledgement");
    };
    assert_eq!(retained.original, original_ack);
    assert!(
        matches!(retained.unpublished, Some(CoordinatorInput::Attempt(input))
        if matches!(&*input, AttemptInput::Executor(ExecutorFact::Operation(observation))
            if observation.generation == key.generation))
    );
    use crate::task_execution::host::port::abort::AbortIngressRetirementProgress;
    let mut abort_retirement = abort_ingress.retirement();
    for _ in &*members {
        assert_eq!(
            abort_retirement.progress().unwrap(),
            AbortIngressRetirementProgress::Advanced
        );
    }
    assert_eq!(
        abort_retirement.progress().unwrap(),
        AbortIngressRetirementProgress::Complete
    );
    assert_eq!(
        abort_retirement.progress().unwrap(),
        AbortIngressRetirementProgress::Complete
    );
    drop(abort_retirement);
    drop(abort_ingress);
    startup.close_after_exit().unwrap();
    owner_controls.stop.close_after_exit().unwrap();
    owner_controls.convergence.close_after_exit().unwrap();
    let after_control_exit = inventory();
    assert!(
        owner_controls_inventory
            .iter()
            .chain(abort_positions.iter())
            .all(|closed| !after_control_exit
                .iter()
                .any(|live| live.standing_input_id == closed.standing_input_id)),
        "the exact original paid positions actually closed; no route facade supplies an exit"
    );
    membership.close_after_exit().unwrap();
    observation_work.body_exited().unwrap();
    observation_work.captures_exited().unwrap();
    observations.close_after_exit().unwrap();
    root_control_work.body_exited().unwrap();
    root_control_work.captures_exited().unwrap();
    root_control_capacity.finish().unwrap();
    control_scope.close_external().unwrap();
    control_scope.reap_ready(8).unwrap();
    runtime.remove_actor(logical.actor()).unwrap();
    ledger.remove_scope(control_scope.id()).unwrap();
    pool.retire_positions();
    original.close_after_exit().unwrap();
    failure_work.body_exited().unwrap();
    failure_work.captures_exited().unwrap();
    original_capacity.finish().unwrap();
    observation_capacity.finish().unwrap();
    failure_capacity.finish().unwrap();
    scope.close_external().unwrap();
    ledger.reap_scope_ready(scope.id(), 8).unwrap();
    while let Some(turn) = runtime.claim_host_actor() {
        turn.release(false).unwrap();
    }
    runtime.remove_actor(actor).unwrap();
    ledger.remove_scope(scope.id()).unwrap();
    assert!(runtime.is_empty() && ledger.is_empty());
}

#[test]
fn bound_observation_backing_waits_for_actual_strong_weak_and_progress_aliases() {
    use crate::task_execution::host::observations::{
        backing::OBSERVATION_BACKING_BYTES, credits::OBSERVATION_WINDOW_BYTES,
    };

    let runtime = ActorRuntime::<CoordinatorActor>::new();
    let budget = ObservationBudget::for_task_attempt();
    let quota = budget
        .byte_window()
        .unwrap()
        .checked_add(&ObservationBackingQuote::process_limit(budget, NonZeroUsize::MIN).unwrap())
        .unwrap();
    let ledger = RuntimeLedger::new(quota);
    let generation = Generation::new(1).unwrap();
    let scope = ledger.open_scope_next(None, generation).unwrap();
    let control_scope = ledger.open_scope_next(None, generation).unwrap();
    let reserve = |scope: &ScopeHandle, resources, kind| {
        scope
            .reserve_next(generation, resources, kind, WorkAdmission::External)
            .unwrap()
            .bind(kind)
            .unwrap()
    };
    let (mut failure, mut failure_capacity) =
        reserve(&scope, ReservationResources::work_only(), WorkKind::Cleanup);
    let start = start();
    let node_execution_refs = start
        .plan
        .headers
        .keys()
        .map(|node_execution| FrozenMember {
            node_execution: *node_execution,
            endpoint: novarocks_execution_types::RuntimeEndpoint::new("127.0.0.1", 19091).unwrap(),
            observation: None,
        })
        .collect();
    let max_step_work = 1;
    let config = ActorConfig {
        mailbox: start.sources.mailbox,
        max_batches: 8,
        max_effects_per_step: 1,
        max_dependencies_per_effect: 1,
        turn_budget: 4 * (max_step_work + 1),
        max_step_work,
    };
    let mut attempt = AttemptActor::register(
        &runtime,
        start,
        &node_execution_refs,
        scope.clone(),
        config,
        &failure,
    )
    .unwrap();
    let actor = attempt.original.actor();
    let requests = RootControlRequests::new(attempt.root_control_binding().clone());
    let resources =
        AttemptActorRegistration::observation_resources(node_execution_refs.len()).unwrap();
    let bytes = resources.quota.get(OBSERVATION_BACKING_BYTES);
    let (mut work, mut positions) = reserve(&scope, resources, WorkKind::Settlement);
    let (mut root_work, mut root_capacity) = reserve(
        &control_scope,
        ReservationResources::work_only(),
        WorkKind::Settlement,
    );
    work.start().unwrap();
    root_work.start().unwrap();
    let ingress = attempt
        .bind_observation_source(
            &runtime,
            ObservationSourceBacking {
                budget,
                work: &work,
                positions: &mut positions,
            },
            &root_work,
            &requests,
            Arc::new(ManualClock::default()),
            Waker::noop().clone(),
        )
        .unwrap();
    let usage = || {
        ledger
            .try_capacity_dimensions([OBSERVATION_WINDOW_BYTES, OBSERVATION_BACKING_BYTES])
            .unwrap()
            .unwrap()
            .used
    };
    assert_eq!(usage(), [budget.total_bytes as u64, bytes]);
    assert!(positions.resources().unwrap().is_empty());

    let extra = ingress.clone();
    let weak = ingress.weak();
    let progress = attempt.read_progress_roles.as_ref().unwrap()[0].clone();
    ingress.close_after_exit().unwrap();
    assert_eq!(usage(), [0, bytes]);
    drop(attempt);
    drop(ingress);
    assert!(weak.upgrade().is_some());
    drop(extra);
    assert!(weak.upgrade().is_none());
    assert_eq!(usage(), [0, bytes]);
    drop(weak);
    assert_eq!(usage(), [0, bytes]);
    drop(progress);
    assert_eq!(usage(), [0, 0]);
    drop(requests);

    failure.start().unwrap();
    for (work, reservation) in [
        (&mut failure, &mut failure_capacity),
        (&mut work, &mut positions),
        (&mut root_work, &mut root_capacity),
    ] {
        work.body_exited().unwrap();
        work.captures_exited().unwrap();
        reservation.finish().unwrap();
    }
    for original in [&scope, &control_scope] {
        original.close_external().unwrap();
        original.reap_ready(8).unwrap();
    }
    while let Some(turn) = runtime.claim_host_actor() {
        turn.release(false).unwrap();
    }
    runtime.remove_actor(actor).unwrap();
    ledger.remove_scope(scope.id()).unwrap();
    ledger.remove_scope(control_scope.id()).unwrap();
    assert!(runtime.is_empty() && ledger.is_empty());
}

mod owner_control;

#[test]
fn original_creation_and_response_limits_precede_freezing_the_input() {
    use crate::task_execution::{
        creation::tests::deployment_freezes_on_this_thread, tests::unstarted_chain_graph,
    };
    use novarocks_attempt::error::{CapacityBound, TaskExecutionError};
    let before = deployment_freezes_on_this_thread();
    let mut start = start();
    let mut next = NonZeroU64::new(10).unwrap();
    let (graph, creations) = unstarted_chain_graph()
        .into_attempt_graph(
            &mut next,
            start.plan.wait_caps.for_kind(OperationKind::CreateTask),
        )
        .unwrap();
    assert_eq!(graph.tasks.len(), creations.len());

    let original = *start.plan.headers.values().next().unwrap();
    let node_execution = graph.tasks[&graph.root.task_id()].node_execution;
    start.activation.identity =
        AttemptActivationIdentity::from_parts(92, graph.root.query_execution_id(), 1);
    start.plan.headers = [(node_execution, original)].into();
    start.plan.graph = graph;
    let transport = &mut start.plan.transport;
    let request = start
        .plan
        .graph
        .tasks
        .values()
        .map(|task| task.creation.size.request)
        .max()
        .unwrap()
        .max(original.size.request)
        + transport.ordinary_response_limit_field_bytes;
    let reply = start
        .plan
        .graph
        .tasks
        .values()
        .map(|task| task.creation.size.reply)
        .max()
        .unwrap()
        .max(original.size.reply);
    transport.ordinary_request_max_bytes = request;
    transport.ordinary_response_max_bytes = reply;
    let first_dispatch = |start: AttemptStart| {
        let sources = start.sources;
        let mut core = <Core as AttemptCore>::new(
            start,
            crate::task_execution::manifest_projection::price_task,
        )
        .unwrap();
        let mut step = |source, sequence, input| {
            core.handle(
                MonotonicInstant::from_origin(Duration::ZERO),
                AttemptInputClaim {
                    source,
                    input: AttemptInputId(positive(sequence)),
                    backend_cut: None,
                    selected_cut: None,
                },
                input,
            )
            .unwrap()
        };
        let initial = step(sources.actor, 1, AttemptInput::StartProtocol);
        assert!(
            !initial
                .effects
                .iter()
                .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
        );
        let effect = initial
            .effects
            .iter()
            .find(|e| matches!(e.body, EffectBody::Publish(Publication::ProtocolBatch(_))))
            .unwrap()
            .id;
        step(
            sources.publication,
            2,
            AttemptInput::Executor(ExecutorFact::PublicationApplied {
                effect,
                result: Ok(PublicationApplied::ProtocolBatch { published: true }),
            }),
        )
    };
    for (actual, is_reply) in [(request, false), (reply, true)] {
        let mut invalid = crate::task_execution::host::adapter::tests::start();
        invalid.activation.identity = start.activation.identity;
        invalid.plan = start.plan.clone();
        if is_reply {
            invalid.plan.transport.ordinary_response_max_bytes -= 1;
        } else {
            invalid.plan.transport.ordinary_request_max_bytes -= 1;
        }
        let refused = first_dispatch(invalid);
        assert!(refused.stop_producing);
        assert!(
            !refused
                .effects
                .iter()
                .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
        );
        let Some(Err(AttemptFailure::TaskProtocol(failure))) = refused.round_result else {
            panic!("the indivisible original method must fail before dispatch")
        };
        assert_eq!(
            *failure,
            TaskExecutionError::Capacity(CapacityBound::OperationBytes {
                actual,
                limit: actual - 1
            })
        );
    }
    let accepted = first_dispatch(start);
    assert!(
        accepted
            .effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
    );
    assert_eq!(before, deployment_freezes_on_this_thread());
    drop(creations);
}

#[test]
fn ordered_root_receipt_and_original_deadline_failure_have_independent_actions() {
    use novarocks_coordination_types::{AttemptRequestToken, LogicalToAttempt};
    let start = start();
    let activation = start.activation.identity;
    let sources = start.sources;
    let deadline = start.plan.max_error_duration;
    let mut core = <Core as AttemptCore>::new(
        start,
        crate::task_execution::manifest_projection::price_task,
    )
    .unwrap();
    let mut input = |at, source, sequence, value| {
        core.handle(
            MonotonicInstant::from_origin(at),
            AttemptInputClaim {
                source,
                input: AttemptInputId(positive(sequence)),
                backend_cut: None,
                selected_cut: None,
            },
            value,
        )
        .unwrap()
    };
    let initial = input(
        Duration::ZERO,
        sources.actor,
        1,
        AttemptInput::StartProtocol,
    );
    let effect = initial
        .effects
        .iter()
        .find(|item| {
            matches!(
                item.body,
                EffectBody::Publish(Publication::ProtocolBatch(_))
            )
        })
        .unwrap()
        .id;
    let sent = input(
        Duration::ZERO,
        sources.publication,
        2,
        AttemptInput::Executor(ExecutorFact::PublicationApplied {
            effect,
            result: Ok(PublicationApplied::ProtocolBatch { published: true }),
        }),
    );
    assert!(
        sent.effects.iter().any(
            |item| matches!(&item.body,EffectBody::SendBatch{batch} if batch.header().is_some())
        )
    );
    let mut expired = input(
        deadline,
        sources.observation,
        3,
        AttemptInput::Port(LogicalToAttempt {
            activation,
            body: LogicalToAttemptBody::SealRequest {
                token: AttemptRequestToken::new(positive(92)),
            },
        }),
    );
    let expected = expired
        .round_result
        .as_ref()
        .unwrap()
        .as_ref()
        .unwrap_err()
        .clone();
    let [
        Some((root, CoordinatorEffect::AttemptRootControlProcessed(processed))),
        Some((failure, CoordinatorEffect::AttemptNotice(notice))),
    ] = step_notices(&mut expired)
    else {
        panic!("the ordered barrier and the simultaneous operation expiry each need a report");
    };
    assert_eq!(processed.get(), 3);
    assert_ne!(root, failure);
    assert_eq!(notice.round_failure.as_ref(), Some(&expected));
    assert!(notice.requires_reporting());
}
