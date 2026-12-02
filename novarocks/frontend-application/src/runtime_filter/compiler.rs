//! Production entrypoint for Frontend runtime-filter deployment compilation.
//!
//! Core supplies only sealed schedule and planner facts.  This module projects
//! those facts into the participant-local native install DTOs; it never calls
//! a Core runtime-filter compiler or reconstructs a SQL graph.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::query_execution::artifact::RuntimeFilterScheduledView;
use crate::query_execution::contract::{
    DistributedQueryError, DistributedQueryErrorKind, RuntimeFilterLifecycleView,
};
use crate::query_execution::preparation::runtime_filter_view::{
    RuntimeFilterArtifactCapability, RuntimeFilterCompletionRequirement,
    RuntimeFilterConsumerActivation, RuntimeFilterContributionKind, RuntimeFilterCoverageFacts,
    RuntimeFilterDeploymentBindingRoleFacts, RuntimeFilterDeploymentFactsView,
    RuntimeFilterDeploymentLifecycleFacts, RuntimeFilterLateApplyGranularity,
};
use novarocks_proto_models::{common, filter, plan};
use novarocks_query_application::api::CancellationView;
use novarocks_type_contract::CompileControlError;
use novarocks_types::{BackendProcessId, UniqueId};
use prost::Message;
use sha2::{Digest, Sha256};

use super::install_encoder::{
    EncodedRuntimeFilterDeployment, FrontendRuntimeFilterFeedbackChannel,
    FrontendRuntimeFilterFeedbackDeclaration, FrontendRuntimeFilterFeedbackPublisherOwner,
    FrontendRuntimeFilterFeedbackPublisherSlot, FrontendRuntimeFilterFeedbackScanBinding,
    FrontendRuntimeFilterFeedbackWaitEligibility, encode_install_contributions,
};
use super::model::{
    FrontendRuntimeFilterDeployment, FrontendRuntimeFilterDeploymentPolicy,
    FrontendRuntimeFilterLifecycle, FrontendRuntimeFilterParticipant, RuntimeFilterChannelPolicy,
};
use super::semantic_encoder;
use crate::query_execution::attempt_runtime_filter_facts::feedback_value_type_supported;
use crate::query_execution::split_assignment::ScanNodeKey;

/// Owner-local query configuration captured before the schedule is sealed.
/// The lifecycle is still validated for RF-off queries so enabling channels
/// later cannot introduce an unchecked transport policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FrontendRuntimeFilterDeploymentCompilerConfig {
    lifecycle: FrontendRuntimeFilterLifecycle,
    runtime_worker_count: usize,
    request_max_bytes: usize,
}

impl FrontendRuntimeFilterDeploymentCompilerConfig {
    pub(crate) const fn new(
        lifecycle: FrontendRuntimeFilterLifecycle,
        runtime_worker_count: usize,
        request_max_bytes: usize,
    ) -> Self {
        Self {
            lifecycle,
            runtime_worker_count,
            request_max_bytes,
        }
    }

    pub(crate) fn from_query_lifecycle(
        lifecycle: RuntimeFilterLifecycleView,
        runtime_worker_count: usize,
        request_max_bytes: usize,
    ) -> Result<Self, DistributedQueryError> {
        let delivery_expire_ms =
            u64::try_from(lifecycle.delivery_expire().as_millis()).map_err(|_| {
                compilation_error("runtime filter delivery expiry exceeds wire milliseconds")
            })?;
        let query_expire_ms =
            u64::try_from(lifecycle.query_expire().as_millis()).map_err(|_| {
                compilation_error("runtime filter query expiry exceeds wire milliseconds")
            })?;
        FrontendRuntimeFilterLifecycle::for_query(delivery_expire_ms, query_expire_ms)
            .map(|lifecycle| Self::new(lifecycle, runtime_worker_count, request_max_bytes))
            .map_err(|error| compilation_error(error.to_string()))
    }
}

fn compilation_error(message: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::ContractViolation, message)
}

/// Compile a deployment from one sealed SQL/schedule/topology handoff.
///
/// An empty graph deliberately produces no contribution. A nonempty graph
/// produces one typed install per backend that hosts a task, which is an
/// explicitly empty install when that backend carries no filter role.
pub(crate) fn compile_scheduled_runtime_filter_deployment(
    view: RuntimeFilterScheduledView<'_>,
    config: FrontendRuntimeFilterDeploymentCompilerConfig,
    cancellation: &CancellationView,
) -> Result<EncodedRuntimeFilterDeployment, DistributedQueryError> {
    check_deployment_control(cancellation)?;
    if view.clone().has_runtime_filter_channels() {
        return compile_nonempty_deployment(view, config, cancellation);
    }

    let deployment = FrontendRuntimeFilterDeployment::new(
        view.clone().artifact_id(),
        view.clone().query_id_wire(),
        view.clone().deployment_epoch(),
        config.lifecycle,
        view.scheduled_backend_ids(),
        std::iter::empty(),
    )
    .map_err(|error| compilation_error(error.to_string()))?;
    debug_assert!(deployment.is_empty());
    encode_install_contributions(
        &deployment,
        FrontendRuntimeFilterFeedbackDeclaration::default(),
    )
}

fn check_deployment_control(cancellation: &CancellationView) -> Result<(), DistributedQueryError> {
    use novarocks_workload_control::CancellationReason;
    let Some(reason) = cancellation.reason() else {
        return Ok(());
    };
    let cause = match reason {
        CancellationReason::DeadlineExceeded
        | CancellationReason::FrontendDrainDeadlineExceeded => {
            CompileControlError::DeadlineExceeded
        }
        _ => CompileControlError::Cancelled,
    };
    Err(DistributedQueryError::from_compile_control(cause))
}

fn resource_exhausted() -> DistributedQueryError {
    DistributedQueryError::from_compile_control(CompileControlError::ResourceExhausted)
}

struct ParticipantMessageLowerBounds {
    bytes: HashMap<u32, usize>,
    request_max_bytes: usize,
}

impl ParticipantMessageLowerBounds {
    fn charge(&mut self, participant: u32, bytes: usize) -> Result<(), DistributedQueryError> {
        let current = self.bytes.entry(participant).or_default();
        *current = current
            .checked_add(bytes)
            .filter(|total| *total <= self.request_max_bytes)
            .ok_or_else(resource_exhausted)?;
        Ok(())
    }
}

#[derive(Clone)]
struct ChannelSpec {
    channel_id: u32,
    logical_domain: filter::RuntimeFilterLogicalDomain,
    membership_schema_digest: Option<[u8; 32]>,
    lifecycle: i32,
    availability_coverage: filter::RuntimeFilterCoverage,
    terminal_coverage: filter::RuntimeFilterCoverage,
    reduction: plan::RuntimeFilterReductionContract,
    contribution_kinds: Vec<i32>,
    required_capabilities: BTreeSet<Capability>,
    policy: filter::RuntimeFilterPolicyRequirement,
}

#[derive(Clone)]
struct BindingSpec {
    binding_id: u32,
    channel_id: u32,
    fragment_id: u32,
    node_id: i32,
    witness: Option<u32>,
    role: BindingRole,
    feedback_wait: Option<FrontendRuntimeFilterFeedbackWaitEligibility>,
    content_demand: bool,
    required_scope: bool,
}

#[derive(Clone)]
enum BindingRole {
    Producer {
        completion: i32,
    },
    Consumer {
        capabilities: BTreeSet<Capability>,
        activation: plan::RuntimeFilterConsumerActivation,
        feedback_scan_type: Option<novarocks_physical_plan::ValueType>,
    },
}

#[derive(Clone)]
struct ParticipantTopology {
    endpoint: String,
    process_id: BackendProcessId,
}

struct FeedbackCompilation {
    declaration: FrontendRuntimeFilterFeedbackDeclaration,
    publications: BTreeMap<(u32, u32), filter::RuntimeFilterFrontendFeedbackPublication>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Capability {
    Membership,
    OrderedRange,
    EmptyDomain,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum RouteRole {
    Producer(u32),
    Aggregator,
    Consumer(u32),
}

#[derive(Clone, Copy)]
enum RouteKind {
    Direct,
    ToAggregator,
    FromAggregator,
}

#[derive(Clone, Copy)]
struct Route {
    edge_id: u32,
    kind: RouteKind,
    from_participant: u32,
    from_binding: u32,
    to_participant: u32,
    to_binding: u32,
}

#[derive(Default)]
struct RoleChannel {
    producers: BTreeMap<u32, BTreeSet<u32>>,
    consumers: BTreeMap<u32, BTreeSet<u32>>,
    aggregator: Option<u32>,
    routes: Vec<Route>,
    inbound: BTreeMap<u32, Vec<usize>>,
    outbound: BTreeMap<u32, Vec<usize>>,
}

impl RoleChannel {
    fn inbound_routes(&self, participant: u32) -> impl Iterator<Item = &Route> {
        self.inbound
            .get(&participant)
            .into_iter()
            .flatten()
            .map(|&index| &self.routes[index])
    }

    fn outbound_routes(&self, participant: u32) -> impl Iterator<Item = &Route> {
        self.outbound
            .get(&participant)
            .into_iter()
            .flatten()
            .map(|&index| &self.routes[index])
    }
}

type Instances = BTreeMap<(u32, u32, u32), BTreeSet<UniqueId>>;

/// Frontend-private, immutable deployment input copied from the sealed Core
/// view before placement, routing and liveness compilation begins.
struct DeploymentInput {
    topology: BTreeMap<usize, ParticipantTopology>,
    channels: BTreeMap<u32, ChannelSpec>,
    policies: Vec<RuntimeFilterChannelPolicy>,
    bindings: BTreeMap<u32, BindingSpec>,
    instances: Instances,
}

impl DeploymentInput {
    fn from_sealed(
        view: RuntimeFilterScheduledView<'_>,
        cancellation: &CancellationView,
    ) -> Result<Self, DistributedQueryError> {
        let topology = sealed_topology(view.clone())?;
        let facts = view.deployment_facts();
        let (channels, policies) = materialize_channels(facts, cancellation)?;
        let (bindings, instances) = materialize_bindings(facts, &channels, &topology)?;
        Ok(Self {
            topology,
            channels,
            policies,
            bindings,
            instances,
        })
    }
}

fn compile_nonempty_deployment(
    view: RuntimeFilterScheduledView<'_>,
    config: FrontendRuntimeFilterDeploymentCompilerConfig,
    cancellation: &CancellationView,
) -> Result<EncodedRuntimeFilterDeployment, DistributedQueryError> {
    let input = DeploymentInput::from_sealed(view.clone(), cancellation)?;
    if input.channels.is_empty() {
        return Err(compilation_error(
            "runtime filter nonempty handoff has no channel facts",
        ));
    }
    let mut minima = ParticipantMessageLowerBounds {
        bytes: HashMap::new(),
        request_max_bytes: config.request_max_bytes,
    };
    minima
        .bytes
        .try_reserve(input.topology.len())
        .map_err(|_| resource_exhausted())?;
    let roles = build_roles(
        &input.channels,
        &input.bindings,
        &input.instances,
        input.topology.len(),
        &mut minima,
        cancellation,
    )?;
    let feedback = compile_feedback_declaration(
        &input.channels,
        &input.bindings,
        &input.instances,
        &roles,
        &input.topology,
    )?;

    let lifecycle_input = config.lifecycle.to_wire();
    let deployment_policy = FrontendRuntimeFilterDeploymentPolicy::derive(
        input.policies,
        input.topology.len(),
        config.runtime_worker_count,
        lifecycle_input.delivery_expire_ms,
        lifecycle_input.query_expire_ms,
    )
    .map_err(|error| compilation_error(error.to_string()))?;

    let mut participating_channels = BTreeMap::<u32, Vec<u32>>::new();
    for (&channel_id, role) in &roles {
        for participant in role.producers.keys().chain(
            role.consumers
                .keys()
                .filter(|id| !role.producers.contains_key(*id)),
        ) {
            check_deployment_control(cancellation)?;
            let owned = participating_channels.entry(*participant).or_default();
            owned.try_reserve(1).map_err(|_| resource_exhausted())?;
            owned.push(channel_id);
        }
    }
    let mut participants = Vec::new();
    participants
        .try_reserve_exact(input.topology.len())
        .map_err(|_| resource_exhausted())?;
    for &backend_idx in input.topology.keys() {
        check_deployment_control(cancellation)?;
        let participant_id = participant_id(backend_idx)?;
        let install = participant_install(
            participant_id,
            participating_channels
                .get(&participant_id)
                .map_or(&[], Vec::as_slice),
            &input.channels,
            &input.bindings,
            &input.instances,
            &roles,
            &input.topology,
            deployment_policy,
            &feedback.publications,
            cancellation,
        )?;
        if install.encoded_len() > config.request_max_bytes {
            return Err(resource_exhausted());
        }
        // A backend can host a task whose fragment has no filter binding. That
        // is a participant with no local role, not a participant without work:
        // it still establishes a query context, and its install is explicitly
        // empty rather than absent.
        let participant =
            if install.core_channels.is_empty() && install.routing_channels.is_empty() {
                FrontendRuntimeFilterParticipant::without_local_role(backend_idx)
            } else {
                FrontendRuntimeFilterParticipant::active(backend_idx, install)
            }
            .map_err(|error| compilation_error(error.to_string()))?;
        participants.push(participant);
    }
    let deployment = FrontendRuntimeFilterDeployment::new(
        view.clone().artifact_id(),
        view.clone().query_id_wire(),
        view.clone().deployment_epoch(),
        deployment_policy.lifecycle,
        input.topology.keys().copied(),
        participants,
    )
    .map_err(|error| compilation_error(error.to_string()))?;
    let mut encoded = encode_install_contributions(&deployment, feedback.declaration)?;
    encoded.pad_to_frozen_live_backends(
        view.frozen_live_backend_ids(),
        deployment_policy.lifecycle.to_wire(),
    )?;
    Ok(encoded)
}

/// The backends a deployment may address: exactly those hosting a task.
///
/// A filter role has to belong to real work. A backend the schedule placed
/// nothing on can neither produce a contribution nor consume an artifact, so
/// giving it a participant identity created a control-plane member with no
/// execution behind it — which is what the task protocol replaces with "one
/// query context per backend carrying at least one task".
///
/// The endpoint and process identity still come from the frozen live snapshot,
/// because that is the only place they are frozen; this narrows *which*
/// entries become participants, never where their addresses come from.
fn sealed_topology(
    view: RuntimeFilterScheduledView<'_>,
) -> Result<BTreeMap<usize, ParticipantTopology>, DistributedQueryError> {
    let scheduled = view
        .clone()
        .scheduled_backend_ids()
        .collect::<BTreeSet<_>>();
    let live = view
        .clone()
        .frozen_live_backend_ids()
        .collect::<BTreeSet<_>>();
    if let Some(unknown) = scheduled.difference(&live).next() {
        return Err(compilation_error(format!(
            "runtime filter schedule places work on backend {unknown} which is absent from the \
             frozen live-backend snapshot"
        )));
    }
    let mut topology = BTreeMap::new();
    for entry in view.frozen_live_backends() {
        if !scheduled.contains(&entry.backend_idx()) {
            continue;
        }
        let process_id = entry.process_id();
        if topology
            .insert(
                entry.backend_idx(),
                ParticipantTopology {
                    endpoint: entry.endpoint().to_string(),
                    process_id,
                },
            )
            .is_some()
        {
            return Err(compilation_error(format!(
                "runtime filter frozen topology repeats backend {}",
                entry.backend_idx()
            )));
        }
    }
    if topology.is_empty() {
        return Err(compilation_error(
            "runtime filter deployment requires at least one backend hosting a task",
        ));
    }
    if scheduled != topology.keys().copied().collect() {
        return Err(compilation_error(
            "runtime filter frozen topology id set does not match topology entries",
        ));
    }
    Ok(topology)
}

fn materialize_channels(
    facts: RuntimeFilterDeploymentFactsView<'_>,
    cancellation: &CancellationView,
) -> Result<(BTreeMap<u32, ChannelSpec>, Vec<RuntimeFilterChannelPolicy>), DistributedQueryError> {
    let mut channels = BTreeMap::new();
    let mut policies = Vec::new();
    for fact in facts.channels() {
        check_deployment_control(cancellation)?;
        let channel_id = require_nonzero(fact.channel_id(), "channel id")?;
        let encoded_domain = semantic_encoder::encode_logical_domain(fact.logical_domain())?;
        let logical_domain = filter::RuntimeFilterLogicalDomain {
            value_type: Some(encoded_domain.value_type()),
            contract: Some(encoded_domain.contract()),

            execution_types: Some(encoded_domain.execution_types()),
        };
        let lifecycle = match fact.lifecycle() {
            RuntimeFilterDeploymentLifecycleFacts::CompleteOnce => {
                filter::RuntimeFilterLifecycle::CompleteOnce as i32
            }
            RuntimeFilterDeploymentLifecycleFacts::MonotonicUpdates => {
                filter::RuntimeFilterLifecycle::MonotonicUpdates as i32
            }
        };
        let availability_coverage = coverage(fact.availability_coverage(), cancellation)?;
        let terminal_coverage = coverage(fact.terminal_coverage(), cancellation)?;
        let reduction = encoded_domain.encode_reduction(fact.reduction())?;
        let contribution_kinds = unique_contribution_kinds(fact.allowed_contribution_kinds())?;
        let required_capabilities = unique_capabilities(fact.required_consumer_capabilities())?;
        let policy = fact.policy();
        if policy.max_contribution_bytes == 0
            || policy.max_artifact_bytes == 0
            || policy.deadline_ms == 0
        {
            return Err(compilation_error(format!(
                "runtime filter channel {channel_id} has a zero resource or deadline limit"
            )));
        }
        let spec = ChannelSpec {
            channel_id,
            logical_domain,
            membership_schema_digest: encoded_domain.membership_schema_digest(),
            lifecycle,
            availability_coverage,
            terminal_coverage,
            reduction,
            contribution_kinds,
            required_capabilities,
            policy: filter::RuntimeFilterPolicyRequirement {
                max_contribution_bytes: policy.max_contribution_bytes,
                max_artifact_bytes: policy.max_artifact_bytes,
                deadline_ms: policy.deadline_ms,
                max_retries: policy.max_retries,
            },
        };
        if channels.insert(channel_id, spec).is_some() {
            return Err(compilation_error(format!(
                "runtime filter repeats channel {channel_id}"
            )));
        }
        policies.push(RuntimeFilterChannelPolicy {
            max_contribution_bytes: policy.max_contribution_bytes,
            max_artifact_bytes: policy.max_artifact_bytes,
            deadline_ms: policy.deadline_ms,
            max_retries: policy.max_retries,
        });
    }
    Ok((channels, policies))
}

fn materialize_bindings(
    facts: RuntimeFilterDeploymentFactsView<'_>,
    channels: &BTreeMap<u32, ChannelSpec>,
    topology: &BTreeMap<usize, ParticipantTopology>,
) -> Result<(BTreeMap<u32, BindingSpec>, Instances), DistributedQueryError> {
    let mut placements: BTreeMap<u32, Vec<(usize, UniqueId)>> = BTreeMap::new();
    for placement in facts.placements() {
        if !topology.contains_key(&placement.backend_idx()) {
            return Err(compilation_error(format!(
                "scheduled backend {} is absent from frozen topology",
                placement.backend_idx()
            )));
        }
        let instance = placement.task_key();
        if instance.high() == 0 && instance.low() == 0 {
            return Err(compilation_error(
                "runtime filter placement has a zero fragment instance id",
            ));
        }
        placements
            .entry(placement.fragment_id())
            .or_default()
            .push((placement.backend_idx(), instance));
    }
    let mut bindings = BTreeMap::new();
    let mut instances = Instances::new();
    for fact in facts.bindings() {
        let binding_id = require_nonzero(fact.binding_id(), "binding id")?;
        let channel_id = require_nonzero(fact.channel_id(), "binding channel id")?;
        if !channels.contains_key(&channel_id) {
            return Err(compilation_error(format!(
                "runtime filter binding {binding_id} references unknown channel {channel_id}"
            )));
        }
        let placements_for_fragment = placements.get(&fact.fragment_id()).ok_or_else(|| {
            compilation_error(format!(
                "runtime filter binding {binding_id} fragment {} has no validated placement",
                fact.fragment_id()
            ))
        })?;
        if placements_for_fragment.is_empty() {
            return Err(compilation_error(format!(
                "runtime filter binding {binding_id} fragment {} has an empty placement",
                fact.fragment_id()
            )));
        }
        let role = match fact.role() {
            RuntimeFilterDeploymentBindingRoleFacts::Producer {
                completion_requirement,
                ..
            } => {
                require_nonzero(
                    fact.coverage_witness_id().ok_or_else(|| {
                        compilation_error(format!(
                            "runtime filter producer binding {binding_id} has no coverage witness"
                        ))
                    })?,
                    "coverage witness id",
                )?;
                let completion = completion(completion_requirement);
                BindingRole::Producer { completion }
            }
            RuntimeFilterDeploymentBindingRoleFacts::Consumer {
                capabilities,
                activation,
                feedback_scan_type,
                ..
            } => {
                if fact.coverage_witness_id().is_some() {
                    return Err(compilation_error(format!(
                        "runtime filter consumer binding {binding_id} unexpectedly carries a coverage witness"
                    )));
                }
                BindingRole::Consumer {
                    capabilities: unique_capabilities(capabilities)?,
                    activation: activation_wire(activation),
                    feedback_scan_type,
                }
            }
        };
        let spec = BindingSpec {
            binding_id,
            channel_id,
            fragment_id: fact.fragment_id(),
            node_id: fact.node_id(),
            witness: fact.coverage_witness_id(),
            role,
            feedback_wait: fact.feedback_wait(),
            content_demand: fact.content_demand(),
            required_scope: fact.required_scope(),
        };
        if bindings.insert(binding_id, spec).is_some() {
            return Err(compilation_error(format!(
                "runtime filter repeats binding {binding_id}"
            )));
        }
        for (backend_idx, instance) in placements_for_fragment {
            instances
                .entry((channel_id, binding_id, participant_id(*backend_idx)?))
                .or_default()
                .insert(*instance);
        }
    }
    validate_channel_bindings(channels, &bindings)?;
    Ok((bindings, instances))
}

fn validate_channel_bindings(
    channels: &BTreeMap<u32, ChannelSpec>,
    bindings: &BTreeMap<u32, BindingSpec>,
) -> Result<(), DistributedQueryError> {
    for (&channel_id, channel) in channels {
        let mut producers = BTreeSet::new();
        let mut consumers = BTreeSet::new();
        for binding in bindings
            .values()
            .filter(|binding| binding.channel_id == channel_id)
        {
            match &binding.role {
                BindingRole::Producer { .. } => {
                    producers.insert(binding.witness.expect("producer witness validated"));
                }
                BindingRole::Consumer { capabilities, .. } => {
                    if !channel.required_capabilities.is_subset(capabilities) {
                        return Err(compilation_error(format!(
                            "runtime filter consumer binding {} lacks a required channel capability",
                            binding.binding_id
                        )));
                    }
                    consumers.insert(binding.binding_id);
                }
            }
        }
        if producers.is_empty() || consumers.is_empty() {
            return Err(compilation_error(format!(
                "runtime filter channel {channel_id} lacks a producer or consumer binding"
            )));
        }
        let mut leaves = BTreeSet::new();
        coverage_leaves(&channel.availability_coverage, &mut leaves)?;
        if leaves != producers {
            return Err(compilation_error(format!(
                "runtime filter channel {channel_id} availability coverage does not match producer witnesses"
            )));
        }
        let mut terminal = BTreeSet::new();
        coverage_leaves(&channel.terminal_coverage, &mut terminal)?;
        if !terminal.is_subset(&producers) {
            return Err(compilation_error(format!(
                "runtime filter channel {channel_id} terminal coverage references an unknown witness"
            )));
        }
    }
    Ok(())
}

fn build_roles(
    channels: &BTreeMap<u32, ChannelSpec>,
    bindings: &BTreeMap<u32, BindingSpec>,
    instances: &Instances,
    replica_redundancy: usize,
    minima: &mut ParticipantMessageLowerBounds,
    cancellation: &CancellationView,
) -> Result<BTreeMap<u32, RoleChannel>, DistributedQueryError> {
    let mut all = BTreeMap::new();
    let mut next_edge = 1u32;
    for (&channel_id, channel) in channels {
        check_deployment_control(cancellation)?;
        let mut role = RoleChannel::default();
        let requires_scope = bindings
            .values()
            .any(|binding| binding.channel_id == channel_id && binding.required_scope);
        for binding in bindings
            .values()
            .filter(|binding| binding.channel_id == channel_id)
        {
            check_deployment_control(cancellation)?;
            let participants = instances
                .range(
                    (channel_id, binding.binding_id, 0)
                        ..=(channel_id, binding.binding_id, u32::MAX),
                )
                .map(|((_, _, participant), _)| *participant)
                .collect::<BTreeSet<_>>();
            match binding.role {
                BindingRole::Producer { .. } => {
                    for participant in participants {
                        role.producers
                            .entry(participant)
                            .or_default()
                            .insert(binding.binding_id);
                    }
                }
                BindingRole::Consumer { .. } if !requires_scope => {
                    for participant in participants {
                        role.consumers
                            .entry(participant)
                            .or_default()
                            .insert(binding.binding_id);
                    }
                }
                BindingRole::Consumer { .. } => {}
            }
        }
        let coverage_bytes = channel
            .availability_coverage
            .encoded_len()
            .checked_add(channel.terminal_coverage.encoded_len())
            .ok_or_else(resource_exhausted)?;
        for participant in role.producers.keys().chain(
            role.consumers
                .keys()
                .filter(|id| !role.producers.contains_key(*id)),
        ) {
            check_deployment_control(cancellation)?;
            minima.charge(*participant, coverage_bytes)?;
        }
        let producer_participants = role.producers.keys().copied().collect::<BTreeSet<_>>();
        if requires_scope {
            required_scope_producer(channel_id, bindings, instances)?;
            all.insert(channel_id, role);
            continue;
        }
        let consumer_participants = role.consumers.keys().copied().collect::<BTreeSet<_>>();
        if producer_participants == consumer_participants && producer_participants.len() == 1 {
            let participant = *producer_participants
                .iter()
                .next()
                .expect("one participant");
            for producer in bindings.values().filter(|binding| {
                binding.channel_id == channel_id
                    && matches!(binding.role, BindingRole::Producer { .. })
            }) {
                for consumer in bindings.values().filter(|binding| {
                    binding.channel_id == channel_id
                        && matches!(binding.role, BindingRole::Consumer { .. })
                }) {
                    push_deployment_route(
                        &mut role.routes,
                        Route {
                            edge_id: allocate_edge(&mut next_edge)?,
                            kind: RouteKind::Direct,
                            from_participant: participant,
                            from_binding: producer.binding_id,
                            to_participant: participant,
                            to_binding: consumer.binding_id,
                        },
                        minima,
                        cancellation,
                    )?;
                }
            }
        } else if coverage_is_any_of(&channel.availability_coverage) {
            let senders = producer_participants
                .iter()
                .copied()
                .take(replica_redundancy.max(1))
                .collect::<BTreeSet<_>>();
            for producer in bindings.values().filter(|binding| {
                binding.channel_id == channel_id
                    && matches!(binding.role, BindingRole::Producer { .. })
            }) {
                for sender in &senders {
                    if !role
                        .producers
                        .get(sender)
                        .is_some_and(|bindings| bindings.contains(&producer.binding_id))
                    {
                        continue;
                    }
                    for consumer in bindings.values().filter(|binding| {
                        binding.channel_id == channel_id
                            && matches!(binding.role, BindingRole::Consumer { .. })
                    }) {
                        for participant in
                            role.consumers.iter().filter_map(|(participant, hosted)| {
                                hosted
                                    .contains(&consumer.binding_id)
                                    .then_some(*participant)
                            })
                        {
                            push_deployment_route(
                                &mut role.routes,
                                Route {
                                    edge_id: allocate_edge(&mut next_edge)?,
                                    kind: RouteKind::Direct,
                                    from_participant: *sender,
                                    from_binding: producer.binding_id,
                                    to_participant: participant,
                                    to_binding: consumer.binding_id,
                                },
                                minima,
                                cancellation,
                            )?;
                        }
                    }
                }
            }
        } else {
            let aggregator = *producer_participants.iter().next().ok_or_else(|| {
                compilation_error(format!(
                    "runtime filter channel {channel_id} has no producer participant"
                ))
            })?;
            role.aggregator = Some(aggregator);
            for producer in bindings.values().filter(|binding| {
                binding.channel_id == channel_id
                    && matches!(binding.role, BindingRole::Producer { .. })
            }) {
                for participant in role.producers.iter().filter_map(|(participant, hosted)| {
                    hosted
                        .contains(&producer.binding_id)
                        .then_some(*participant)
                }) {
                    push_deployment_route(
                        &mut role.routes,
                        Route {
                            edge_id: allocate_edge(&mut next_edge)?,
                            kind: RouteKind::ToAggregator,
                            from_participant: participant,
                            from_binding: producer.binding_id,
                            to_participant: aggregator,
                            to_binding: producer.binding_id,
                        },
                        minima,
                        cancellation,
                    )?;
                }
            }
            for consumer in bindings.values().filter(|binding| {
                binding.channel_id == channel_id
                    && matches!(binding.role, BindingRole::Consumer { .. })
            }) {
                for participant in role.consumers.iter().filter_map(|(participant, hosted)| {
                    hosted
                        .contains(&consumer.binding_id)
                        .then_some(*participant)
                }) {
                    push_deployment_route(
                        &mut role.routes,
                        Route {
                            edge_id: allocate_edge(&mut next_edge)?,
                            kind: RouteKind::FromAggregator,
                            from_participant: aggregator,
                            from_binding: consumer.binding_id,
                            to_participant: participant,
                            to_binding: consumer.binding_id,
                        },
                        minima,
                        cancellation,
                    )?;
                }
            }
        }
        for (index, route) in role.routes.iter().enumerate() {
            check_deployment_control(cancellation)?;
            let incoming = role.inbound.entry(route.to_participant).or_default();
            let outgoing = role.outbound.entry(route.from_participant).or_default();
            incoming.try_reserve(1).map_err(|_| resource_exhausted())?;
            outgoing.try_reserve(1).map_err(|_| resource_exhausted())?;
            incoming.push(index);
            outgoing.push(index);
        }
        all.insert(channel_id, role);
    }
    Ok(all)
}

fn push_deployment_route(
    routes: &mut Vec<Route>,
    route: Route,
    minima: &mut ParticipantMessageLowerBounds,
    cancellation: &CancellationView,
) -> Result<(), DistributedQueryError> {
    check_deployment_control(cancellation)?;
    // Every route appears as an inbound and an outbound message. Each copy
    // contains the nonzero uint32 route ID, which takes at least its tag and
    // one value byte. The exact enclosing request size stays with TaskCodec.
    minima.charge(route.from_participant, 2)?;
    minima.charge(route.to_participant, 2)?;
    routes.try_reserve(1).map_err(|_| resource_exhausted())?;
    routes.push(route);
    Ok(())
}

/// Project the sealed deployment into one immutable FE declaration and the
/// matching participant-local publication fields.  This is intentionally one
/// compilation step so later admission cannot authorize a publisher the BE
/// install did not receive.
fn compile_feedback_declaration(
    channels: &BTreeMap<u32, ChannelSpec>,
    bindings: &BTreeMap<u32, BindingSpec>,
    instances: &Instances,
    roles: &BTreeMap<u32, RoleChannel>,
    topology: &BTreeMap<usize, ParticipantTopology>,
) -> Result<FeedbackCompilation, DistributedQueryError> {
    let mut declarations = Vec::new();
    let mut publications = BTreeMap::new();
    for (&channel_id, channel) in channels {
        let required_scope_scans = bindings
            .values()
            .filter(|binding| binding.channel_id == channel_id && binding.required_scope)
            .map(|binding| ScanNodeKey::new(binding.fragment_id, binding.node_id))
            .collect::<BTreeSet<_>>();
        let required_scope = !required_scope_scans.is_empty();
        let required_error = || {
            compilation_error(format!(
                "required aggregate group scope channel {channel_id} lacks a complete local publisher"
            ))
        };
        let Some(contract_digest) = membership_feedback_contract_digest(channel)? else {
            if required_scope {
                return Err(required_error());
            }
            continue;
        };
        if channel.lifecycle != filter::RuntimeFilterLifecycle::CompleteOnce as i32 {
            if required_scope {
                return Err(required_error());
            }
            continue;
        }
        let content_demand = bindings
            .values()
            .any(|binding| binding.channel_id == channel_id && binding.content_demand);
        let required_scope_producer = if required_scope {
            Some(required_scope_producer(channel_id, bindings, instances)?)
        } else {
            None
        };
        let (owner, participants) = if let Some((participant, _)) = required_scope_producer {
            if !matches!(
                coverage_root(&channel.terminal_coverage),
                Some(filter::runtime_filter_coverage_node::Kind::AllOf(_))
            ) {
                return Err(required_error());
            }
            (
                FrontendRuntimeFilterFeedbackPublisherOwner::DirectSource,
                vec![participant],
            )
        } else {
            let Some(publishers) =
                feedback_publishers(channel, roles.get(&channel_id), content_demand)?
            else {
                continue;
            };
            publishers
        };
        let scan_bindings = bindings
            .values()
            .filter(|binding| binding.channel_id == channel_id)
            .filter_map(|binding| match &binding.role {
                BindingRole::Consumer {
                    feedback_scan_type: Some(value_type),
                    ..
                } if value_type.value_type().temporal().is_none() => {
                    Some(FrontendRuntimeFilterFeedbackScanBinding {
                        fragment_id: binding.fragment_id,
                        plan_node_id: binding.node_id,
                        binding_id: binding.binding_id,
                        data_type: value_type.data_type().clone(),
                    })
                }
                // The feedback port has only physical scalar domains. The
                // exact runtime-filter row binding still consumes temporal keys.
                BindingRole::Consumer { .. } | BindingRole::Producer { .. } => None,
            })
            .collect::<Vec<_>>();
        if !required_scope
            && (scan_bindings.is_empty()
                || scan_bindings
                    .iter()
                    .any(|binding| !feedback_value_type_supported(&binding.data_type)))
        {
            continue;
        }

        let max_encoded_domain_bytes = channel.policy.max_contribution_bytes.min(64 * 1024);
        if max_encoded_domain_bytes == 0 {
            return Err(compilation_error(format!(
                "runtime filter channel {channel_id} feedback domain budget is zero"
            )));
        }

        let mut publisher_slots = Vec::new();
        for participant_id in participants {
            let backend_idx = usize::try_from(participant_id - 1).map_err(|_| {
                compilation_error("runtime filter feedback publisher cannot map to a backend")
            })?;
            let backend = topology.get(&backend_idx).ok_or_else(|| {
                compilation_error(format!(
                    "runtime filter feedback publisher references non-live participant {participant_id}"
                ))
            })?;
            publisher_slots.push(FrontendRuntimeFilterFeedbackPublisherSlot {
                participant_id,
                backend_process_id: backend.process_id,
                owner,
            });
            let publisher_owner = match owner {
                FrontendRuntimeFilterFeedbackPublisherOwner::DirectSource => {
                    filter::RuntimeFilterOutboundMaterializationOwner::DirectSource as i32
                }
                FrontendRuntimeFilterFeedbackPublisherOwner::Aggregator => {
                    filter::RuntimeFilterOutboundMaterializationOwner::Aggregator as i32
                }
            };
            if publications
                .insert(
                    (participant_id, channel_id),
                    filter::RuntimeFilterFrontendFeedbackPublication {
                        publisher_owner,
                        contract_digest: contract_digest.to_vec(),
                        max_encoded_domain_bytes,
                        publish_empty_content_demand: content_demand,
                        required_scope_presence: required_scope,
                    },
                )
                .is_some()
            {
                return Err(compilation_error(format!(
                    "runtime filter channel {channel_id} repeats feedback publisher {participant_id}"
                )));
            }
        }

        let mut eligibility = None;
        for binding in bindings.values().filter(|binding| {
            binding.channel_id == channel_id
                && (binding.required_scope
                    || scan_bindings
                        .iter()
                        .any(|scan| scan.binding_id == binding.binding_id))
        }) {
            let sealed = binding.feedback_wait.as_ref().ok_or_else(|| {
                compilation_error(format!(
                    "runtime filter channel {channel_id} scan binding {} lacks sealed feedback wait eligibility",
                    binding.binding_id
                ))
            })?;
            if eligibility.is_some_and(|original| original != sealed) {
                return Err(compilation_error(format!(
                    "runtime filter channel {channel_id} has inconsistent scan wait eligibility"
                )));
            }
            eligibility = Some(sealed);
        }
        let wait_eligibility = eligibility
            .expect("feedback declaration already checked at least one scan")
            .clone();
        declarations.push(FrontendRuntimeFilterFeedbackChannel {
            channel_id,
            contract_digest,
            max_encoded_domain_bytes,
            publishers: publisher_slots,
            scan_bindings,
            wait_eligibility,
            content_demand,
            required_scope_scans,
            required_scope_task_key: required_scope_producer.map(|(_, key)| key),
        });
    }
    reserve_required_feedback_carriers(&mut declarations, &mut publications)?;
    Ok(FeedbackCompilation {
        declaration: FrontendRuntimeFilterFeedbackDeclaration::new(declarations)?,
        publications,
    })
}

/// The required physical stage guarantees one task for the complete R stream.
fn required_scope_producer(
    channel_id: u32,
    bindings: &BTreeMap<u32, BindingSpec>,
    instances: &Instances,
) -> Result<(u32, UniqueId), DistributedQueryError> {
    let mut producers = instances
        .iter()
        .filter(|((channel, binding, _), _)| {
            *channel == channel_id && matches!(bindings[binding].role, BindingRole::Producer { .. })
        })
        .flat_map(|((_, _, participant), keys)| keys.iter().map(move |key| (*participant, *key)));
    match (producers.next(), producers.next()) {
        (Some(producer), None) => Ok(producer),
        _ => Err(compilation_error(format!(
            "required aggregate group scope channel {channel_id} has no unique local producer task"
        ))),
    }
}

/// Task status retains one latest feedback value per publisher. Keep
/// required feedback as the sole publication there; other BE artifact routes
/// keep their original admission and ordinary FE pruning remains fail-open.
fn reserve_required_feedback_carriers(
    declarations: &mut Vec<FrontendRuntimeFilterFeedbackChannel>,
    publications: &mut BTreeMap<(u32, u32), filter::RuntimeFilterFrontendFeedbackPublication>,
) -> Result<(), DistributedQueryError> {
    let mut reserved = BTreeSet::new();
    for channel in declarations
        .iter()
        .filter(|channel| !channel.required_scope_scans.is_empty())
    {
        let [publisher] = channel.publishers.as_slice() else {
            return Err(compilation_error(
                "required aggregate group scope has no unique publisher",
            ));
        };
        if !reserved.insert(publisher.participant_id) {
            return Err(compilation_error(
                "required aggregate group scope shares a task feedback carrier",
            ));
        }
    }
    for channel in declarations
        .iter_mut()
        .filter(|channel| channel.required_scope_scans.is_empty())
    {
        channel.publishers.retain(|publisher| {
            if !reserved.contains(&publisher.participant_id) {
                return true;
            }
            publications.remove(&(publisher.participant_id, channel.channel_id));
            false
        });
    }
    declarations.retain(|channel| !channel.publishers.is_empty());
    Ok(())
}

fn membership_feedback_contract_digest(
    channel: &ChannelSpec,
) -> Result<Option<[u8; 32]>, DistributedQueryError> {
    let Some(plan::runtime_filter_contract::Kind::Membership(_)) = channel
        .logical_domain
        .contract
        .as_ref()
        .and_then(|contract| contract.kind.as_ref())
    else {
        return Ok(None);
    };
    channel.membership_schema_digest.ok_or_else(|| {
        compilation_error(format!(
            "runtime filter channel {} membership schema digest is missing from semantic encoding",
            channel.channel_id
        ))
    })
    .map(Some)
}

fn feedback_publishers(
    channel: &ChannelSpec,
    role: Option<&RoleChannel>,
    content_demand: bool,
) -> Result<Option<(FrontendRuntimeFilterFeedbackPublisherOwner, Vec<u32>)>, DistributedQueryError>
{
    let Some(role) = role else {
        return Ok(None);
    };
    match coverage_root(&channel.terminal_coverage) {
        Some(filter::runtime_filter_coverage_node::Kind::AllOf(_)) => {
            if content_demand && role.aggregator.is_none() {
                let mut producers = role.producers.keys().copied();
                if let (Some(source), None) = (producers.next(), producers.next())
                    && role.routes.iter().any(|route| {
                        matches!(route.kind, RouteKind::Direct)
                            && route.from_participant == source
                            && route.to_participant == source
                    })
                {
                    return Ok(Some((
                        FrontendRuntimeFilterFeedbackPublisherOwner::DirectSource,
                        vec![source],
                    )));
                }
            }
            let Some(aggregator) = role.aggregator else {
                return Ok(None);
            };
            if !role.routes.iter().any(|route| {
                route.from_participant == aggregator
                    && matches!(route.kind, RouteKind::FromAggregator)
            }) {
                return Ok(None);
            }
            Ok(Some((
                FrontendRuntimeFilterFeedbackPublisherOwner::Aggregator,
                vec![aggregator],
            )))
        }
        Some(filter::runtime_filter_coverage_node::Kind::AnyOf(_)) => {
            if role.aggregator.is_some() {
                return Ok(None);
            }
            let publishers = role
                .routes
                .iter()
                .filter(|route| matches!(route.kind, RouteKind::Direct))
                .map(|route| route.from_participant)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            if publishers.is_empty() {
                return Ok(None);
            }
            Ok(Some((
                FrontendRuntimeFilterFeedbackPublisherOwner::DirectSource,
                publishers,
            )))
        }
        Some(filter::runtime_filter_coverage_node::Kind::LeafWitnessId(_)) | None => Ok(None),
    }
}

fn participant_install(
    participant: u32,
    participating_channels: &[u32],
    channels: &BTreeMap<u32, ChannelSpec>,
    bindings: &BTreeMap<u32, BindingSpec>,
    instances: &Instances,
    roles: &BTreeMap<u32, RoleChannel>,
    topology: &BTreeMap<usize, ParticipantTopology>,
    deployment_policy: FrontendRuntimeFilterDeploymentPolicy,
    publications: &BTreeMap<(u32, u32), filter::RuntimeFilterFrontendFeedbackPublication>,
    cancellation: &CancellationView,
) -> Result<filter::RuntimeFilterParticipantInstall, DistributedQueryError> {
    let mut core_channels = Vec::new();
    let mut routing_channels = Vec::new();
    core_channels
        .try_reserve_exact(participating_channels.len())
        .map_err(|_| resource_exhausted())?;
    routing_channels
        .try_reserve_exact(participating_channels.len())
        .map_err(|_| resource_exhausted())?;
    for &channel_id in participating_channels {
        check_deployment_control(cancellation)?;
        let channel = &channels[&channel_id];
        let role = roles
            .get(&channel_id)
            .expect("every channel has a role graph");
        core_channels.push(core_channel(
            participant,
            channel,
            bindings,
            instances,
            role,
            deployment_policy,
            publications.get(&(participant, channel_id)),
            cancellation,
        )?);
        routing_channels.push(routing_channel(
            participant,
            channel_id,
            instances,
            role,
            topology,
            cancellation,
        )?);
    }
    Ok(filter::RuntimeFilterParticipantInstall {
        core_channels,
        routing_channels,
    })
}

fn core_channel(
    participant: u32,
    channel: &ChannelSpec,
    bindings: &BTreeMap<u32, BindingSpec>,
    instances: &Instances,
    role: &RoleChannel,
    policy: FrontendRuntimeFilterDeploymentPolicy,
    frontend_feedback_publication: Option<&filter::RuntimeFilterFrontendFeedbackPublication>,
    cancellation: &CancellationView,
) -> Result<filter::RuntimeFilterChannelDeployment, DistributedQueryError> {
    let mut producer_ids = role
        .producers
        .get(&participant)
        .cloned()
        .unwrap_or_default();
    if role.aggregator == Some(participant) {
        producer_ids.extend(role.producers.values().flatten().copied());
    }
    let mut producers = Vec::new();
    for binding_id in producer_ids {
        check_deployment_control(cancellation)?;
        let binding = bindings
            .get(&binding_id)
            .expect("role bindings come from sealed bindings");
        let witness = binding.witness.ok_or_else(|| {
            compilation_error(format!(
                "runtime filter producer binding {binding_id} lacks a witness"
            ))
        })?;
        let mut expected = BTreeSet::new();
        if role.aggregator == Some(participant) {
            for source in role.producers.keys() {
                expected.extend(
                    instances
                        .get(&(channel.channel_id, binding_id, *source))
                        .cloned()
                        .unwrap_or_default(),
                );
            }
        } else {
            expected.extend(
                instances
                    .get(&(channel.channel_id, binding_id, participant))
                    .cloned()
                    .unwrap_or_default(),
            );
        }
        if expected.is_empty() {
            return Err(compilation_error(format!(
                "runtime filter producer binding {binding_id} has no expected fragment instance"
            )));
        }
        producers.push(filter::RuntimeFilterProducerDeployment {
            binding_id,
            coverage_witness_id: witness,
            expected_tasks: expected.into_iter().map(unique_id_wire).collect(),
        });
    }
    let mut consumers = Vec::new();
    let mut groups: BTreeMap<
        Vec<u8>,
        (
            i32,
            filter::RuntimeFilterConsumerArtifactProfile,
            BTreeSet<u32>,
        ),
    > = BTreeMap::new();
    for binding_id in role.consumers.get(&participant).into_iter().flatten() {
        check_deployment_control(cancellation)?;
        let binding = bindings
            .get(binding_id)
            .expect("role bindings come from sealed bindings");
        let BindingRole::Consumer {
            capabilities,
            activation,
            ..
        } = &binding.role
        else {
            return Err(compilation_error(
                "runtime filter role graph consumer is not a consumer binding",
            ));
        };
        let expected = instances
            .get(&(channel.channel_id, *binding_id, participant))
            .cloned()
            .unwrap_or_default();
        if expected.is_empty() {
            return Err(compilation_error(format!(
                "runtime filter consumer binding {binding_id} has no expected fragment instance"
            )));
        }
        let route_ids = role
            .inbound_routes(participant)
            .filter(|route| {
                route.to_binding == *binding_id
                    && matches!(route.kind, RouteKind::Direct | RouteKind::FromAggregator)
            })
            .map(|route| route.edge_id)
            .collect::<BTreeSet<_>>();
        if route_ids.is_empty() {
            return Err(compilation_error(format!(
                "runtime filter consumer binding {binding_id} has no inbound delivery route"
            )));
        }
        let profile = artifact_profile(channel, capabilities)?;
        consumers.push(filter::RuntimeFilterConsumerDeployment {
            binding_id: *binding_id,
            activation: Some(*activation),
            capabilities: capabilities.iter().copied().map(capability_wire).collect(),
            artifact_profile: Some(profile.clone()),
            route_edge_ids: route_ids.iter().copied().collect(),
            expected_tasks: expected.into_iter().map(unique_id_wire).collect(),
        });
        for route in role.outbound_routes(participant).filter(|route| {
            route.to_binding == *binding_id
                && matches!(route.kind, RouteKind::Direct | RouteKind::FromAggregator)
        }) {
            check_deployment_control(cancellation)?;
            let owner = if matches!(route.kind, RouteKind::Direct) {
                filter::RuntimeFilterOutboundMaterializationOwner::DirectSource as i32
            } else {
                filter::RuntimeFilterOutboundMaterializationOwner::Aggregator as i32
            };
            let entry = groups
                .entry(profile.profile_id.clone())
                .or_insert_with(|| (owner, profile.clone(), BTreeSet::new()));
            if entry.0 != owner {
                return Err(compilation_error(
                    "runtime filter materialization profile has conflicting owners",
                ));
            }
            entry.2.insert(route.edge_id);
        }
    }
    // A materialization group belongs to the participant that sends an artifact,
    // not necessarily to one that also hosts the consuming fragment.  In a
    // distributed direct route those roles can be disjoint, so derive the final
    // coverage from the sealed outbound routing facts rather than the local
    // consumer projection above.
    for route in role
        .outbound_routes(participant)
        .filter(|route| matches!(route.kind, RouteKind::Direct | RouteKind::FromAggregator))
    {
        check_deployment_control(cancellation)?;
        let binding = bindings
            .get(&route.to_binding)
            .expect("role bindings come from sealed bindings");
        let BindingRole::Consumer { capabilities, .. } = &binding.role else {
            return Err(compilation_error(
                "runtime filter outbound artifact route does not target a consumer binding",
            ));
        };
        let owner = if matches!(route.kind, RouteKind::Direct) {
            filter::RuntimeFilterOutboundMaterializationOwner::DirectSource as i32
        } else {
            filter::RuntimeFilterOutboundMaterializationOwner::Aggregator as i32
        };
        let profile = artifact_profile(channel, capabilities)?;
        let entry = groups
            .entry(profile.profile_id.clone())
            .or_insert_with(|| (owner, profile, BTreeSet::new()));
        if entry.0 != owner {
            return Err(compilation_error(
                "runtime filter materialization profile has conflicting owners",
            ));
        }
        entry.2.insert(route.edge_id);
    }
    let max_concurrent_jobs = if groups.is_empty() {
        policy.max_concurrent_jobs
    } else {
        policy
            .max_concurrent_jobs
            .min(u64::try_from(groups.len()).map_err(|_| {
                compilation_error("runtime filter materialization group count exceeds wire width")
            })?)
    };

    Ok(filter::RuntimeFilterChannelDeployment {
        channel_id: channel.channel_id,
        logical_domain: Some(channel.logical_domain.clone()),
        lifecycle: channel.lifecycle,
        availability_coverage: Some(channel.availability_coverage.clone()),
        terminal_coverage: Some(channel.terminal_coverage.clone()),
        reduction: Some(channel.reduction.clone()),
        allowed_contribution_kinds: channel.contribution_kinds.clone(),
        completion_requirement: channel_completion(bindings, channel.channel_id)?,
        policy: Some(channel.policy),
        core_budget: Some(filter::RuntimeFilterCoreBudget {
            max_reducer_bytes: policy.core_budget_bytes,
        }),
        materialization_policy: Some(filter::RuntimeFilterMaterializationPolicy {
            bloom_bits_per_key: policy.bloom_bits_per_key,
            bloom_hash_count: policy.bloom_hash_count,
            bloom_seed: policy.bloom_seed,
            bloom_algorithm_version: policy.bloom_algorithm_version,
            max_total_retained_bytes: policy.max_total_retained_bytes,
            max_scratch_bytes_per_job: policy.max_scratch_bytes_per_job,
            max_concurrent_jobs,
        }),
        producers,
        consumers,
        outbound_materialization_groups: groups
            .into_values()
            .map(|(owner, artifact_profile, routes)| {
                filter::RuntimeFilterOutboundMaterializationGroup {
                    owner,
                    artifact_profile: Some(artifact_profile),
                    route_edge_ids: routes.into_iter().collect(),
                }
            })
            .collect(),
        frontend_feedback_publication: frontend_feedback_publication.cloned(),
    })
}

fn routing_channel(
    participant: u32,
    channel_id: u32,
    instances: &Instances,
    role: &RoleChannel,
    topology: &BTreeMap<usize, ParticipantTopology>,
    cancellation: &CancellationView,
) -> Result<filter::RuntimeFilterChannelRoutingView, DistributedQueryError> {
    let mut local_roles = BTreeSet::new();
    local_roles.extend(
        role.producers
            .get(&participant)
            .into_iter()
            .flatten()
            .copied()
            .map(RouteRole::Producer),
    );
    local_roles.extend(
        role.consumers
            .get(&participant)
            .into_iter()
            .flatten()
            .copied()
            .map(RouteRole::Consumer),
    );
    if role.aggregator == Some(participant) {
        local_roles.insert(RouteRole::Aggregator);
    }
    if local_roles.is_empty() {
        return Err(compilation_error(format!(
            "runtime filter participant {participant} has no local role for routing channel {channel_id}"
        )));
    }
    let mut producer_instances = BTreeMap::new();
    for ((_, binding, producer), expected) in
        instances.range((channel_id, 0, 0)..=(channel_id, u32::MAX, u32::MAX))
    {
        check_deployment_control(cancellation)?;
        if role
            .producers
            .get(producer)
            .is_some_and(|bindings| bindings.contains(binding))
        {
            for instance in expected {
                check_deployment_control(cancellation)?;
                producer_instances.insert((*binding, *instance), *producer);
            }
        }
    }
    let inbound_edges = role
        .inbound_routes(participant)
        .map(|route| {
            check_deployment_control(cancellation)?;
            routing_edge(route, false, topology)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let outbound_edges = role
        .outbound_routes(participant)
        .map(|route| {
            check_deployment_control(cancellation)?;
            routing_edge(route, true, topology)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(filter::RuntimeFilterChannelRoutingView {
        channel_id,
        local_roles: local_roles.into_iter().map(route_role_wire).collect(),
        producer_instances: producer_instances
            .into_iter()
            .map(|((binding_id, task_key), participant_id)| {
                filter::RuntimeFilterProducerInstanceRoute {
                    binding_id,
                    task_key: Some(unique_id_wire(task_key)),
                    participant_id,
                }
            })
            .collect(),
        inbound_edges,
        outbound_edges,
    })
}

fn routing_edge(
    route: &Route,
    outbound: bool,
    topology: &BTreeMap<usize, ParticipantTopology>,
) -> Result<filter::RuntimeFilterRoutingEdgeView, DistributedQueryError> {
    let (source_role, target_role, allowed_kinds) = match route.kind {
        RouteKind::Direct => (
            RouteRole::Producer(route.from_binding),
            RouteRole::Consumer(route.to_binding),
            delivery_kinds(),
        ),
        RouteKind::ToAggregator => (
            RouteRole::Producer(route.from_binding),
            RouteRole::Aggregator,
            contribution_kinds(),
        ),
        RouteKind::FromAggregator => (
            RouteRole::Aggregator,
            RouteRole::Consumer(route.to_binding),
            delivery_kinds(),
        ),
    };
    let local = if outbound {
        route.from_participant
    } else {
        route.to_participant
    };
    let remote = if outbound {
        route.to_participant
    } else {
        route.from_participant
    };
    let peer = if local == remote {
        filter::RuntimeFilterRoutePeer {
            peer: Some(filter::runtime_filter_route_peer::Peer::Loopback(true)),
        }
    } else {
        let backend = usize::try_from(remote - 1).map_err(|_| {
            compilation_error("runtime filter participant id cannot map to a backend")
        })?;
        let endpoint = topology.get(&backend).ok_or_else(|| {
            compilation_error(format!(
                "runtime filter route references non-live participant {remote}"
            ))
        })?;
        filter::RuntimeFilterRoutePeer {
            peer: Some(filter::runtime_filter_route_peer::Peer::Remote(
                filter::RuntimeFilterRemotePeer {
                    participant_id: remote,
                    endpoint: endpoint.endpoint.clone(),
                    backend_process_id: endpoint.process_id.to_bytes().to_vec(),
                },
            )),
        }
    };
    Ok(filter::RuntimeFilterRoutingEdgeView {
        route_edge_id: route.edge_id,
        source: Some(route_endpoint(route.from_participant, source_role)),
        target: Some(route_endpoint(route.to_participant, target_role)),
        peer: Some(peer),
        allowed_kinds,
    })
}

fn coverage(
    value: &RuntimeFilterCoverageFacts,
    cancellation: &CancellationView,
) -> Result<filter::RuntimeFilterCoverage, DistributedQueryError> {
    use filter::runtime_filter_coverage_node::Kind;
    use novarocks_physical_plan::RuntimeFilterCoverageNode;

    fn child_indices(
        children: &[u32],
        cancellation: &CancellationView,
    ) -> Result<filter::RuntimeFilterCoverageChildren, DistributedQueryError> {
        let mut child_indices = Vec::new();
        child_indices
            .try_reserve_exact(children.len())
            .map_err(|_| resource_exhausted())?;
        for &child in children {
            check_deployment_control(cancellation)?;
            child_indices.push(child);
        }
        Ok(filter::RuntimeFilterCoverageChildren { child_indices })
    }

    let mut nodes = Vec::new();
    nodes
        .try_reserve_exact(value.nodes.len())
        .map_err(|_| resource_exhausted())?;
    for node in &value.nodes {
        check_deployment_control(cancellation)?;
        let kind = match node {
            RuntimeFilterCoverageNode::Witness(id) => {
                Kind::LeafWitnessId(require_nonzero(id.get(), "coverage witness id")?)
            }
            RuntimeFilterCoverageNode::AllOf { children } => {
                Kind::AllOf(child_indices(children, cancellation)?)
            }
            RuntimeFilterCoverageNode::AnyOf { children } => {
                Kind::AnyOf(child_indices(children, cancellation)?)
            }
        };
        nodes.push(filter::RuntimeFilterCoverageNode { kind: Some(kind) });
    }
    Ok(filter::RuntimeFilterCoverage {
        nodes,
        root: value.root,
    })
}

fn coverage_leaves(
    coverage: &filter::RuntimeFilterCoverage,
    output: &mut BTreeSet<u32>,
) -> Result<(), DistributedQueryError> {
    use filter::runtime_filter_coverage_node::Kind;
    for node in &coverage.nodes {
        let kind = node
            .kind
            .as_ref()
            .ok_or_else(|| compilation_error("runtime filter coverage is missing its kind"))?;
        if let Kind::LeafWitnessId(id) = kind
            && !output.insert(require_nonzero(*id, "coverage witness id")?)
        {
            return Err(compilation_error(format!(
                "runtime filter coverage repeats witness {id}"
            )));
        }
    }
    Ok(())
}

fn coverage_root(
    coverage: &filter::RuntimeFilterCoverage,
) -> Option<&filter::runtime_filter_coverage_node::Kind> {
    coverage.nodes.get(coverage.root as usize)?.kind.as_ref()
}

fn coverage_is_any_of(coverage: &filter::RuntimeFilterCoverage) -> bool {
    matches!(
        coverage_root(coverage),
        Some(filter::runtime_filter_coverage_node::Kind::AnyOf(_))
    )
}

fn unique_contribution_kinds(
    values: Vec<RuntimeFilterContributionKind>,
) -> Result<Vec<i32>, DistributedQueryError> {
    let values = values
        .into_iter()
        .map(|value| match value {
            RuntimeFilterContributionKind::ValueDomainDelta => {
                plan::RuntimeFilterContributionKind::ValueDomainDelta as i32
            }
            RuntimeFilterContributionKind::FinalDomainShard => {
                plan::RuntimeFilterContributionKind::FinalDomainShard as i32
            }
            RuntimeFilterContributionKind::OrderedBoundUpdate => {
                plan::RuntimeFilterContributionKind::OrderedBoundUpdate as i32
            }
            RuntimeFilterContributionKind::TopKSummary => {
                plan::RuntimeFilterContributionKind::TopkSummary as i32
            }
            RuntimeFilterContributionKind::ProducerClosed => {
                plan::RuntimeFilterContributionKind::ProducerClosed as i32
            }
        })
        .collect::<BTreeSet<_>>();
    if values.is_empty() {
        return Err(compilation_error(
            "runtime filter allowed contribution kinds must be nonempty",
        ));
    }
    Ok(values.into_iter().collect())
}

fn unique_capabilities(
    values: Vec<RuntimeFilterArtifactCapability>,
) -> Result<BTreeSet<Capability>, DistributedQueryError> {
    let values = values
        .into_iter()
        .map(|value| match value {
            RuntimeFilterArtifactCapability::Membership => Capability::Membership,
            RuntimeFilterArtifactCapability::OrderedRange => Capability::OrderedRange,
            RuntimeFilterArtifactCapability::EmptyDomain => Capability::EmptyDomain,
        })
        .collect::<BTreeSet<_>>();
    if values.is_empty() {
        return Err(compilation_error(
            "runtime filter consumer capabilities must be nonempty",
        ));
    }
    Ok(values)
}

fn completion(value: RuntimeFilterCompletionRequirement) -> i32 {
    match value {
        RuntimeFilterCompletionRequirement::ProducerClosed => {
            plan::RuntimeFilterCompletionRequirement::ProducerClosed as i32
        }
        RuntimeFilterCompletionRequirement::FencedCommittedDomainFrozen => {
            plan::RuntimeFilterCompletionRequirement::FencedCommittedDomainFrozen as i32
        }
    }
}

fn activation_wire(
    value: RuntimeFilterConsumerActivation,
) -> plan::RuntimeFilterConsumerActivation {
    use plan::runtime_filter_consumer_activation::Kind;
    let kind = match value {
        RuntimeFilterConsumerActivation::BlockingSnapshot => Kind::BlockingSnapshot(true),
        RuntimeFilterConsumerActivation::NonBlockingLive(granularity) => {
            Kind::NonBlockingLive(match granularity {
                RuntimeFilterLateApplyGranularity::Row => {
                    plan::RuntimeFilterLateApplyGranularity::Row as i32
                }
                RuntimeFilterLateApplyGranularity::Batch => {
                    plan::RuntimeFilterLateApplyGranularity::Batch as i32
                }
                RuntimeFilterLateApplyGranularity::RowGroup => {
                    plan::RuntimeFilterLateApplyGranularity::RowGroup as i32
                }
                RuntimeFilterLateApplyGranularity::Split => {
                    plan::RuntimeFilterLateApplyGranularity::Split as i32
                }
                RuntimeFilterLateApplyGranularity::File => {
                    plan::RuntimeFilterLateApplyGranularity::File as i32
                }
            })
        }
    };
    plan::RuntimeFilterConsumerActivation { kind: Some(kind) }
}

fn channel_completion(
    bindings: &BTreeMap<u32, BindingSpec>,
    channel_id: u32,
) -> Result<i32, DistributedQueryError> {
    let mut completion = None;
    for binding in bindings
        .values()
        .filter(|binding| binding.channel_id == channel_id)
    {
        if let BindingRole::Producer { completion: value } = binding.role
            && let Some(previous) = completion.replace(value)
            && previous != value
        {
            return Err(compilation_error(format!(
                "runtime filter channel {channel_id} has incompatible producer completion requirements"
            )));
        }
    }
    completion.ok_or_else(|| {
        compilation_error(format!(
            "runtime filter channel {channel_id} has no producer completion requirement"
        ))
    })
}

fn artifact_profile(
    channel: &ChannelSpec,
    capabilities: &BTreeSet<Capability>,
) -> Result<filter::RuntimeFilterConsumerArtifactProfile, DistributedQueryError> {
    let (kinds, order) = match channel
        .logical_domain
        .contract
        .as_ref()
        .and_then(|contract| contract.kind.as_ref())
    {
        Some(plan::runtime_filter_contract::Kind::Ordered(ordered))
            if capabilities.contains(&Capability::OrderedRange) =>
        {
            (
                vec![filter::RuntimeFilterArtifactKind::Range as i32],
                Some(ordered.order_contract_digest.clone()),
            )
        }
        _ => {
            let mut kinds = Vec::new();
            if capabilities.contains(&Capability::Membership) {
                kinds.push(filter::RuntimeFilterArtifactKind::ValueSet as i32);
            }
            if capabilities.contains(&Capability::EmptyDomain) {
                kinds.push(filter::RuntimeFilterArtifactKind::EmptyDomain as i32);
            }
            (kinds, None)
        }
    };
    if kinds.is_empty() {
        return Err(compilation_error(format!(
            "runtime filter channel {} consumer profile has no supported artifact kind",
            channel.channel_id
        )));
    }
    let mut canonical = Vec::new();
    canonical.push(if order.is_some() { 2 } else { 1 });
    canonical.extend_from_slice(
        &u16::try_from(kinds.len())
            .map_err(|_| compilation_error("runtime filter profile kind count overflow"))?
            .to_be_bytes(),
    );
    canonical.extend(kinds.iter().map(|kind| {
        match filter::RuntimeFilterArtifactKind::try_from(*kind).expect("known artifact kind") {
            filter::RuntimeFilterArtifactKind::ValueSet => 1,
            filter::RuntimeFilterArtifactKind::EmptyDomain => 5,
            filter::RuntimeFilterArtifactKind::Range => 4,
            _ => unreachable!(),
        }
    }));
    canonical.push(0);
    if let Some(digest) = &order {
        if digest.len() != 32 {
            return Err(compilation_error(
                "runtime filter ordered profile digest must be 32 bytes",
            ));
        }
        canonical.push(1);
        canonical.extend_from_slice(digest);
    }
    let profile_id = Sha256::digest(&canonical).to_vec();
    Ok(filter::RuntimeFilterConsumerArtifactProfile {
        accepted_kinds: kinds,
        bloom_hash_contract: None,
        order_contract_digest: order,
        profile_id,
    })
}

fn capability_wire(value: Capability) -> i32 {
    match value {
        Capability::Membership => plan::RuntimeFilterArtifactCapability::Membership as i32,
        Capability::OrderedRange => plan::RuntimeFilterArtifactCapability::OrderedRange as i32,
        Capability::EmptyDomain => plan::RuntimeFilterArtifactCapability::EmptyDomain as i32,
    }
}
fn route_role_wire(value: RouteRole) -> filter::RuntimeFilterRouteRole {
    use filter::runtime_filter_route_role::Role;
    filter::RuntimeFilterRouteRole {
        role: Some(match value {
            RouteRole::Producer(binding) => Role::ProducerBindingId(binding),
            RouteRole::Aggregator => Role::Aggregator(true),
            RouteRole::Consumer(binding) => Role::ConsumerBindingId(binding),
        }),
    }
}
fn route_endpoint(participant_id: u32, role: RouteRole) -> filter::RuntimeFilterRouteEndpointView {
    filter::RuntimeFilterRouteEndpointView {
        participant_id,
        role: Some(route_role_wire(role)),
    }
}
fn delivery_kinds() -> Vec<i32> {
    vec![
        filter::RuntimeFilterEnvelopeKind::Artifact as i32,
        filter::RuntimeFilterEnvelopeKind::FinalArtifact as i32,
        filter::RuntimeFilterEnvelopeKind::Unavailable as i32,
        filter::RuntimeFilterEnvelopeKind::CompletedWithoutArtifact as i32,
        filter::RuntimeFilterEnvelopeKind::DegradedLogical as i32,
    ]
}
fn contribution_kinds() -> Vec<i32> {
    vec![
        filter::RuntimeFilterEnvelopeKind::Contribution as i32,
        filter::RuntimeFilterEnvelopeKind::ProducerClosed as i32,
        filter::RuntimeFilterEnvelopeKind::ProducerUnavailable as i32,
    ]
}
fn participant_id(backend_idx: usize) -> Result<u32, DistributedQueryError> {
    let value = backend_idx.checked_add(1).ok_or_else(|| {
        compilation_error("runtime filter backend index overflows participant identity")
    })?;
    u32::try_from(value).map_err(|_| {
        compilation_error("runtime filter backend index exceeds participant identity width")
    })
}
fn unique_id_wire(value: UniqueId) -> common::UniqueId {
    common::UniqueId {
        hi: value.high(),
        lo: value.low(),
    }
}
fn require_nonzero(value: u32, label: &str) -> Result<u32, DistributedQueryError> {
    if value == 0 {
        Err(compilation_error(format!(
            "runtime filter {label} must be nonzero"
        )))
    } else {
        Ok(value)
    }
}
fn allocate_edge(next: &mut u32) -> Result<u32, DistributedQueryError> {
    let id = *next;
    *next = next.checked_add(1).ok_or_else(|| {
        compilation_error("runtime filter route edge identity space is exhausted")
    })?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_lower_bound_applies_to_each_exact_participants_request() {
        let mut bounds = ParticipantMessageLowerBounds {
            bytes: HashMap::new(),
            request_max_bytes: 32,
        };
        bounds.charge(2, 30).unwrap();
        bounds.charge(7, 32).unwrap();
        bounds.charge(2, 2).unwrap();
        let error = bounds.charge(2, 1).unwrap_err();
        assert_eq!(
            error.compile_control_error(),
            Some(CompileControlError::ResourceExhausted),
        );
        assert_eq!(bounds.bytes[&2], 32);
        assert_eq!(bounds.bytes[&7], 32);
    }

    fn membership_channel(membership_schema_digest: Option<[u8; 32]>) -> ChannelSpec {
        ChannelSpec {
            channel_id: 7,
            logical_domain: filter::RuntimeFilterLogicalDomain {
                value_type: None,
                contract: Some(plan::RuntimeFilterContract {
                    logical_domain: None,
                    kind: Some(plan::runtime_filter_contract::Kind::Membership(
                        plan::RuntimeFilterMembershipContract::default(),
                    )),
                }),

                execution_types: None,
            },
            membership_schema_digest,
            lifecycle: filter::RuntimeFilterLifecycle::CompleteOnce as i32,
            availability_coverage: filter::RuntimeFilterCoverage::default(),
            terminal_coverage: filter::RuntimeFilterCoverage::default(),
            reduction: plan::RuntimeFilterReductionContract::default(),
            contribution_kinds: Vec::new(),
            required_capabilities: BTreeSet::new(),
            policy: filter::RuntimeFilterPolicyRequirement::default(),
        }
    }

    #[test]
    fn content_demand_authorizes_direct_feedback_only_for_its_full_local_coverage() {
        use filter::{
            RuntimeFilterCoverage, RuntimeFilterCoverageChildren, RuntimeFilterCoverageNode,
            runtime_filter_coverage_node::Kind,
        };

        let mut channel = membership_channel(Some([9; 32]));
        channel.terminal_coverage = RuntimeFilterCoverage {
            nodes: vec![
                RuntimeFilterCoverageNode {
                    kind: Some(Kind::LeafWitnessId(7)),
                },
                RuntimeFilterCoverageNode {
                    kind: Some(Kind::AllOf(RuntimeFilterCoverageChildren {
                        child_indices: vec![0],
                    })),
                },
            ],
            root: 1,
        };
        let mut role = RoleChannel::default();
        role.producers.insert(1, BTreeSet::from([7]));
        role.routes.push(Route {
            edge_id: 1,
            kind: RouteKind::Direct,
            from_participant: 1,
            from_binding: 7,
            to_participant: 1,
            to_binding: 8,
        });
        assert!(
            feedback_publishers(&channel, Some(&role), false)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            feedback_publishers(&channel, Some(&role), true).unwrap(),
            Some((
                FrontendRuntimeFilterFeedbackPublisherOwner::DirectSource,
                vec![1]
            ))
        );
        role.producers.insert(2, BTreeSet::from([7]));
        assert!(
            feedback_publishers(&channel, Some(&role), true)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn remote_route_uses_the_exact_process_from_its_frozen_topology() {
        let source = BackendProcessId::new_v7();
        let target = BackendProcessId::new_v7();
        let mut topology = BTreeMap::from([
            (
                0,
                ParticipantTopology {
                    endpoint: "same-host:9070".to_owned(),
                    process_id: source,
                },
            ),
            (
                1,
                ParticipantTopology {
                    endpoint: "same-host:9070".to_owned(),
                    process_id: target,
                },
            ),
        ]);
        let route = Route {
            edge_id: 1,
            kind: RouteKind::Direct,
            from_participant: 1,
            from_binding: 7,
            to_participant: 2,
            to_binding: 8,
        };
        let remote = |outbound| {
            let edge = routing_edge(&route, outbound, &topology).unwrap();
            let Some(filter::runtime_filter_route_peer::Peer::Remote(peer)) =
                edge.peer.unwrap().peer
            else {
                panic!("two distinct participants must retain a remote route");
            };
            peer
        };
        let saved = remote(true);
        assert_eq!(saved.backend_process_id, target.to_bytes());
        assert_eq!(remote(false).backend_process_id, source.to_bytes());
        // Reusing an endpoint in a later snapshot must not rewrite the saved
        // route of the current attempt.
        topology.get_mut(&1).unwrap().process_id = BackendProcessId::new_v7();
        assert_eq!(saved.backend_process_id, target.to_bytes());
        let next = routing_edge(&route, true, &topology).unwrap();
        let Some(filter::runtime_filter_route_peer::Peer::Remote(next)) = next.peer.unwrap().peer
        else {
            panic!("replacement backend remains remote");
        };
        assert_eq!(next.endpoint, saved.endpoint);
        assert_ne!(next.backend_process_id, saved.backend_process_id);
    }

    #[test]
    fn feedback_contract_digest_uses_the_semantic_encoding_digest() {
        let expected = [7; 32];
        let channel = membership_channel(Some(expected));
        assert_eq!(
            membership_feedback_contract_digest(&channel).expect("valid feedback contract"),
            Some(expected)
        );
    }

    #[test]
    fn feedback_contract_digest_rejects_missing_semantic_encoding_digest() {
        let channel = membership_channel(None);

        let error = membership_feedback_contract_digest(&channel)
            .expect_err("feedback must require the semantic encoding digest");
        assert!(error.to_string().contains("missing from semantic encoding"));
    }
}
