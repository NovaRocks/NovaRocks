//! Production entrypoint for Coordinator runtime-filter deployment compilation.
//!
//! Core supplies only sealed schedule and planner facts.  This module projects
//! those facts into the participant-local install DTOs; it never calls
//! a Core runtime-filter compiler or reconstructs a SQL graph.

use std::collections::{BTreeMap, BTreeSet};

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
use novarocks_cluster_types::{UniqueId, WorkerProcessId};
use novarocks_proto::{common, filter, plan};
use sha2::{Digest, Sha256};

use super::install_encoder::{
    CoordinatorRuntimeFilterFeedbackChannel, CoordinatorRuntimeFilterFeedbackDeclaration,
    CoordinatorRuntimeFilterFeedbackPublisherOwner, CoordinatorRuntimeFilterFeedbackPublisherSlot,
    CoordinatorRuntimeFilterFeedbackScanBinding, CoordinatorRuntimeFilterFeedbackWaitEligibility,
    EncodedRuntimeFilterDeployment, encode_install_contributions,
};
use super::model::{
    CoordinatorRuntimeFilterDeployment, CoordinatorRuntimeFilterDeploymentPolicy,
    CoordinatorRuntimeFilterLifecycle, CoordinatorRuntimeFilterParticipant,
    RuntimeFilterChannelPolicy,
};
use super::semantic_encoder;
use crate::query_execution::attempt_runtime_filter_facts::feedback_value_type_supported;
use crate::query_execution::split_assignment::ScanNodeKey;

/// Owner-local query configuration captured before the schedule is sealed.
/// The lifecycle is still validated for RF-off queries so enabling channels
/// later cannot introduce an unchecked transport policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CoordinatorRuntimeFilterDeploymentCompilerConfig {
    lifecycle: CoordinatorRuntimeFilterLifecycle,
    runtime_worker_count: usize,
}

impl CoordinatorRuntimeFilterDeploymentCompilerConfig {
    pub(crate) const fn new(
        lifecycle: CoordinatorRuntimeFilterLifecycle,
        runtime_worker_count: usize,
    ) -> Self {
        Self {
            lifecycle,
            runtime_worker_count,
        }
    }

    pub(crate) fn from_query_lifecycle(
        lifecycle: RuntimeFilterLifecycleView,
        runtime_worker_count: usize,
    ) -> Result<Self, DistributedQueryError> {
        let delivery_expire_ms =
            u64::try_from(lifecycle.delivery_expire().as_millis()).map_err(|_| {
                compilation_error("runtime filter delivery expiry exceeds wire milliseconds")
            })?;
        let query_expire_ms =
            u64::try_from(lifecycle.query_expire().as_millis()).map_err(|_| {
                compilation_error("runtime filter query expiry exceeds wire milliseconds")
            })?;
        CoordinatorRuntimeFilterLifecycle::for_query(delivery_expire_ms, query_expire_ms)
            .map(|lifecycle| Self::new(lifecycle, runtime_worker_count))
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
    config: CoordinatorRuntimeFilterDeploymentCompilerConfig,
) -> Result<EncodedRuntimeFilterDeployment, DistributedQueryError> {
    if view.clone().has_runtime_filter_channels() {
        return compile_nonempty_deployment(view, config);
    }

    let deployment = CoordinatorRuntimeFilterDeployment::new(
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
        CoordinatorRuntimeFilterFeedbackDeclaration::default(),
    )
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
    feedback_wait: Option<CoordinatorRuntimeFilterFeedbackWaitEligibility>,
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
    process_id: WorkerProcessId,
}

struct FeedbackCompilation {
    declaration: CoordinatorRuntimeFilterFeedbackDeclaration,
    publications: BTreeMap<(u32, u32), filter::RuntimeFilterCoordinatorFeedbackPublication>,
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
    completions: BTreeSet<i32>,
    producer_instances: BTreeMap<(u32, UniqueId), u32>,
    required_scope_producer: Option<(u32, UniqueId)>,
    routes: Vec<Route>,
    inbound: BTreeMap<u32, Vec<usize>>,
    outbound: BTreeMap<u32, Vec<usize>>,
    deliveries: BTreeMap<(u32, u32), Vec<u32>>,
}

impl RoleChannel {
    fn add_route(&mut self, route: Route) {
        let index = self.routes.len();
        self.inbound
            .entry(route.to_participant)
            .or_default()
            .push(index);
        self.outbound
            .entry(route.from_participant)
            .or_default()
            .push(index);
        if matches!(route.kind, RouteKind::Direct | RouteKind::FromAggregator) {
            self.deliveries
                .entry((route.to_participant, route.to_binding))
                .or_default()
                .push(route.edge_id);
        }
        self.routes.push(route);
    }

    fn outbound_routes(&self, participant: u32) -> impl Iterator<Item = &Route> {
        self.outbound
            .get(&participant)
            .into_iter()
            .flatten()
            .map(|&index| &self.routes[index])
    }
}

type ChannelBindings<'a> = BTreeMap<u32, Vec<&'a BindingSpec>>;

fn bindings_by_channel(bindings: &BTreeMap<u32, BindingSpec>) -> ChannelBindings<'_> {
    let mut grouped = ChannelBindings::new();
    for binding in bindings.values() {
        grouped.entry(binding.channel_id).or_default().push(binding);
    }
    grouped
}

type Instances = BTreeMap<(u32, u32, u32), BTreeSet<UniqueId>>;

/// Coordinator-private, immutable deployment input copied from the sealed Core
/// view before placement, routing and liveness compilation begins.
struct DeploymentInput {
    topology: BTreeMap<usize, ParticipantTopology>,
    channels: BTreeMap<u32, ChannelSpec>,
    policies: Vec<RuntimeFilterChannelPolicy>,
    bindings: BTreeMap<u32, BindingSpec>,
    instances: Instances,
}

impl DeploymentInput {
    fn from_sealed(view: RuntimeFilterScheduledView<'_>) -> Result<Self, DistributedQueryError> {
        let topology = sealed_topology(view.clone())?;
        let facts = view.deployment_facts();
        let (channels, policies) = materialize_channels(facts)?;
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
    config: CoordinatorRuntimeFilterDeploymentCompilerConfig,
) -> Result<EncodedRuntimeFilterDeployment, DistributedQueryError> {
    let input = DeploymentInput::from_sealed(view.clone())?;
    if input.channels.is_empty() {
        return Err(compilation_error(
            "runtime filter nonempty handoff has no channel facts",
        ));
    }
    let grouped = bindings_by_channel(&input.bindings);
    validate_channel_bindings(&input.channels, &grouped)?;
    let roles = build_roles(
        &input.channels,
        &grouped,
        &input.instances,
        input.topology.len(),
    )?;
    let feedback =
        compile_feedback_declaration(&input.channels, &grouped, &roles, &input.topology)?;

    let lifecycle_input = config.lifecycle.to_wire();
    let deployment_policy = CoordinatorRuntimeFilterDeploymentPolicy::derive(
        input.policies,
        input.topology.len(),
        config.runtime_worker_count,
        lifecycle_input.delivery_expire_ms,
        lifecycle_input.query_expire_ms,
    )
    .map_err(|error| compilation_error(error.to_string()))?;

    let mut local_roles: BTreeMap<u32, Vec<(u32, &RoleChannel)>> = BTreeMap::new();
    for (&channel, role) in &roles {
        // Aggregators also host a producer. Visit each participant once per channel.
        for participant in role.producers.keys().chain(
            role.consumers
                .keys()
                .filter(|id| !role.producers.contains_key(*id)),
        ) {
            local_roles
                .entry(*participant)
                .or_default()
                .push((channel, role));
        }
    }
    let mut participants = Vec::with_capacity(input.topology.len());
    for &worker_index in input.topology.keys() {
        let participant_id = participant_id(worker_index)?;
        let install = participant_install(
            participant_id,
            &input.channels,
            &input.bindings,
            &input.instances,
            local_roles
                .get(&participant_id)
                .map(Vec::as_slice)
                .unwrap_or_default(),
            &input.topology,
            deployment_policy,
            &feedback.publications,
        )?;
        // A backend can host a task whose fragment has no filter binding. That
        // is a participant with no local role, not a participant without work:
        // it still establishes a query context, and its install is explicitly
        // empty rather than absent.
        let participant =
            if install.core_channels.is_empty() && install.routing_channels.is_empty() {
                CoordinatorRuntimeFilterParticipant::without_local_role(worker_index)
            } else {
                CoordinatorRuntimeFilterParticipant::active(worker_index, install)
            }
            .map_err(|error| compilation_error(error.to_string()))?;
        participants.push(participant);
    }
    let deployment = CoordinatorRuntimeFilterDeployment::new(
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
        if !scheduled.contains(&entry.worker_index()) {
            continue;
        }
        let process_id = entry.process_id();
        if topology
            .insert(
                entry.worker_index(),
                ParticipantTopology {
                    endpoint: entry.endpoint().to_string(),
                    process_id,
                },
            )
            .is_some()
        {
            return Err(compilation_error(format!(
                "runtime filter frozen topology repeats backend {}",
                entry.worker_index()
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
) -> Result<(BTreeMap<u32, ChannelSpec>, Vec<RuntimeFilterChannelPolicy>), DistributedQueryError> {
    let mut channels = BTreeMap::new();
    let mut policies = Vec::new();
    for fact in facts.channels() {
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
        let availability_coverage = coverage(fact.availability_coverage())?;
        let terminal_coverage = coverage(fact.terminal_coverage())?;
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
        if !topology.contains_key(&placement.worker_index()) {
            return Err(compilation_error(format!(
                "scheduled backend {} is absent from frozen topology",
                placement.worker_index()
            )));
        }
        let instance = placement.task_key();
        if instance.high() == 0 && instance.low() == 0 {
            return Err(compilation_error(
                "runtime filter placement has a zero fragment catalog name",
            ));
        }
        placements
            .entry(placement.fragment_id())
            .or_default()
            .push((placement.worker_index(), instance));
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
        for (worker_index, instance) in placements_for_fragment {
            instances
                .entry((channel_id, binding_id, participant_id(*worker_index)?))
                .or_default()
                .insert(*instance);
        }
    }
    Ok((bindings, instances))
}

fn validate_channel_bindings(
    channels: &BTreeMap<u32, ChannelSpec>,
    bindings: &ChannelBindings<'_>,
) -> Result<(), DistributedQueryError> {
    for (&channel_id, channel) in channels {
        let mut producers = BTreeSet::new();
        let mut consumers = BTreeSet::new();
        for binding in bindings.get(&channel_id).into_iter().flatten() {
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
    bindings: &ChannelBindings<'_>,
    instances: &Instances,
    replica_redundancy: usize,
) -> Result<BTreeMap<u32, RoleChannel>, DistributedQueryError> {
    let mut all = BTreeMap::new();
    let mut next_edge = 1u32;
    for (&channel_id, channel) in channels {
        let mut role = RoleChannel::default();

        let bindings = &bindings[&channel_id];
        let requires_scope = bindings.iter().any(|binding| binding.required_scope);
        // Binding order followed by participant order is also the edge allocation order.
        let mut producers = Vec::new();
        let mut consumers = Vec::new();
        for binding in bindings {
            let id = binding.binding_id;
            for (&(_, _, participant), tasks) in
                instances.range((channel_id, id, 0)..=(channel_id, id, u32::MAX))
            {
                match binding.role {
                    BindingRole::Producer { completion } => {
                        role.completions.insert(completion);
                        role.producers.entry(participant).or_default().insert(id);
                        producers.push((id, participant));
                        for &task in tasks {
                            role.producer_instances.insert((id, task), participant);
                        }
                    }
                    BindingRole::Consumer { .. } if !requires_scope => {
                        role.consumers.entry(participant).or_default().insert(id);
                        consumers.push((id, participant));
                    }
                    BindingRole::Consumer { .. } => {}
                }
            }
        }
        if requires_scope {
            role.required_scope_producer =
                Some(required_scope_producer(channel_id, &producers, instances)?);
            all.insert(channel_id, role);
            continue;
        }
        let local = role.producers.len() == 1 && role.producers.keys().eq(role.consumers.keys());
        if local || coverage_is_any_of(&channel.availability_coverage) {
            let senders = role
                .producers
                .keys()
                .copied()
                .take(replica_redundancy.max(1))
                .collect::<BTreeSet<_>>();
            for (producer, sender) in producers {
                if !senders.contains(&sender) {
                    continue;
                }
                for &(consumer, participant) in &consumers {
                    role.add_route(Route {
                        edge_id: allocate_edge(&mut next_edge)?,
                        kind: RouteKind::Direct,
                        from_participant: sender,
                        from_binding: producer,
                        to_participant: participant,
                        to_binding: consumer,
                    });
                }
            }
        } else {
            let aggregator = *role.producers.keys().next().ok_or_else(|| {
                compilation_error(format!(
                    "runtime filter channel {channel_id} has no producer participant"
                ))
            })?;
            role.aggregator = Some(aggregator);
            for (producer, participant) in producers {
                role.add_route(Route {
                    edge_id: allocate_edge(&mut next_edge)?,
                    kind: RouteKind::ToAggregator,
                    from_participant: participant,
                    from_binding: producer,
                    to_participant: aggregator,
                    to_binding: producer,
                });
            }
            for (consumer, participant) in consumers {
                role.add_route(Route {
                    edge_id: allocate_edge(&mut next_edge)?,
                    kind: RouteKind::FromAggregator,
                    from_participant: aggregator,
                    from_binding: consumer,
                    to_participant: participant,
                    to_binding: consumer,
                });
            }
        }
        all.insert(channel_id, role);
    }
    Ok(all)
}

/// Project the sealed deployment into one immutable FE declaration and the
/// matching participant-local publication fields.  This is intentionally one
/// compilation step so later admission cannot authorize a publisher the BE
/// install did not receive.
fn compile_feedback_declaration(
    channels: &BTreeMap<u32, ChannelSpec>,
    bindings: &ChannelBindings<'_>,
    roles: &BTreeMap<u32, RoleChannel>,
    topology: &BTreeMap<usize, ParticipantTopology>,
) -> Result<FeedbackCompilation, DistributedQueryError> {
    let mut declarations = Vec::new();
    let mut publications = BTreeMap::new();
    for (&channel_id, channel) in channels {
        let bindings = &bindings[&channel_id];
        let required_scope_scans = bindings
            .iter()
            .filter(|binding| binding.required_scope)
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
        let content_demand = bindings.iter().any(|binding| binding.content_demand);
        let required_scope_producer = roles[&channel_id].required_scope_producer;
        let (owner, participants) = if let Some((participant, _)) = required_scope_producer {
            if !matches!(
                channel.terminal_coverage.kind,
                Some(filter::runtime_filter_coverage::Kind::AllOf(_))
            ) {
                return Err(required_error());
            }
            (
                CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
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
        let mut scan_bindings = Vec::new();
        let mut wait_bindings = Vec::new();
        for &binding in bindings {
            // Only scalar feedback domains are representable. Required scope
            // independently participates in wait eligibility, including temporal keys.
            if let BindingRole::Consumer {
                feedback_scan_type: Some(value_type),
                ..
            } = &binding.role
                && value_type.value_type().temporal().is_none()
            {
                scan_bindings.push(CoordinatorRuntimeFilterFeedbackScanBinding {
                    fragment_id: binding.fragment_id,
                    plan_node_id: binding.node_id,
                    binding_id: binding.binding_id,
                    data_type: value_type.data_type().clone(),
                });
            } else if !binding.required_scope {
                continue;
            }
            wait_bindings.push(binding);
        }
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
            let worker_index = usize::try_from(participant_id - 1).map_err(|_| {
                compilation_error("runtime filter feedback publisher cannot map to a backend")
            })?;
            let backend = topology.get(&worker_index).ok_or_else(|| {
                compilation_error(format!(
                    "runtime filter feedback publisher references non-live participant {participant_id}"
                ))
            })?;
            publisher_slots.push(CoordinatorRuntimeFilterFeedbackPublisherSlot {
                participant_id,
                worker_process_id: backend.process_id,
                owner,
            });
            let publisher_owner = match owner {
                CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource => {
                    filter::RuntimeFilterOutboundMaterializationOwner::DirectSource as i32
                }
                CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator => {
                    filter::RuntimeFilterOutboundMaterializationOwner::Aggregator as i32
                }
            };
            if publications
                .insert(
                    (participant_id, channel_id),
                    filter::RuntimeFilterCoordinatorFeedbackPublication {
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
        for binding in wait_bindings {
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
        declarations.push(CoordinatorRuntimeFilterFeedbackChannel {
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
        declaration: CoordinatorRuntimeFilterFeedbackDeclaration::new(declarations)?,
        publications,
    })
}

/// The required physical stage guarantees one task for the complete R stream.
fn required_scope_producer(
    channel_id: u32,
    producers: &[(u32, u32)],
    instances: &Instances,
) -> Result<(u32, UniqueId), DistributedQueryError> {
    let mut producers = producers.iter().flat_map(|&(binding, participant)| {
        instances[&(channel_id, binding, participant)]
            .iter()
            .map(move |&task| (participant, task))
    });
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
    declarations: &mut Vec<CoordinatorRuntimeFilterFeedbackChannel>,
    publications: &mut BTreeMap<(u32, u32), filter::RuntimeFilterCoordinatorFeedbackPublication>,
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
) -> Result<Option<(CoordinatorRuntimeFilterFeedbackPublisherOwner, Vec<u32>)>, DistributedQueryError>
{
    let Some(role) = role else {
        return Ok(None);
    };
    match channel.terminal_coverage.kind.as_ref() {
        Some(filter::runtime_filter_coverage::Kind::AllOf(_)) => {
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
                        CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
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
                CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                vec![aggregator],
            )))
        }
        Some(filter::runtime_filter_coverage::Kind::AnyOf(_)) => {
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
                CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
                publishers,
            )))
        }
        Some(filter::runtime_filter_coverage::Kind::LeafWitnessId(_)) | None => Ok(None),
    }
}

fn participant_install(
    participant: u32,
    channels: &BTreeMap<u32, ChannelSpec>,
    bindings: &BTreeMap<u32, BindingSpec>,
    instances: &Instances,
    roles: &[(u32, &RoleChannel)],
    topology: &BTreeMap<usize, ParticipantTopology>,
    deployment_policy: CoordinatorRuntimeFilterDeploymentPolicy,
    publications: &BTreeMap<(u32, u32), filter::RuntimeFilterCoordinatorFeedbackPublication>,
) -> Result<filter::RuntimeFilterParticipantInstall, DistributedQueryError> {
    let mut core_channels = Vec::new();
    let mut routing_channels = Vec::new();
    for &(channel_id, role) in roles {
        let channel = &channels[&channel_id];
        core_channels.push(core_channel(
            participant,
            channel,
            bindings,
            instances,
            role,
            deployment_policy,
            publications.get(&(participant, channel_id)),
        )?);
        routing_channels.push(routing_channel(participant, channel_id, role, topology)?);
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
    policy: CoordinatorRuntimeFilterDeploymentPolicy,
    coordinator_feedback_publication: Option<&filter::RuntimeFilterCoordinatorFeedbackPublication>,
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
            for (_, tasks) in instances.range(
                (channel.channel_id, binding_id, 0)..=(channel.channel_id, binding_id, u32::MAX),
            ) {
                expected.extend(tasks.iter().copied());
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
        let Some(route_ids) = role.deliveries.get(&(participant, *binding_id)) else {
            return Err(compilation_error(format!(
                "runtime filter consumer binding {binding_id} has no inbound delivery route"
            )));
        };
        let profile = artifact_profile(channel, capabilities)?;
        consumers.push(filter::RuntimeFilterConsumerDeployment {
            binding_id: *binding_id,
            activation: Some(*activation),
            capabilities: capabilities.iter().copied().map(capability_wire).collect(),
            artifact_profile: Some(profile),
            route_edge_ids: route_ids.clone(),
            expected_tasks: expected.into_iter().map(unique_id_wire).collect(),
        });
    }
    // Senders need a materialization group even without a local consumer.
    for route in role
        .outbound_routes(participant)
        .filter(|route| matches!(route.kind, RouteKind::Direct | RouteKind::FromAggregator))
    {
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
        completion_requirement: channel_completion(&role.completions, channel.channel_id)?,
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
        coordinator_feedback_publication: coordinator_feedback_publication.cloned(),
    })
}

fn routing_channel(
    participant: u32,
    channel_id: u32,
    role: &RoleChannel,
    topology: &BTreeMap<usize, ParticipantTopology>,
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
    let inbound_edges = role
        .inbound
        .get(&participant)
        .into_iter()
        .flatten()
        .map(|&index| &role.routes[index])
        .map(|route| routing_edge(route, false, topology))
        .collect::<Result<Vec<_>, _>>()?;
    let outbound_edges = role
        .outbound_routes(participant)
        .map(|route| routing_edge(route, true, topology))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(filter::RuntimeFilterChannelRoutingView {
        channel_id,
        local_roles: local_roles.into_iter().map(route_role_wire).collect(),
        producer_instances: role
            .producer_instances
            .iter()
            .map(|(&(binding_id, task_key), &participant_id)| {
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
                    worker_process_id: endpoint.process_id.to_bytes().to_vec(),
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
    value: RuntimeFilterCoverageFacts,
) -> Result<filter::RuntimeFilterCoverage, DistributedQueryError> {
    use filter::runtime_filter_coverage::Kind;
    let kind = match value {
        RuntimeFilterCoverageFacts::LeafWitnessId(id) => {
            Kind::LeafWitnessId(require_nonzero(id, "coverage witness id")?)
        }
        RuntimeFilterCoverageFacts::AllOf(children) => {
            if children.is_empty() {
                return Err(compilation_error(
                    "runtime filter AllOf coverage must be nonempty",
                ));
            }
            Kind::AllOf(filter::RuntimeFilterCoverageAllOf {
                children: children
                    .into_iter()
                    .map(coverage)
                    .collect::<Result<_, _>>()?,
            })
        }
        RuntimeFilterCoverageFacts::AnyOf(children) => {
            if children.is_empty() {
                return Err(compilation_error(
                    "runtime filter AnyOf coverage must be nonempty",
                ));
            }
            Kind::AnyOf(filter::RuntimeFilterCoverageAnyOf {
                children: children
                    .into_iter()
                    .map(coverage)
                    .collect::<Result<_, _>>()?,
            })
        }
    };
    Ok(filter::RuntimeFilterCoverage { kind: Some(kind) })
}

fn coverage_leaves(
    coverage: &filter::RuntimeFilterCoverage,
    output: &mut BTreeSet<u32>,
) -> Result<(), DistributedQueryError> {
    match coverage
        .kind
        .as_ref()
        .ok_or_else(|| compilation_error("runtime filter coverage is missing its kind"))?
    {
        filter::runtime_filter_coverage::Kind::LeafWitnessId(id) => {
            if !output.insert(require_nonzero(*id, "coverage witness id")?) {
                return Err(compilation_error(format!(
                    "runtime filter coverage repeats witness {id}"
                )));
            }
        }
        filter::runtime_filter_coverage::Kind::AllOf(all) => {
            for child in &all.children {
                coverage_leaves(child, output)?;
            }
        }
        filter::runtime_filter_coverage::Kind::AnyOf(any) => {
            for child in &any.children {
                coverage_leaves(child, output)?;
            }
        }
    }
    Ok(())
}

fn coverage_is_any_of(coverage: &filter::RuntimeFilterCoverage) -> bool {
    matches!(
        coverage.kind,
        Some(filter::runtime_filter_coverage::Kind::AnyOf(_))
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
    completions: &BTreeSet<i32>,
    channel_id: u32,
) -> Result<i32, DistributedQueryError> {
    if completions.len() > 1 {
        return Err(compilation_error(format!(
            "runtime filter channel {channel_id} has incompatible producer completion requirements"
        )));
    }
    completions.first().copied().ok_or_else(|| {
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
fn participant_id(worker_index: usize) -> Result<u32, DistributedQueryError> {
    let value = worker_index.checked_add(1).ok_or_else(|| {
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

    fn broadcast_channel(id: u32) -> ChannelSpec {
        use filter::{
            RuntimeFilterCoverage, RuntimeFilterCoverageAnyOf, runtime_filter_coverage::Kind,
        };
        let mut channel = membership_channel(Some([9; 32]));
        channel.channel_id = id;
        channel.policy.max_contribution_bytes = 4096;
        channel.terminal_coverage = RuntimeFilterCoverage {
            kind: Some(Kind::AnyOf(RuntimeFilterCoverageAnyOf {
                children: vec![RuntimeFilterCoverage {
                    kind: Some(Kind::LeafWitnessId(7)),
                }],
            })),
        };
        channel.availability_coverage = channel.terminal_coverage.clone();
        channel
    }

    fn binding(channel_id: u32, binding_id: u32, producer: bool) -> BindingSpec {
        BindingSpec {
            binding_id,
            channel_id,
            fragment_id: binding_id,
            node_id: 1,
            witness: producer.then_some(7),
            role: if producer {
                BindingRole::Producer { completion: 1 }
            } else {
                BindingRole::Consumer {
                    capabilities: BTreeSet::from([Capability::Membership]),
                    activation: Default::default(),
                    feedback_scan_type: Some(novarocks_physical_plan::ValueType::new(
                        arrow::datatypes::DataType::Int64,
                        false,
                    )),
                }
            },
            feedback_wait: Some(CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible),
            content_demand: false,
            required_scope: false,
        }
    }

    fn topology(count: usize) -> BTreeMap<usize, ParticipantTopology> {
        (0..count)
            .map(|index| {
                (
                    index,
                    ParticipantTopology {
                        endpoint: format!("host-{index}:9070"),
                        process_id: novarocks_cluster_types::testkit::worker_process_id(),
                    },
                )
            })
            .collect()
    }

    #[test]
    fn broadcast_feedback_keeps_scan_order_and_reports_the_first_wait_error() {
        use novarocks_physical_plan::wait_graph::{CycleWitness, WaitEdgeKind, WaitNode};
        let channels = BTreeMap::from([(7, broadcast_channel(7))]);
        let mut bindings = BTreeMap::new();
        let mut instances = Instances::new();
        for id in [7, 23, 10, 17] {
            bindings.insert(id, binding(7, id, id == 7));
            instances.insert((7, id, 1), BTreeSet::from([UniqueId::new(5, id.into())]));
        }
        let compile = |bindings: &BTreeMap<u32, BindingSpec>| {
            let grouped = bindings_by_channel(bindings);
            validate_channel_bindings(&channels, &grouped)?;
            let roles = build_roles(&channels, &grouped, &instances, 1)?;
            compile_feedback_declaration(&channels, &grouped, &roles, &topology(1))
        };
        let feedback = compile(&bindings).unwrap();
        let declaration = feedback.declaration.channels().next().unwrap();
        assert_eq!(
            declaration
                .scan_bindings
                .iter()
                .map(|scan| (scan.fragment_id, scan.binding_id))
                .collect::<Vec<_>>(),
            [(10, 10), (17, 17), (23, 23)]
        );
        assert_eq!(
            declaration.wait_eligibility,
            CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible
        );
        assert_eq!(declaration.publishers.len(), 1);
        assert_eq!(declaration.publishers[0].participant_id, 1);
        assert_eq!(
            declaration.publishers[0].owner,
            CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource
        );

        let filter = WaitNode::Filter(novarocks_physical_plan::RuntimeFilterId::new(7));
        bindings.get_mut(&17).unwrap().feedback_wait = Some(
            CoordinatorRuntimeFilterFeedbackWaitEligibility::IneligibleCycle {
                witness: std::sync::Arc::new(CycleWitness {
                    nodes: Box::from([filter, filter]),
                    edges: Box::from([BTreeSet::from([WaitEdgeKind::SplitFeedbackWait])]),
                }),
            },
        );
        bindings.get_mut(&23).unwrap().feedback_wait = None;
        assert!(
            compile(&bindings)
                .err()
                .unwrap()
                .to_string()
                .contains("inconsistent scan wait eligibility")
        );
        bindings.get_mut(&10).unwrap().feedback_wait = None;
        assert!(
            compile(&bindings)
                .err()
                .unwrap()
                .to_string()
                .contains("scan binding 10 lacks sealed feedback wait eligibility")
        );
    }

    #[test]
    fn temporal_scan_wait_is_checked_only_for_required_scope() {
        use filter::{
            RuntimeFilterCoverage, RuntimeFilterCoverageAllOf, runtime_filter_coverage::Kind,
        };
        use novarocks_scalar_types::{
            FunctionValueType, TemporalPrecision, TemporalType, ValueKind, ValueLayout,
            ValueTypeRef, ValueTypeStorageLifetime,
        };
        let mut scan = binding(7, 10, false);
        let BindingRole::Consumer {
            feedback_scan_type, ..
        } = &mut scan.role
        else {
            unreachable!()
        };
        let timestamp = TemporalType::Timestamp(TemporalPrecision::MICROSECONDS);
        let storage = ValueTypeStorageLifetime::pure();
        *feedback_scan_type = Some(
            FunctionValueType::try_from_value(
                ValueTypeRef::try_new(ValueKind::Temporal(timestamp), false, storage.clone())
                    .unwrap(),
                ValueLayout::try_new(&timestamp.carrier(), storage).unwrap(),
            )
            .unwrap(),
        );
        scan.feedback_wait = None;
        let task_key = UniqueId::new(5, 7);
        let instances = Instances::from([
            ((7, 7, 1), BTreeSet::from([task_key])),
            ((7, 10, 1), BTreeSet::from([UniqueId::new(5, 10)])),
        ]);
        let compile = |channel, scan| {
            let channels = BTreeMap::from([(7, channel)]);
            let bindings = BTreeMap::from([(7, binding(7, 7, true)), (10, scan)]);
            let grouped = bindings_by_channel(&bindings);
            let roles = build_roles(&channels, &grouped, &instances, 1)?;
            compile_feedback_declaration(&channels, &grouped, &roles, &topology(1))
        };
        assert_eq!(
            compile(broadcast_channel(7), scan.clone())
                .unwrap()
                .declaration
                .channels()
                .len(),
            0
        );

        scan.required_scope = true;
        let mut channel = broadcast_channel(7);
        channel.terminal_coverage = RuntimeFilterCoverage {
            kind: Some(Kind::AllOf(RuntimeFilterCoverageAllOf {
                children: vec![RuntimeFilterCoverage {
                    kind: Some(Kind::LeafWitnessId(7)),
                }],
            })),
        };
        channel.availability_coverage = channel.terminal_coverage.clone();
        assert!(
            compile(channel.clone(), scan.clone())
                .err()
                .unwrap()
                .to_string()
                .contains("scan binding 10 lacks sealed feedback wait eligibility")
        );
        scan.feedback_wait = Some(CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible);
        let feedback = compile(channel, scan).unwrap();
        let declared = feedback.declaration.channels().next().unwrap();
        assert!(declared.scan_bindings.is_empty());
        assert_eq!(
            declared.required_scope_scans,
            BTreeSet::from([ScanNodeKey::new(10, 1)])
        );
        assert_eq!(declared.required_scope_task_key, Some(task_key));
    }

    #[test]
    fn direct_and_aggregated_routes_project_only_the_participants_actual_edges() {
        use filter::{
            RuntimeFilterCoverage, RuntimeFilterCoverageAllOf, runtime_filter_coverage::Kind,
        };
        let mut aggregate = broadcast_channel(13);
        aggregate.availability_coverage = RuntimeFilterCoverage {
            kind: Some(Kind::AllOf(RuntimeFilterCoverageAllOf {
                children: vec![RuntimeFilterCoverage {
                    kind: Some(Kind::LeafWitnessId(7)),
                }],
            })),
        };
        aggregate.terminal_coverage = aggregate.availability_coverage.clone();
        let channels = BTreeMap::from([(7, broadcast_channel(7)), (13, aggregate)]);
        let mut bindings = BTreeMap::new();
        let mut instances = Instances::new();
        for (channel, id, producer, participants) in [
            (7, 11, true, [1, 2]),
            (7, 19, false, [2, 3]),
            (13, 17, true, [1, 2]),
            (13, 29, false, [2, 3]),
        ] {
            bindings.insert(id, binding(channel, id, producer));
            for participant in participants {
                instances.insert(
                    (channel, id, participant),
                    BTreeSet::from([UniqueId::new(id.into(), participant.into())]),
                );
            }
        }
        let grouped = bindings_by_channel(&bindings);
        validate_channel_bindings(&channels, &grouped).unwrap();
        let roles = build_roles(&channels, &grouped, &instances, 3).unwrap();
        let topology = topology(3);
        let policy = CoordinatorRuntimeFilterDeploymentPolicy::derive(
            [RuntimeFilterChannelPolicy {
                max_contribution_bytes: 4096,
                max_artifact_bytes: 4096,
                deadline_ms: 900,
                max_retries: 4,
            }],
            3,
            8,
            100,
            1000,
        )
        .unwrap();
        let install = |participant| {
            participant_install(
                participant,
                &channels,
                &bindings,
                &instances,
                &[(7, &roles[&7]), (13, &roles[&13])],
                &topology,
                policy,
                &BTreeMap::new(),
            )
            .unwrap()
        };
        let first = install(1);
        let second = install(2);
        let third = install(3);
        let edges = |routes: &[filter::RuntimeFilterRoutingEdgeView]| {
            routes
                .iter()
                .map(|edge| {
                    (
                        edge.route_edge_id,
                        edge.source.as_ref().unwrap().participant_id,
                        edge.target.as_ref().unwrap().participant_id,
                    )
                })
                .collect::<Vec<_>>()
        };
        for (index, producer) in [(0, 11), (1, 17)] {
            let view = &first.routing_channels[index];
            assert_eq!(
                view.producer_instances
                    .iter()
                    .map(|p| (p.binding_id, p.participant_id, p.task_key))
                    .collect::<Vec<_>>(),
                [
                    (
                        producer,
                        1,
                        Some(unique_id_wire(UniqueId::new(producer.into(), 1)))
                    ),
                    (
                        producer,
                        2,
                        Some(unique_id_wire(UniqueId::new(producer.into(), 2)))
                    )
                ]
            );
            assert!(first.core_channels[index].consumers.is_empty());
            assert_eq!(
                first.core_channels[index]
                    .outbound_materialization_groups
                    .len(),
                1
            );
            assert!(
                third.core_channels[index]
                    .outbound_materialization_groups
                    .is_empty()
            );
        }
        assert_eq!(
            edges(&first.routing_channels[0].outbound_edges),
            [(1, 1, 2), (2, 1, 3)]
        );
        assert_eq!(
            edges(&second.routing_channels[0].outbound_edges),
            [(3, 2, 2), (4, 2, 3)]
        );
        assert_eq!(
            edges(&second.routing_channels[0].inbound_edges),
            [(1, 1, 2), (3, 2, 2)]
        );
        assert_eq!(
            edges(&third.routing_channels[0].inbound_edges),
            [(2, 1, 3), (4, 2, 3)]
        );
        assert_eq!(
            edges(&first.routing_channels[1].inbound_edges),
            [(5, 1, 1), (6, 2, 1)]
        );
        assert_eq!(
            edges(&first.routing_channels[1].outbound_edges),
            [(5, 1, 1), (7, 1, 2), (8, 1, 3)]
        );
        assert_eq!(
            edges(&second.routing_channels[1].outbound_edges),
            [(6, 2, 1)]
        );
        assert_eq!(
            edges(&second.routing_channels[1].inbound_edges),
            [(7, 1, 2)]
        );
        assert_eq!(edges(&third.routing_channels[1].inbound_edges), [(8, 1, 3)]);
        assert_eq!(
            first.core_channels[0].outbound_materialization_groups[0].route_edge_ids,
            [1, 2]
        );
        assert_eq!(
            first.core_channels[1].outbound_materialization_groups[0].route_edge_ids,
            [7, 8]
        );
        assert_eq!(
            second.core_channels[0].outbound_materialization_groups[0].route_edge_ids,
            [3, 4]
        );
        assert_eq!(second.core_channels[0].consumers[0].route_edge_ids, [1, 3]);
        assert_eq!(third.core_channels[0].consumers[0].route_edge_ids, [2, 4]);
        assert_eq!(first.core_channels[1].producers[0].expected_tasks.len(), 2);
    }

    #[derive(Clone, Copy, Debug)]
    enum Source {
        PartitionedJoin,
        ColocatedJoin,
        BroadcastJoin,
        SingletonJoin,
        ContentDemand,
        RequiredScope,
        AggregateTopN,
    }

    const PRODUCER: u32 = 11;
    const CONSUMER: u32 = 19;

    /// One filter as `materialize_channels` and `materialize_bindings` state it.
    fn sourced_channel(source: Source) -> (ChannelSpec, BindingSpec, BindingSpec) {
        use filter::{
            RuntimeFilterCoverage, RuntimeFilterCoverageAllOf, runtime_filter_coverage::Kind,
        };
        let mut channel = broadcast_channel(7);
        let leaf = RuntimeFilterCoverage {
            kind: Some(Kind::LeafWitnessId(7)),
        };
        match source {
            Source::BroadcastJoin => {}
            Source::ColocatedJoin | Source::SingletonJoin => channel.terminal_coverage = leaf,
            Source::PartitionedJoin
            | Source::ContentDemand
            | Source::RequiredScope
            | Source::AggregateTopN => {
                channel.terminal_coverage = RuntimeFilterCoverage {
                    kind: Some(Kind::AllOf(RuntimeFilterCoverageAllOf {
                        children: vec![leaf],
                    })),
                };
            }
        }
        channel.availability_coverage = channel.terminal_coverage.clone();
        let producer = binding(7, PRODUCER, true);
        let mut consumer = binding(7, CONSUMER, false);
        match source {
            Source::AggregateTopN => {
                channel.logical_domain.contract.as_mut().unwrap().kind = Some(
                    plan::runtime_filter_contract::Kind::Ordered(Default::default()),
                );
                channel.membership_schema_digest = None;
                channel.lifecycle = filter::RuntimeFilterLifecycle::MonotonicUpdates as i32;
            }
            Source::ContentDemand => consumer.content_demand = true,
            Source::RequiredScope => consumer.required_scope = true,
            _ => {}
        }
        if matches!(source, Source::SingletonJoin | Source::RequiredScope) {
            let BindingRole::Consumer {
                feedback_scan_type, ..
            } = &mut consumer.role
            else {
                unreachable!()
            };
            *feedback_scan_type = None;
        }
        if matches!(source, Source::SingletonJoin) {
            consumer.feedback_wait = None;
        }
        (channel, producer, consumer)
    }

    fn expected_tasks(channel: &filter::RuntimeFilterChannelDeployment) -> Vec<common::UniqueId> {
        channel
            .producers
            .iter()
            .flat_map(|producer| producer.expected_tasks.iter().cloned())
            .collect()
    }

    fn cycle_wait() -> CoordinatorRuntimeFilterFeedbackWaitEligibility {
        use novarocks_physical_plan::wait_graph::{CycleWitness, WaitEdgeKind, WaitNode};
        let filter = WaitNode::Filter(novarocks_physical_plan::RuntimeFilterId::new(7));
        CoordinatorRuntimeFilterFeedbackWaitEligibility::IneligibleCycle {
            witness: std::sync::Arc::new(CycleWitness {
                nodes: Box::from([filter, filter]),
                edges: Box::from([BTreeSet::from([WaitEdgeKind::SplitFeedbackWait])]),
            }),
        }
    }

    /// Edge id, sending participant, receiving participant.
    type Edges = Vec<(u32, u32, u32)>;

    fn edges(role: &RoleChannel) -> Edges {
        role.routes
            .iter()
            .map(|route| (route.edge_id, route.from_participant, route.to_participant))
            .collect()
    }

    type Publisher = (CoordinatorRuntimeFilterFeedbackPublisherOwner, Vec<u32>);

    fn publisher(channel: &CoordinatorRuntimeFilterFeedbackChannel) -> Publisher {
        (
            channel.publishers[0].owner,
            channel
                .publishers
                .iter()
                .inspect(|slot| assert_eq!(slot.owner, channel.publishers[0].owner))
                .map(|slot| slot.participant_id)
                .collect(),
        )
    }

    struct RouteCase {
        source: Source,
        /// Producer tasks with the participant that hosts each.
        producers: Vec<(u32, UniqueId)>,
        consumers: Vec<u32>,
        aggregator: Option<u32>,
        routes: Edges,
        /// Tasks each producing participant waits for.
        tasks: Vec<(u32, Vec<UniqueId>)>,
        publisher: Option<Publisher>,
        wait: CoordinatorRuntimeFilterFeedbackWaitEligibility,
    }

    #[test]
    fn every_producer_kind_keeps_its_routes_expected_tasks_and_publishers() {
        use CoordinatorRuntimeFilterFeedbackPublisherOwner::{Aggregator, DirectSource};
        use CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible;
        let t1 = UniqueId::new(5, 1);
        let t2 = UniqueId::new(5, 2);
        let two = vec![(1, t1), (2, t2)];
        let gathered = vec![(1, 1, 1), (2, 2, 1), (3, 1, 2), (4, 1, 3)];
        let gathered_tasks = vec![(1, vec![t1, t2]), (2, vec![t2])];
        let one = vec![(1, t1)];
        let one_task = vec![(1, vec![t1])];

        let rows = vec![
            RouteCase {
                source: Source::PartitionedJoin,
                producers: two.clone(),
                consumers: vec![2, 3],
                aggregator: Some(1),
                routes: gathered.clone(),
                tasks: gathered_tasks.clone(),
                publisher: Some((Aggregator, vec![1])),
                wait: Eligible,
            },
            RouteCase {
                source: Source::ColocatedJoin,
                producers: two.clone(),
                consumers: vec![2, 3],
                aggregator: Some(1),
                routes: gathered.clone(),
                tasks: gathered_tasks.clone(),
                publisher: None,
                wait: Eligible,
            },
            RouteCase {
                source: Source::BroadcastJoin,
                producers: two.clone(),
                consumers: vec![2, 3],
                aggregator: None,
                routes: vec![(1, 1, 2), (2, 1, 3), (3, 2, 2), (4, 2, 3)],
                tasks: vec![(1, vec![t1]), (2, vec![t2])],
                publisher: Some((DirectSource, vec![1, 2])),
                wait: Eligible,
            },
            RouteCase {
                source: Source::PartitionedJoin,
                producers: vec![(1, t1), (1, t2)],
                consumers: vec![1],
                aggregator: None,
                routes: vec![(1, 1, 1)],
                tasks: vec![(1, vec![t1, t2])],
                publisher: None,
                wait: Eligible,
            },
            RouteCase {
                source: Source::SingletonJoin,
                producers: one.clone(),
                consumers: vec![1],
                aggregator: None,
                routes: vec![(1, 1, 1)],
                tasks: one_task.clone(),
                publisher: None,
                wait: Eligible,
            },
            RouteCase {
                source: Source::BroadcastJoin,
                producers: one.clone(),
                consumers: vec![1],
                aggregator: None,
                routes: vec![(1, 1, 1)],
                tasks: one_task.clone(),
                publisher: Some((DirectSource, vec![1])),
                wait: Eligible,
            },
            RouteCase {
                source: Source::ContentDemand,
                producers: two.clone(),
                consumers: vec![2, 3],
                aggregator: Some(1),
                routes: gathered.clone(),
                tasks: gathered_tasks.clone(),
                publisher: Some((Aggregator, vec![1])),
                wait: Eligible,
            },
            RouteCase {
                source: Source::ContentDemand,
                producers: one.clone(),
                consumers: vec![1],
                aggregator: None,
                routes: vec![(1, 1, 1)],
                tasks: one_task.clone(),
                publisher: Some((DirectSource, vec![1])),
                wait: Eligible,
            },
            RouteCase {
                source: Source::RequiredScope,
                producers: one,
                consumers: vec![1],
                aggregator: None,
                routes: vec![],
                tasks: one_task,
                publisher: Some((DirectSource, vec![1])),
                wait: Eligible,
            },
            RouteCase {
                source: Source::AggregateTopN,
                producers: two.clone(),
                consumers: vec![2, 3],
                aggregator: Some(1),
                routes: gathered.clone(),
                tasks: gathered_tasks.clone(),
                publisher: None,
                wait: Eligible,
            },
            RouteCase {
                source: Source::PartitionedJoin,
                producers: two,
                consumers: vec![2, 3],
                aggregator: Some(1),
                routes: gathered,
                tasks: gathered_tasks,
                publisher: Some((Aggregator, vec![1])),
                wait: cycle_wait(),
            },
        ];
        let topology = topology(3);
        let policy = CoordinatorRuntimeFilterDeploymentPolicy::derive(
            [RuntimeFilterChannelPolicy {
                max_contribution_bytes: 4096,
                max_artifact_bytes: 4096,
                deadline_ms: 900,
                max_retries: 4,
            }],
            3,
            8,
            100,
            1000,
        )
        .unwrap();
        for (index, row) in rows.into_iter().enumerate() {
            let RouteCase {
                source,
                producers,
                consumers,
                aggregator,
                routes,
                tasks,
                publisher: published,
                wait,
            } = row;
            let label = format!("row {index}: {source:?}");
            let (channel, producer, mut consumer) = sourced_channel(source);
            if consumer.feedback_wait.is_some() {
                consumer.feedback_wait = Some(wait.clone());
            }
            let channels = BTreeMap::from([(7, channel)]);
            let bindings = BTreeMap::from([(PRODUCER, producer), (CONSUMER, consumer)]);
            let mut instances = Instances::new();
            for &(participant, task) in &producers {
                instances
                    .entry((7, PRODUCER, participant))
                    .or_default()
                    .insert(task);
            }
            for &participant in &consumers {
                instances
                    .entry((7, CONSUMER, participant))
                    .or_default()
                    .insert(UniqueId::new(9, participant.into()));
            }
            let grouped = bindings_by_channel(&bindings);
            validate_channel_bindings(&channels, &grouped).unwrap();
            let roles = build_roles(&channels, &grouped, &instances, 3).unwrap();
            let role = &roles[&7];
            assert_eq!(role.aggregator, aggregator, "{label}");
            assert_eq!(edges(role), routes, "{label}");

            let feedback =
                compile_feedback_declaration(&channels, &grouped, &roles, &topology).unwrap();
            let installed = role
                .producers
                .keys()
                .map(|&participant| {
                    let install = participant_install(
                        participant,
                        &channels,
                        &bindings,
                        &instances,
                        &[(7, role)],
                        &topology,
                        policy,
                        &feedback.publications,
                    )
                    .unwrap();
                    (participant, expected_tasks(&install.core_channels[0]))
                })
                .collect::<Vec<_>>();
            let tasks = tasks
                .into_iter()
                .map(|(participant, tasks)| {
                    (
                        participant,
                        tasks.into_iter().map(unique_id_wire).collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(installed, tasks, "{label}");

            let declared = feedback.declaration.channels().collect::<Vec<_>>();
            assert_eq!(
                declared
                    .iter()
                    .map(|channel| publisher(channel))
                    .collect::<Vec<_>>(),
                published.into_iter().collect::<Vec<_>>(),
                "{label}"
            );
            if let [declared] = declared.as_slice() {
                assert_eq!(declared.wait_eligibility, wait, "{label}");
                assert_eq!(
                    declared.required_scope_task_key,
                    matches!(source, Source::RequiredScope).then_some(t1),
                    "{label}"
                );
            }
        }
    }

    #[test]
    fn a_required_scope_with_two_producer_tasks_is_refused() {
        let (channel, producer, consumer) = sourced_channel(Source::RequiredScope);
        let bindings = BTreeMap::from([(PRODUCER, producer), (CONSUMER, consumer)]);
        let instances = Instances::from([
            (
                (7, PRODUCER, 1),
                BTreeSet::from([UniqueId::new(5, 1), UniqueId::new(5, 2)]),
            ),
            ((7, CONSUMER, 1), BTreeSet::from([UniqueId::new(9, 1)])),
        ]);
        assert!(
            build_roles(
                &BTreeMap::from([(7, channel)]),
                &bindings_by_channel(&bindings),
                &instances,
                3,
            )
            .err()
            .unwrap()
            .to_string()
            .contains("has no unique local producer task")
        );
    }

    #[test]
    fn a_completed_plan_deploys_its_partitioned_and_broadcast_filters() {
        use crate::query_execution::attempt_runtime_filter_facts::AttemptRuntimeFilterFacts;
        use crate::query_execution::schedule::{SchedulingPlan, TaskPlacement};
        use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
        use novarocks_physical_plan::{
            FragmentCutDerivation,
            testkit::runtime_filter_binding::{
                BROADCAST_FILTER, BROADCAST_FRAGMENT, PARTITIONED_CONSUMER_FRAGMENT,
                PARTITIONED_FILTER, PARTITIONED_PRODUCER_FRAGMENT, numbered_plan,
            },
        };
        use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
        use novarocks_sql::compiler::SqlCompileControl;

        let plan = numbered_plan();
        let control = SqlCompileControl::unbounded();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let index = FragmentCutDerivation::try_new_observed(&plan, &mut work).unwrap();
        let facts =
            AttemptRuntimeFilterFacts::from_completed(&plan, index.bindings(), &control).unwrap();
        work.finish().unwrap();

        let placement = |fragment: u32, worker_index: usize| TaskPlacement {
            fragment_id: fragment,
            instance_index: worker_index,
            task_key: UniqueId::new(fragment.into(), worker_index as i64 + 1),
            worker_index,
            endpoint: RuntimeEndpoint::new("127.0.0.1", 9000 + worker_index as i32).unwrap(),
            scan_nodes: Vec::new(),
        };
        let by_fragment = [
            (PARTITIONED_PRODUCER_FRAGMENT, [0, 1]),
            (PARTITIONED_CONSUMER_FRAGMENT, [1, 2]),
            (BROADCAST_FRAGMENT, [0, 1]),
        ]
        .into_iter()
        .map(|(fragment, workers)| {
            (
                fragment,
                workers.map(|worker| placement(fragment, worker)).to_vec(),
            )
        })
        .collect::<BTreeMap<_, _>>();
        let schedule = SchedulingPlan {
            root_fragment_id: BROADCAST_FRAGMENT,
            root_task_key: by_fragment[&BROADCAST_FRAGMENT][0].task_key,
            root_worker_index: 0,
            by_fragment,
        };
        let view = RuntimeFilterDeploymentFactsView::new(&facts, &schedule);
        let topology = topology(3);
        let (channels, _) = materialize_channels(view).unwrap();
        let (bindings, instances) = materialize_bindings(view, &channels, &topology).unwrap();
        let grouped = bindings_by_channel(&bindings);
        validate_channel_bindings(&channels, &grouped).unwrap();
        let roles = build_roles(&channels, &grouped, &instances, 3).unwrap();

        assert_eq!(roles[&PARTITIONED_FILTER].aggregator, Some(1));
        assert_eq!(
            edges(&roles[&PARTITIONED_FILTER]),
            [(1, 1, 1), (2, 2, 1), (3, 1, 2), (4, 1, 3)]
        );
        assert_eq!(roles[&BROADCAST_FILTER].aggregator, None);
        assert_eq!(
            edges(&roles[&BROADCAST_FILTER]),
            [(5, 1, 1), (6, 1, 2), (7, 2, 1), (8, 2, 2)]
        );
        // The broadcast filter only reaches a join probe key, so only the
        // partitioned filter's scan learns its domain through the FE.
        let feedback =
            compile_feedback_declaration(&channels, &grouped, &roles, &topology).unwrap();
        assert_eq!(
            feedback
                .declaration
                .channels()
                .map(|channel| (channel.channel_id, publisher(channel)))
                .collect::<Vec<_>>(),
            [(
                PARTITIONED_FILTER,
                (
                    CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                    vec![1]
                )
            )]
        );
    }

    #[test]
    fn content_demand_authorizes_direct_feedback_only_for_its_full_local_coverage() {
        use filter::{
            RuntimeFilterCoverage, RuntimeFilterCoverageAllOf, runtime_filter_coverage::Kind,
        };

        let mut channel = membership_channel(Some([9; 32]));
        channel.terminal_coverage = RuntimeFilterCoverage {
            kind: Some(Kind::AllOf(RuntimeFilterCoverageAllOf {
                children: vec![RuntimeFilterCoverage {
                    kind: Some(Kind::LeafWitnessId(7)),
                }],
            })),
        };
        let mut role = RoleChannel::default();
        role.producers.insert(1, BTreeSet::from([7]));
        role.add_route(Route {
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
                CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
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
        let source = novarocks_cluster_types::testkit::worker_process_id();
        let target = novarocks_cluster_types::testkit::worker_process_id();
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
        assert_eq!(saved.worker_process_id, target.to_bytes());
        assert_eq!(remote(false).worker_process_id, source.to_bytes());
        // Reusing an endpoint in a later snapshot must not rewrite the saved
        // route of the current attempt.
        topology.get_mut(&1).unwrap().process_id =
            novarocks_cluster_types::testkit::worker_process_id();
        assert_eq!(saved.worker_process_id, target.to_bytes());
        let next = routing_edge(&route, true, &topology).unwrap();
        let Some(filter::runtime_filter_route_peer::Peer::Remote(next)) = next.peer.unwrap().peer
        else {
            panic!("replacement backend remains remote");
        };
        assert_eq!(next.endpoint, saved.endpoint);
        assert_ne!(next.worker_process_id, saved.worker_process_id);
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
