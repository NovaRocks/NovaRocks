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

//! Assign participants and routes in binding order on the original placement.
use super::{
    DeploymentError, declaration::CoordinatorRuntimeFilterFeedbackPublisherOwner, facts::*,
    schedule::*,
};
use novarocks_cluster_types::{UniqueId, WorkerProcessId};
use std::collections::{BTreeMap, BTreeSet};

fn compilation_error(message: impl Into<String>) -> DeploymentError {
    DeploymentError(message.into())
}
#[derive(Clone)]
pub struct BindingSpec {
    pub binding_id: u32,
    pub channel_id: u32,
    pub fragment_id: u32,
    pub node_id: i32,
    pub role: BindingRole,
    pub feedback_wait: Option<CoordinatorRuntimeFilterFeedbackWaitEligibility>,
    pub content_demand: bool,
    pub required_scope: bool,
}

#[derive(Clone)]
pub enum BindingRole {
    Producer,
    Consumer {
        capabilities: BTreeSet<RuntimeFilterArtifactCapability>,
        activation: RuntimeFilterConsumerActivation,
        feedback_scan_type: Option<novarocks_physical_plan::ValueType>,
    },
}

#[derive(Clone)]
pub struct ParticipantTopology {
    pub endpoint: String,
    pub process_id: WorkerProcessId,
}

#[derive(Clone, Copy)]
pub enum RouteKind {
    Direct,
    ToAggregator { membership: bool },
    FromAggregator,
}

#[derive(Clone, Copy)]
pub struct Route {
    pub edge_id: u32,
    pub kind: RouteKind,
    pub from_participant: u32,
    pub from_binding: u32,
    pub to_participant: u32,
    pub to_binding: u32,
}

#[derive(Default)]
pub struct RoleChannel {
    pub producer_binding: u32,
    pub feedback_bounds: bool,
    /// Participants that host a producer task.
    pub producers: BTreeSet<u32>,
    pub consumers: BTreeMap<u32, BTreeSet<u32>>,
    pub aggregator: Option<u32>,
    pub producer_instances: BTreeMap<(u32, UniqueId), u32>,
    pub required_scope_producer: Option<(u32, UniqueId)>,
    pub routes: Vec<Route>,
    pub inbound: BTreeMap<u32, Vec<usize>>,
    outbound: BTreeMap<u32, Vec<usize>>,
    pub deliveries: BTreeMap<(u32, u32), Vec<u32>>,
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

    pub fn outbound_routes(&self, participant: u32) -> impl Iterator<Item = &Route> {
        self.outbound
            .get(&participant)
            .into_iter()
            .flatten()
            .map(|&index| &self.routes[index])
    }
}

pub type ChannelBindings<'a> = BTreeMap<u32, Vec<&'a BindingSpec>>;

pub fn bindings_by_channel(bindings: &BTreeMap<u32, BindingSpec>) -> ChannelBindings<'_> {
    let mut grouped = ChannelBindings::new();
    for binding in bindings.values() {
        grouped.entry(binding.channel_id).or_default().push(binding);
    }
    grouped
}

pub type Instances = BTreeMap<(u32, u32, u32), BTreeSet<UniqueId>>;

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
pub fn sealed_topology(
    view: &RuntimeFilterScheduledView<'_>,
) -> Result<BTreeMap<usize, ParticipantTopology>, DeploymentError> {
    let scheduled = view
        .scheduled_backend_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    let live = view
        .frozen_live_backend_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    if let Some(unknown) = scheduled.difference(&live).next() {
        return Err(compilation_error(format!(
            "runtime filter schedule places work on backend {unknown} which is absent from the \
             frozen live-backend snapshot"
        )));
    }
    let mut topology = BTreeMap::new();
    for entry in &view.frozen_live_backends {
        if !scheduled.contains(&entry.worker_index) {
            continue;
        }
        let process_id = entry.process_id;
        if topology
            .insert(
                entry.worker_index,
                ParticipantTopology {
                    endpoint: entry.endpoint.to_string(),
                    process_id,
                },
            )
            .is_some()
        {
            return Err(compilation_error(format!(
                "runtime filter frozen topology repeats backend {}",
                entry.worker_index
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

pub fn materialize_bindings(
    facts: RuntimeFilterDeploymentFactsView<'_>,
    channels: &BTreeMap<u32, impl Sized>,
    topology: &BTreeMap<usize, ParticipantTopology>,
) -> Result<(BTreeMap<u32, BindingSpec>, Instances), DeploymentError> {
    let mut placements: BTreeMap<u32, Vec<(usize, UniqueId)>> = BTreeMap::new();
    for placement in facts.schedule.by_fragment.values().flatten() {
        if !topology.contains_key(&placement.worker_index) {
            return Err(compilation_error(format!(
                "scheduled backend {} is absent from frozen topology",
                placement.worker_index
            )));
        }
        let instance = placement.task_key;
        if instance.high() == 0 && instance.low() == 0 {
            return Err(compilation_error(
                "runtime filter placement has a zero fragment catalog name",
            ));
        }
        placements
            .entry(placement.fragment_id)
            .or_default()
            .push((placement.worker_index, instance));
    }
    let mut bindings = BTreeMap::new();
    let mut instances = Instances::new();
    for fact in facts.bindings {
        let binding_id = require_nonzero(fact.binding_id, "binding id")?;
        let channel_id = require_nonzero(fact.channel_id, "binding channel id")?;
        if !channels.contains_key(&channel_id) {
            return Err(compilation_error(format!(
                "runtime filter binding {binding_id} references unknown channel {channel_id}"
            )));
        }
        let placements_for_fragment = placements.get(&fact.fragment_id).ok_or_else(|| {
            compilation_error(format!(
                "runtime filter binding {binding_id} fragment {} has no validated placement",
                fact.fragment_id
            ))
        })?;
        if placements_for_fragment.is_empty() {
            return Err(compilation_error(format!(
                "runtime filter binding {binding_id} fragment {} has an empty placement",
                fact.fragment_id
            )));
        }
        let role = match fact.role.clone() {
            RuntimeFilterBindingRoleFacts::Producer => BindingRole::Producer,
            RuntimeFilterBindingRoleFacts::Consumer {
                capabilities,
                activation,
                feedback_scan_type,
                ..
            } => BindingRole::Consumer {
                capabilities: unique_capabilities(capabilities)?,
                activation,
                feedback_scan_type,
            },
        };
        let spec = BindingSpec {
            binding_id,
            channel_id,
            fragment_id: fact.fragment_id,
            node_id: fact.node_id,
            role,
            feedback_wait: fact.feedback_wait.clone(),
            content_demand: fact.content_demand,
            required_scope: fact.required_scope,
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

pub fn build_roles(
    channels: impl IntoIterator<Item = (u32, RuntimeFilterProducerWait, bool)>,
    bindings: &ChannelBindings<'_>,
    instances: &Instances,
) -> Result<BTreeMap<u32, RoleChannel>, DeploymentError> {
    let mut all = BTreeMap::new();
    let mut next_edge = 1u32;
    for (channel_id, producer_wait, join_membership) in channels {
        let bindings = &bindings[&channel_id];
        use super::facts::{feedback_connector_type, feedback_supports_bounds};
        let mut role = RoleChannel {
            feedback_bounds: bindings.iter().all(|binding| match &binding.role {
                BindingRole::Consumer {
                    feedback_scan_type: Some(ty),
                    ..
                } => feedback_connector_type(ty).is_some_and(feedback_supports_bounds),
                _ => true,
            }),
            ..RoleChannel::default()
        };
        let requires_scope = bindings.iter().any(|binding| binding.required_scope);
        // Binding order followed by participant order is also the edge allocation order.
        let mut consumers = Vec::new();
        for binding in bindings {
            let id = binding.binding_id;
            for (&(_, _, participant), tasks) in
                instances.range((channel_id, id, 0)..=(channel_id, id, u32::MAX))
            {
                match binding.role {
                    BindingRole::Producer => {
                        role.producer_binding = id;
                        role.producers.insert(participant);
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
                Some(required_scope_producer(channel_id, &role, instances)?);
            all.insert(channel_id, role);
            continue;
        }
        let producer = role.producer_binding;
        let producers = role.producers.clone();
        let local = producers.len() == 1 && producers.iter().eq(role.consumers.keys());
        if local || producer_wait == RuntimeFilterProducerWait::AnyReplica {
            for sender in producers {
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
            let aggregator = *producers.first().ok_or_else(|| {
                compilation_error(format!(
                    "runtime filter channel {channel_id} has no producer participant"
                ))
            })?;
            role.aggregator = Some(aggregator);
            for participant in producers {
                role.add_route(Route {
                    edge_id: allocate_edge(&mut next_edge)?,
                    kind: RouteKind::ToAggregator {
                        membership: join_membership,
                    },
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

/// The required physical stage guarantees one task for the complete R stream.
fn required_scope_producer(
    channel_id: u32,
    role: &RoleChannel,
    instances: &Instances,
) -> Result<(u32, UniqueId), DeploymentError> {
    let mut producers = role.producers.iter().flat_map(|&participant| {
        instances[&(channel_id, role.producer_binding, participant)]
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

/// A single complete sender reports to the FE. Other replicas keep their
/// normal artifact routes to all backend consumers.
pub fn feedback_publisher(
    role: &RoleChannel,
) -> Option<(CoordinatorRuntimeFilterFeedbackPublisherOwner, u32)> {
    let participant = role
        .routes
        .iter()
        .filter(|route| !matches!(route.kind, RouteKind::ToAggregator { .. }))
        .map(|route| route.from_participant)
        .min()?;
    let owner = if role.aggregator.is_some() {
        CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator
    } else {
        CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource
    };
    Some((owner, participant))
}

pub fn unique_capabilities(
    values: Vec<RuntimeFilterArtifactCapability>,
) -> Result<BTreeSet<RuntimeFilterArtifactCapability>, DeploymentError> {
    let values = values.into_iter().collect::<BTreeSet<_>>();
    if values.is_empty() {
        return Err(compilation_error(
            "runtime filter consumer capabilities must be nonempty",
        ));
    }
    Ok(values)
}

pub fn participant_id(worker_index: usize) -> Result<u32, DeploymentError> {
    let value = worker_index.checked_add(1).ok_or_else(|| {
        compilation_error("runtime filter backend index overflows participant identity")
    })?;
    u32::try_from(value).map_err(|_| {
        compilation_error("runtime filter backend index exceeds participant identity width")
    })
}

pub fn require_nonzero(value: u32, label: &str) -> Result<u32, DeploymentError> {
    if value == 0 {
        Err(compilation_error(format!(
            "runtime filter {label} must be nonzero"
        )))
    } else {
        Ok(value)
    }
}
fn allocate_edge(next: &mut u32) -> Result<u32, DeploymentError> {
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
    fn only_the_participants_that_send_complete_results_report_feedback() {
        let route = |edge_id, kind, from_participant, to_participant| Route {
            edge_id,
            kind,
            from_participant,
            from_binding: 7,
            to_participant,
            to_binding: 8,
        };
        let mut direct = RoleChannel::default();
        assert_eq!(feedback_publisher(&direct), None);
        direct.add_route(route(1, RouteKind::Direct, 2, 1));
        direct.add_route(route(2, RouteKind::Direct, 1, 1));
        direct.add_route(route(3, RouteKind::Direct, 1, 2));
        assert_eq!(
            feedback_publisher(&direct),
            Some((
                CoordinatorRuntimeFilterFeedbackPublisherOwner::DirectSource,
                1
            ))
        );

        let mut gathered = RoleChannel {
            aggregator: Some(1),
            ..Default::default()
        };
        gathered.add_route(route(1, RouteKind::ToAggregator { membership: true }, 1, 1));
        gathered.add_route(route(2, RouteKind::ToAggregator { membership: true }, 2, 1));
        assert_eq!(feedback_publisher(&gathered), None);
        gathered.add_route(route(3, RouteKind::FromAggregator, 1, 3));
        assert_eq!(
            feedback_publisher(&gathered),
            Some((
                CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
                1
            ))
        );
    }
}
