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

//! What deploying one plan's runtime filters reads about it.
//!
//! Channels and exact endpoint bindings, including the result of checking
//! optional split feedback waits against the completed physical wait graph.

use std::collections::BTreeMap;
use std::sync::Arc;

use novarocks_physical_plan::wait_graph::{CycleWitness, OperatorRef, WaitGraph, WaitGraphError};
use novarocks_physical_plan::{
    FragmentId as PhysicalFragmentId, JoinDistribution, NodeId, NodeKind, PhysicalPlan,
    RuntimeFilter, RuntimeFilterId, RuntimeFilterProducerTarget as PhysicalProducerTarget,
};
use novarocks_plan_codec::{PhysicalEncodeError, runtime_filter_comparator_digest};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

#[derive(Clone, Debug)]
pub(crate) enum AttemptRuntimeFilterLogicalDomainFacts {
    Membership {
        value_type: novarocks_physical_plan::ValueType,
        null_semantics: AttemptRuntimeFilterNullSemantics,
    },
    Ordered {
        keys: Vec<AttemptRuntimeFilterOrderKeyFacts>,
        inclusive: bool,
        comparator_digest: [u8; 32],
    },
}
#[derive(Clone, Debug)]
pub(crate) struct AttemptRuntimeFilterOrderKeyFacts {
    pub value_type: novarocks_physical_plan::ValueType,
    pub direction: AttemptRuntimeFilterSortDirection,
    pub null_order: AttemptRuntimeFilterNullOrder,
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum AttemptRuntimeFilterNullSemantics {
    NeverMatches,
    NullSafeEqual,
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum AttemptRuntimeFilterSortDirection {
    Ascending,
    Descending,
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum AttemptRuntimeFilterNullOrder {
    First,
    Last,
}
#[derive(Clone, Debug)]
pub(crate) enum AttemptRuntimeFilterBindingRoleFacts {
    Producer,
    Consumer {
        capabilities: Vec<AttemptRuntimeFilterArtifactCapability>,
        activation: AttemptRuntimeFilterConsumerActivation,
        #[cfg(test)]
        target: AttemptRuntimeFilterConsumerTarget,
        feedback_scan_type: Option<novarocks_physical_plan::ValueType>,
    },
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum AttemptRuntimeFilterArtifactCapability {
    Membership,
    OrderedRange,
    EmptyDomain,
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum AttemptRuntimeFilterConsumerActivation {
    BlockingSnapshot,
    NonBlockingLive(AttemptRuntimeFilterLateApplyGranularity),
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum AttemptRuntimeFilterLateApplyGranularity {
    Row,
    Batch,
    RowGroup,
    Split,
    File,
}
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) enum AttemptRuntimeFilterConsumerTarget {
    DirectInput { input_ordinal: u32 },
    SourceBoundary,
}

#[derive(Clone, Debug)]
pub(crate) struct AttemptRuntimeFilterChannelFacts {
    pub channel_id: u32,
    pub logical_domain: AttemptRuntimeFilterLogicalDomainFacts,
    pub producer_wait: RuntimeFilterProducerWait,
    pub join_membership: bool,
    pub required_consumer_capabilities: Vec<AttemptRuntimeFilterArtifactCapability>,
    pub policy: AttemptRuntimeFilterPolicyFacts,
}
/// How many of the filter's producer tasks one complete result needs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeFilterProducerWait {
    /// Every participant that hosts a producer task sees the whole build, so
    /// each one completes the filter on its own.
    AnyReplica,
    /// Each producer task sees its own part, so all of them must finish.
    AllTasks,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct AttemptRuntimeFilterPolicyFacts {
    pub max_contribution_bytes: u64,
    pub max_artifact_bytes: u64,
}
#[derive(Clone, Debug)]
pub(crate) struct AttemptRuntimeFilterDeploymentBindingFacts {
    pub binding_id: u32,
    pub channel_id: u32,
    pub fragment_id: u32,
    pub node_id: i32,
    pub role: AttemptRuntimeFilterBindingRoleFacts,
    pub feedback_wait: Option<CoordinatorRuntimeFilterFeedbackWaitEligibility>,
    pub content_demand: bool,
    pub required_scope: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CoordinatorRuntimeFilterFeedbackWaitEligibility {
    Eligible,
    IneligibleCycle { witness: Arc<CycleWitness> },
}

/// One plan's runtime filters, as the attempt that deploys them reads them.
#[derive(Clone, Debug, Default)]
pub(crate) struct AttemptRuntimeFilterFacts {
    channels: Vec<AttemptRuntimeFilterChannelFacts>,
    deployment_bindings: Vec<AttemptRuntimeFilterDeploymentBindingFacts>,
}

impl AttemptRuntimeFilterFacts {
    /// The same facts, from a completed plan's own runtime-filter contract.
    ///
    /// The package projection also returns the original indices needed to
    /// deploy the numbered endpoints without walking the attachments again.
    pub(crate) fn from_completed(
        plan: &PhysicalPlan,
        bindings: &[novarocks_physical_plan::RuntimeFilterBinding],
        control: &dyn PureCompileControl,
    ) -> Result<Self, PhysicalEncodeError> {
        let mut channels = Vec::with_capacity(plan.runtime_filters().len());
        for filter in plan.runtime_filters().values() {
            channels.push(completed_channel(plan, filter)?);
        }
        let mut deployment_bindings = Vec::new();
        for binding in bindings {
            let filter = &plan.runtime_filters()[&binding.filter];
            let role = match binding.role {
                novarocks_physical_plan::RuntimeFilterBindingRole::Producer => {
                    AttemptRuntimeFilterBindingRoleFacts::Producer
                }
                novarocks_physical_plan::RuntimeFilterBindingRole::Consumer(index) => {
                    let consumer = &filter.consumers[index];
                    let scan_type = match consumer.target {
                        novarocks_physical_plan::RuntimeFilterConsumerTarget::ScanField
                        | novarocks_physical_plan::RuntimeFilterConsumerTarget::AggregateTopNScan
                        | novarocks_physical_plan::RuntimeFilterConsumerTarget::ContentDemandScan =>
                        {
                            let value = consumer.endpoint.values.first().ok_or_else(|| {
                                format!(
                                    "runtime filter {} scan consumer has no value",
                                    filter.id.get()
                                )
                            })?;
                            let fragment = plan
                                .fragments()
                                .get(&consumer.endpoint.fragment)
                                .ok_or_else(|| {
                                    format!(
                                        "runtime filter {} scan consumer names an absent fragment",
                                        filter.id.get()
                                    )
                                })?;
                            let value = fragment.values().get(value).ok_or_else(|| {
                                format!(
                                    "runtime filter {} scan consumer names an absent value",
                                    filter.id.get()
                                )
                            })?;
                            Some(&value.ty)
                        }
                        novarocks_physical_plan::RuntimeFilterConsumerTarget::JoinProbeKey
                        | novarocks_physical_plan::RuntimeFilterConsumerTarget::RequiredScopeScan => {
                            None
                        }
                    };
                    completed_consumer_role(consumer, scan_type)?
                }
            };
            deployment_bindings.push(AttemptRuntimeFilterDeploymentBindingFacts {
                binding_id: binding.binding_id.get(),
                channel_id: filter.id.get(),
                fragment_id: binding.fragment.get(),
                node_id: wire_node_id(binding.node.get())?,
                role,
                feedback_wait: None,
                content_demand: match binding.role {
                    novarocks_physical_plan::RuntimeFilterBindingRole::Consumer(index) => matches!(
                        filter.consumers[index].target,
                        novarocks_physical_plan::RuntimeFilterConsumerTarget::ContentDemandScan
                    ),
                    novarocks_physical_plan::RuntimeFilterBindingRole::Producer => false,
                },
                required_scope: match binding.role {
                    novarocks_physical_plan::RuntimeFilterBindingRole::Consumer(index) => matches!(
                        filter.consumers[index].target,
                        novarocks_physical_plan::RuntimeFilterConsumerTarget::RequiredScopeScan
                    ),
                    novarocks_physical_plan::RuntimeFilterBindingRole::Producer => false,
                },
            });
        }
        seal_split_feedback_waits(plan, &mut deployment_bindings, control)?;
        Ok(Self {
            channels,
            deployment_bindings,
        })
    }

    pub(crate) fn channels(&self) -> &[AttemptRuntimeFilterChannelFacts] {
        &self.channels
    }

    pub(crate) fn deployment_bindings(&self) -> &[AttemptRuntimeFilterDeploymentBindingFacts] {
        &self.deployment_bindings
    }

    pub(crate) fn has_channels(&self) -> bool {
        !self.channels.is_empty()
    }
}

fn wire_node_id(node: u32) -> Result<i32, String> {
    i32::try_from(node).map_err(|_| format!("runtime filter node {node} exceeds the wire identity"))
}

const fn join_build_wait(distribution: JoinDistribution) -> RuntimeFilterProducerWait {
    match distribution {
        JoinDistribution::BroadcastBuild => RuntimeFilterProducerWait::AnyReplica,
        JoinDistribution::Partitioned
        | JoinDistribution::Colocated
        | JoinDistribution::Singleton => RuntimeFilterProducerWait::AllTasks,
    }
}

/// The one place that turns a producer into how its filter completes.
fn producer_wait(
    plan: &PhysicalPlan,
    filter: &RuntimeFilter,
) -> Result<RuntimeFilterProducerWait, String> {
    let producer = &filter.producer;
    match producer.target {
        PhysicalProducerTarget::JoinBuildKey { .. } => {
            let distribution = plan
                .fragments()
                .get(&producer.endpoint.fragment)
                .and_then(|fragment| fragment.nodes().get(&producer.endpoint.node))
                .and_then(|node| match &node.kind {
                    NodeKind::HashJoin { distribution, .. } => Some(*distribution),
                    _ => None,
                })
                .ok_or_else(|| {
                    format!(
                        "runtime filter {} build key producer is not on a hash join",
                        filter.id.get()
                    )
                })?;
            Ok(join_build_wait(distribution))
        }
        PhysicalProducerTarget::JoinBuildPresence
        | PhysicalProducerTarget::ContentDemand { .. }
        | PhysicalProducerTarget::AggregateTopNKey { .. } => {
            Ok(RuntimeFilterProducerWait::AllTasks)
        }
    }
}

fn completed_channel(
    plan: &PhysicalPlan,
    filter: &RuntimeFilter,
) -> Result<AttemptRuntimeFilterChannelFacts, String> {
    use novarocks_physical_plan::{RuntimeFilterDomain, RuntimeFilterNullSemantics};

    let logical_domain = match &filter.domain {
        RuntimeFilterDomain::Membership { ty, null_semantics } => {
            AttemptRuntimeFilterLogicalDomainFacts::Membership {
                value_type: ty.clone(),
                null_semantics: match null_semantics {
                    RuntimeFilterNullSemantics::NeverMatches => {
                        AttemptRuntimeFilterNullSemantics::NeverMatches
                    }
                    RuntimeFilterNullSemantics::NullSafeEqual => {
                        AttemptRuntimeFilterNullSemantics::NullSafeEqual
                    }
                },
            }
        }
        RuntimeFilterDomain::Ordered { key, inclusive, .. } => {
            let comparator_digest = runtime_filter_comparator_digest(filter)?.ok_or_else(|| {
                format!(
                    "ordered runtime filter {} has no comparator digest",
                    filter.id.get()
                )
            })?;
            AttemptRuntimeFilterLogicalDomainFacts::Ordered {
                keys: vec![AttemptRuntimeFilterOrderKeyFacts {
                    value_type: key.ty.clone(),
                    direction: match key.direction {
                        novarocks_physical_plan::SortDirection::Ascending => {
                            AttemptRuntimeFilterSortDirection::Ascending
                        }
                        novarocks_physical_plan::SortDirection::Descending => {
                            AttemptRuntimeFilterSortDirection::Descending
                        }
                    },
                    null_order: match key.null_ordering {
                        novarocks_physical_plan::NullOrdering::First => {
                            AttemptRuntimeFilterNullOrder::First
                        }
                        novarocks_physical_plan::NullOrdering::Last => {
                            AttemptRuntimeFilterNullOrder::Last
                        }
                    },
                }],
                inclusive: *inclusive,
                comparator_digest,
            }
        }
    };
    Ok(AttemptRuntimeFilterChannelFacts {
        channel_id: filter.id.get(),
        logical_domain,
        producer_wait: producer_wait(plan, filter)?,
        join_membership: matches!(
            filter.producer.target,
            PhysicalProducerTarget::JoinBuildKey { .. }
        ),
        required_consumer_capabilities: completed_consumer_capabilities(filter),
        policy: AttemptRuntimeFilterPolicyFacts {
            max_contribution_bytes: filter.policy.max_contribution_bytes,
            max_artifact_bytes: filter.policy.max_artifact_bytes,
        },
    })
}

/// Every artifact capability some consumer of this filter needs, once each.
fn completed_consumer_capabilities(
    filter: &RuntimeFilter,
) -> Vec<AttemptRuntimeFilterArtifactCapability> {
    use novarocks_physical_plan::RuntimeFilterArtifactCapability as Physical;

    let mut seen = [false; 3];
    for consumer in &filter.consumers {
        for capability in &consumer.capabilities {
            seen[match capability {
                Physical::Membership => 0,
                Physical::OrderedRange => 1,
                Physical::EmptyDomain => 2,
            }] = true;
        }
    }
    [
        AttemptRuntimeFilterArtifactCapability::Membership,
        AttemptRuntimeFilterArtifactCapability::OrderedRange,
        AttemptRuntimeFilterArtifactCapability::EmptyDomain,
    ]
    .into_iter()
    .enumerate()
    .filter_map(|(index, capability)| seen[index].then_some(capability))
    .collect()
}

fn validate_consumer_target(
    consumer: &novarocks_physical_plan::RuntimeFilterConsumer,
    scan_type: Option<&novarocks_physical_plan::ValueType>,
) -> Result<(), String> {
    use novarocks_physical_plan::{
        RuntimeFilterApplyPoint as PhysicalApplyPoint,
        RuntimeFilterConsumerTarget as PhysicalConsumerTarget,
    };

    match &consumer.target {
        PhysicalConsumerTarget::JoinProbeKey => match consumer.apply_point {
            PhysicalApplyPoint::NodeInput { .. } => Ok(()),
            PhysicalApplyPoint::NodeOutput | PhysicalApplyPoint::ScanSource => {
                Err("a join probe runtime filter applies to a named join input".to_string())
            }
        },
        PhysicalConsumerTarget::RequiredScopeScan => {
            if scan_type.is_some() || consumer.apply_point != PhysicalApplyPoint::ScanSource {
                return Err(
                    "required aggregate group scope must name the source without a scan field"
                        .into(),
                );
            }
            Ok(())
        }
        PhysicalConsumerTarget::ScanField
        | PhysicalConsumerTarget::ContentDemandScan
        | PhysicalConsumerTarget::AggregateTopNScan => {
            scan_type.ok_or_else(|| {
                "a completed scan runtime filter has no pinned output type".to_string()
            })?;
            Ok(())
        }
    }
}

#[cfg(test)]
fn consumer_target_facts(
    consumer: &novarocks_physical_plan::RuntimeFilterConsumer,
) -> AttemptRuntimeFilterConsumerTarget {
    use novarocks_physical_plan::{
        RuntimeFilterApplyPoint as PhysicalApplyPoint,
        RuntimeFilterConsumerTarget as PhysicalConsumerTarget,
    };

    match &consumer.target {
        PhysicalConsumerTarget::JoinProbeKey => match consumer.apply_point {
            PhysicalApplyPoint::NodeInput { input_ordinal } => {
                AttemptRuntimeFilterConsumerTarget::DirectInput { input_ordinal }
            }
            PhysicalApplyPoint::NodeOutput | PhysicalApplyPoint::ScanSource => {
                unreachable!("consumer target validation requires a named join input")
            }
        },
        PhysicalConsumerTarget::ScanField
        | PhysicalConsumerTarget::ContentDemandScan
        | PhysicalConsumerTarget::AggregateTopNScan
        | PhysicalConsumerTarget::RequiredScopeScan => {
            AttemptRuntimeFilterConsumerTarget::SourceBoundary
        }
    }
}

fn completed_consumer_role(
    consumer: &novarocks_physical_plan::RuntimeFilterConsumer,
    scan_type: Option<&novarocks_physical_plan::ValueType>,
) -> Result<AttemptRuntimeFilterBindingRoleFacts, String> {
    use novarocks_physical_plan::{
        LateApplyGranularity, RuntimeFilterArtifactCapability as PhysicalCapability,
        RuntimeFilterConsumerActivation as PhysicalActivation,
    };

    let activation = match consumer.activation {
        PhysicalActivation::BlockingSnapshot => {
            AttemptRuntimeFilterConsumerActivation::BlockingSnapshot
        }
        PhysicalActivation::NonBlockingLive { late_apply }
        | PhysicalActivation::StartUnfilteredThenApplyComplete { late_apply } => {
            AttemptRuntimeFilterConsumerActivation::NonBlockingLive(match late_apply {
                LateApplyGranularity::Row => AttemptRuntimeFilterLateApplyGranularity::Row,
                LateApplyGranularity::Batch => AttemptRuntimeFilterLateApplyGranularity::Batch,
                LateApplyGranularity::RowGroup => {
                    AttemptRuntimeFilterLateApplyGranularity::RowGroup
                }
                LateApplyGranularity::Split => AttemptRuntimeFilterLateApplyGranularity::Split,
                LateApplyGranularity::File => AttemptRuntimeFilterLateApplyGranularity::File,
            })
        }
    };
    validate_consumer_target(consumer, scan_type)?;
    #[cfg(test)]
    let target = consumer_target_facts(consumer);
    Ok(AttemptRuntimeFilterBindingRoleFacts::Consumer {
        capabilities: consumer
            .capabilities
            .iter()
            .map(|capability| match capability {
                PhysicalCapability::Membership => {
                    AttemptRuntimeFilterArtifactCapability::Membership
                }
                PhysicalCapability::OrderedRange => {
                    AttemptRuntimeFilterArtifactCapability::OrderedRange
                }
                PhysicalCapability::EmptyDomain => {
                    AttemptRuntimeFilterArtifactCapability::EmptyDomain
                }
            })
            .collect(),
        activation,
        #[cfg(test)]
        target,
        feedback_scan_type: scan_type.cloned(),
    })
}

fn seal_split_feedback_waits(
    plan: &PhysicalPlan,
    bindings: &mut [AttemptRuntimeFilterDeploymentBindingFacts],
    control: &dyn PureCompileControl,
) -> Result<(), PhysicalEncodeError> {
    if bindings.is_empty() {
        return Ok(());
    }
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = seal_split_feedback_waits_observed(plan, bindings, &mut work);
    work.finish_result(result, PhysicalEncodeError::Control)
}

fn seal_split_feedback_waits_observed(
    plan: &PhysicalPlan,
    bindings: &mut [AttemptRuntimeFilterDeploymentBindingFacts],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), PhysicalEncodeError> {
    use novarocks_physical_plan::RuntimeFilterDomain;

    let mut by_filter = BTreeMap::<RuntimeFilterId, Vec<_>>::new();
    for binding in bindings {
        work.step()?;
        if binding.required_scope {
            // The physical plan's mandatory wait graph has already verified this edge.
            binding.feedback_wait = Some(CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible);
            continue;
        }
        if matches!(&binding.role, AttemptRuntimeFilterBindingRoleFacts::Consumer {
            feedback_scan_type: Some(ty), ..
        } if ty.value_type().temporal().is_none())
        {
            by_filter
                .entry(RuntimeFilterId::new(binding.channel_id))
                .or_default()
                .push(binding);
        }
    }
    let mut graph = None;
    for (id, scans) in by_filter {
        work.step()?;
        let filter = &plan.runtime_filters()[&id];
        if !matches!(filter.domain, RuntimeFilterDomain::Membership { .. }) {
            continue;
        }
        let mut supported = true;
        for binding in &scans {
            work.step()?;
            if matches!(&binding.role, AttemptRuntimeFilterBindingRoleFacts::Consumer {
                feedback_scan_type: Some(ty), ..
            } if feedback_connector_type(ty).is_none())
            {
                supported = false;
                break;
            }
        }
        if !supported {
            continue;
        }
        // The placement may further narrow publisher eligibility. At seal
        // time each admitted scan contributes the wait of its exact operator.
        let graph = match &mut graph {
            Some(graph) => graph,
            slot @ None => slot.insert(
                WaitGraph::build_observed(
                    plan.fragments(),
                    plan.edges(),
                    plan.runtime_filters().values(),
                    work,
                )
                .map_err(wait_graph_error)?,
            ),
        };
        let witness = graph
            .try_add_split_feedback_waits_observed(
                id,
                scans.iter().map(|scan| OperatorRef {
                    fragment: PhysicalFragmentId::new(scan.fragment_id),
                    node: NodeId::new(scan.node_id as u32),
                }),
                work,
            )
            .map_err(wait_graph_error)?;
        let eligibility = match witness {
            Some(witness) => CoordinatorRuntimeFilterFeedbackWaitEligibility::IneligibleCycle {
                witness: Arc::new(witness),
            },
            None => CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
        };
        for binding in scans {
            work.step()?;
            binding.feedback_wait = Some(eligibility.clone());
        }
    }
    Ok(())
}

fn wait_graph_error(error: WaitGraphError) -> PhysicalEncodeError {
    match error {
        WaitGraphError::Control(cause) => PhysicalEncodeError::Control(cause),
        other => PhysicalEncodeError::Invalid(other.to_string()),
    }
}

/// Use the scan's authored type for empty as well as nonempty domains.
/// Only include identities the feedback value conversion can preserve.
pub(crate) fn feedback_connector_type(
    ty: &novarocks_physical_plan::ValueType,
) -> Option<novarocks_connector_types::ConnectorValueType> {
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::{LARGEINT_BYTE_WIDTH, ValueLogicalType};

    if !matches!(
        ty.logical_type(),
        ValueLogicalType::Physical | ValueLogicalType::LargeInt
    ) || ty.value_type().temporal().is_some()
    {
        return None;
    }
    match ty.data_type() {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::Utf8View
        | DataType::Date32
        | DataType::Decimal128(_, _)
        | DataType::FixedSizeBinary(LARGEINT_BYTE_WIDTH)
        | DataType::Timestamp(_, None) => {}
        DataType::Timestamp(_, Some(zone)) if zone.eq_ignore_ascii_case("UTC") => {}
        _ => return None,
    }
    novarocks_connector_types::connector_type_for_value_type(ty)
}

/// A signed largeint key preserves equality through its big-endian bytes,
/// but the connector orders Fixed lexicographically. Floats have no RF bounds.
pub(crate) fn feedback_supports_bounds(ty: novarocks_connector_types::ConnectorValueType) -> bool {
    use novarocks_connector_types::ConnectorValueType::{Double, Fixed, Real};
    ty.is_orderable() && !matches!(ty, Real | Double | Fixed { .. })
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::DataType;
    use novarocks_physical_plan::{
        RuntimeFilterApplyPoint as PhysicalApplyPoint, RuntimeFilterConsumer,
        RuntimeFilterEndpoint, ValueId,
    };

    use super::*;

    #[test]
    fn feedback_equality_uses_the_authored_fixed_width_identity() {
        use novarocks_connector_types::ConnectorValueType;
        use novarocks_scalar_types::{LARGEINT_BYTE_WIDTH, ValueLogicalType};
        let typed = |logical| {
            novarocks_physical_plan::ValueType::try_with_logical_type(
                DataType::FixedSizeBinary(LARGEINT_BYTE_WIDTH),
                true,
                logical,
            )
            .unwrap()
        };
        let large = feedback_connector_type(&typed(ValueLogicalType::LargeInt)).unwrap();
        assert_eq!(
            large,
            ConnectorValueType::Fixed {
                length: LARGEINT_BYTE_WIDTH as u32
            }
        );
        assert!(!feedback_supports_bounds(large));
        assert_eq!(
            feedback_connector_type(&typed(ValueLogicalType::Uuid)),
            None
        );
        assert!(!feedback_supports_bounds(ConnectorValueType::Boolean));
        assert!(feedback_supports_bounds(ConnectorValueType::Integer));
    }

    /// A probe-side consumer applies to one named join input. Applying it
    /// anywhere else would filter rows the join never compares.
    #[test]
    fn a_join_probe_consumer_deploys_the_input_it_applies_to() {
        let consumer = RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: PhysicalFragmentId::new(1),
                node: NodeId::new(7),
                values: Box::from([ValueId::new(2)]),
            },
            apply_point: PhysicalApplyPoint::NodeInput { input_ordinal: 0 },
            capabilities: Box::from([
                novarocks_physical_plan::RuntimeFilterArtifactCapability::Membership,
            ]),
            activation: novarocks_physical_plan::RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: novarocks_physical_plan::RuntimeFilterConsumerTarget::JoinProbeKey,
        };
        let role = completed_consumer_role(&consumer, None).expect("a probe key names its input");
        let AttemptRuntimeFilterBindingRoleFacts::Consumer {
            target,
            feedback_scan_type,
            ..
        } = role
        else {
            panic!("a consumer binding has a consumer role");
        };
        assert!(matches!(
            target,
            AttemptRuntimeFilterConsumerTarget::DirectInput { input_ordinal: 0 }
        ));
        assert!(feedback_scan_type.is_none());
    }

    #[test]
    fn a_scan_consumer_deploys_its_pinned_value_type_for_feedback() {
        let consumer = RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: PhysicalFragmentId::new(1),
                node: NodeId::new(0),
                values: Box::from([ValueId::new(2)]),
            },
            apply_point: PhysicalApplyPoint::ScanSource,
            capabilities: Box::from([
                novarocks_physical_plan::RuntimeFilterArtifactCapability::Membership,
            ]),
            activation: novarocks_physical_plan::RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: novarocks_physical_plan::RuntimeFilterConsumerTarget::ScanField,
        };
        let ty = novarocks_physical_plan::ValueType::new(DataType::Int32, true);
        let role = completed_consumer_role(&consumer, Some(&ty)).expect("scan type is pinned");
        let AttemptRuntimeFilterBindingRoleFacts::Consumer {
            target,
            feedback_scan_type,
            ..
        } = role
        else {
            panic!("a consumer binding has a consumer role");
        };
        assert!(matches!(
            target,
            AttemptRuntimeFilterConsumerTarget::SourceBoundary
        ));
        assert_eq!(feedback_scan_type, Some(ty));
    }

    /// The numbered plan holds a partitioned and a broadcast join. Every other
    /// row rewrites one of those joins or producers in place.
    #[test]
    fn producer_wait_follows_the_build_join_distribution() {
        use RuntimeFilterProducerWait::{AllTasks, AnyReplica};
        use novarocks_physical_plan::testkit::runtime_filter_binding::{
            BROADCAST_FILTER, PARTITIONED_FILTER, numbered_plan,
        };

        let plan = numbered_plan();
        let filter = |id| plan.runtime_filters()[&RuntimeFilterId::new(id)].clone();
        assert_eq!(
            producer_wait(&plan, &filter(PARTITIONED_FILTER)),
            Ok(AllTasks)
        );
        assert_eq!(
            producer_wait(&plan, &filter(BROADCAST_FILTER)),
            Ok(AnyReplica)
        );
        for (distribution, expected) in [
            (JoinDistribution::Partitioned, AllTasks),
            (JoinDistribution::Colocated, AllTasks),
            (JoinDistribution::Singleton, AllTasks),
            (JoinDistribution::BroadcastBuild, AnyReplica),
        ] {
            assert_eq!(join_build_wait(distribution), expected, "{distribution:?}");
        }

        for target in [
            PhysicalProducerTarget::JoinBuildPresence,
            PhysicalProducerTarget::ContentDemand { content_ordinal: 0 },
            PhysicalProducerTarget::AggregateTopNKey {
                group_key_ordinal: 0,
                topn: NodeId::new(9),
                phase: novarocks_physical_plan::TopNPhase::Partial,
                order_key_ordinal: 0,
                limit: 2,
                offset: 0,
                direction: novarocks_physical_plan::SortDirection::Ascending,
                null_ordering: novarocks_physical_plan::NullOrdering::Last,
            },
        ] {
            let mut other = filter(BROADCAST_FILTER);
            other.producer.target = target;
            assert_eq!(producer_wait(&plan, &other), Ok(AllTasks), "{target:?}");
        }

        let mut elsewhere = filter(BROADCAST_FILTER);
        elsewhere.producer.endpoint.node = NodeId::new(u32::MAX);
        assert!(
            producer_wait(&plan, &elsewhere)
                .unwrap_err()
                .contains("is not on a hash join")
        );
    }
}
