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

use super::*;

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::DataType;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};

pub(crate) mod required_scope;

use crate::{Fragment, FragmentId, NodeId, NodeKind, PhysicalPlan, RuntimeFilterEndpoint, ValueId};

pub(crate) fn validate_runtime_filters(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CompileControlError> {
    let mut indexes = RuntimeFilterIndexes::default();
    let mut scope_scans = BTreeSet::new();
    let attachments = runtime_filter_attachment_index(plan);
    for filter in plan.runtime_filters().values() {
        work.step()?;
        let path = format!("runtime_filters[{}]", filter.id.get());
        if !validate_runtime_filter_shape(filter, &path, errors) {
            continue;
        }
        required_scope::validate_plan(
            plan,
            filter,
            &mut scope_scans,
            &mut indexes,
            work,
            &path,
            errors,
        )?;
        if let Some(demand) = content_apply::ContentDemand::from_filter(filter) {
            demand.validate_plan(plan, &mut indexes, &path, errors, work)?;
        }
        {
            let producer = &filter.producer;
            work.step()?;
            validate_runtime_filter_attachment(
                plan,
                &attachments,
                filter.id,
                &producer.endpoint,
                &path,
                errors,
            );
            if producer.target != crate::RuntimeFilterProducerTarget::JoinBuildPresence {
                validate_runtime_filter_endpoint(
                    plan,
                    &producer.endpoint,
                    &filter.domain,
                    &path,
                    errors,
                );
            }
            validate_apply_point(
                plan,
                &mut indexes,
                &producer.endpoint,
                producer.apply_point,
                &path,
                errors,
            );
            if let Some(fragment) = plan.fragments().get(&producer.endpoint.fragment) {
                validate_runtime_filter_producer_target(
                    fragment,
                    &producer.endpoint,
                    producer.apply_point,
                    producer.target,
                    &filter.domain,
                    &path,
                    errors,
                    work,
                )?;
            }
        }
        for consumer in &filter.consumers {
            work.step()?;
            validate_runtime_filter_attachment(
                plan,
                &attachments,
                filter.id,
                &consumer.endpoint,
                &path,
                errors,
            );
            if !consumer.is_required_scope_scan() {
                validate_runtime_filter_endpoint(
                    plan,
                    &consumer.endpoint,
                    &filter.domain,
                    &path,
                    errors,
                );
            }
            validate_apply_point(
                plan,
                &mut indexes,
                &consumer.endpoint,
                consumer.apply_point,
                &path,
                errors,
            );
            if let Some(fragment) = plan.fragments().get(&consumer.endpoint.fragment) {
                validate_runtime_filter_consumer_semantics(
                    fragment,
                    Some((&filter.producer.endpoint, filter.producer.target)),
                    &filter.domain,
                    consumer,
                    &mut indexes,
                    &path,
                    errors,
                );
            }
        }
    }
    for fragment in plan.fragments().values() {
        for id in fragment.runtime_filters() {
            work.step()?;
            if !plan.runtime_filters().contains_key(id) {
                errors.push(ValidationError::new(
                    format!("fragments[{}].runtime_filters", fragment.id().get()),
                    format!("runtime filter {} is not defined", id.get()),
                ));
            }
        }
    }
    work.flush()
}

/// Check the actual frozen activations and CTE delivery modes using the same
/// dependency author as planning. An active cycle rejects the frozen plan.
pub(crate) fn validate_runtime_filter_wait_graph_in(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<(), novarocks_scalar_types::CompileControlError> {
    use crate::wait_graph::{WaitGraph, WaitGraphError};
    let result = WaitGraph::build_observed(
        plan.fragments(),
        plan.edges(),
        plan.runtime_filters().values(),
        work,
    )
    .and_then(|graph| graph.active_cycles_observed(work));
    match result {
        Err(WaitGraphError::Control(cause)) => return Err(cause),
        Err(cause) => errors.push(ValidationError::new("runtime_filters", cause.to_string())),
        Ok(cycles) => {
            if cycles.filter {
                errors.push(ValidationError::new(
                    "runtime_filters",
                    "blocking runtime-filter waits form a cycle with physical execution dependencies",
                ));
            }
            if cycles.data {
                errors.push(ValidationError::new(
                    "fragments.wait_graph",
                    "required physical input waits form a structural cycle",
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_runtime_filter_attachment(
    plan: &PhysicalPlan,
    attachments: &BTreeMap<FragmentId, BTreeSet<crate::RuntimeFilterId>>,
    id: crate::RuntimeFilterId,
    endpoint: &RuntimeFilterEndpoint,
    path: &str,
    errors: &mut ValidationContext,
) {
    if let Some(fragment) = plan.fragments().get(&endpoint.fragment)
        && !attachments
            .get(&fragment.id())
            .is_some_and(|filters| filters.contains(&id))
    {
        errors.push(ValidationError::new(
            path,
            "runtime filter endpoint fragment does not attach the filter",
        ));
    }
}

pub(crate) fn runtime_filter_attachment_index(
    plan: &PhysicalPlan,
) -> BTreeMap<FragmentId, BTreeSet<crate::RuntimeFilterId>> {
    plan.fragments()
        .values()
        .map(|fragment| {
            (
                fragment.id(),
                fragment.runtime_filters().iter().copied().collect(),
            )
        })
        .collect()
}

pub(crate) fn validate_runtime_filter_shape(
    filter: &crate::RuntimeFilter,
    path: &str,
    errors: &mut ValidationContext,
) -> bool {
    // Zero is reserved: a runtime filter's identity is the channel a
    // deployment addresses, and an absent wire field must not read back as a
    // real channel.
    if filter.id.get() == 0 {
        errors.push(ValidationError::new(
            path,
            "runtime filter identity zero is reserved",
        ));
        return false;
    }
    validate_runtime_filter_domain(&filter.domain, path, errors);
    if filter.consumers.is_empty() {
        errors.push(ValidationError::new(
            path,
            "runtime filter has no consumers",
        ));
    }
    if filter.policy.max_contribution_bytes == 0 || filter.policy.max_artifact_bytes == 0 {
        errors.push(ValidationError::new(
            path,
            "runtime filter policy has a zero byte budget",
        ));
    }
    if !matches!(
        filter.producer.target,
        crate::RuntimeFilterProducerTarget::JoinBuildKey { .. }
    ) && filter.policy.max_contribution_bytes > filter.policy.max_artifact_bytes
    {
        errors.push(ValidationError::new(
            path,
            "runtime filter contribution budget exceeds its artifact budget",
        ));
    }
    for consumer in &filter.consumers {
        if consumer.capabilities.is_empty() {
            errors.push(ValidationError::new(
                path,
                "runtime filter consumer has no artifact capabilities",
            ));
        }
    }
    validate_runtime_filter_matrix(filter, path, errors);
    true
}

pub(crate) fn validate_runtime_filter_matrix(
    filter: &crate::RuntimeFilter,
    path: &str,
    errors: &mut ValidationContext,
) {
    if required_scope::mentions_required_scope(filter) {
        required_scope::validate_matrix(filter, path, errors);
        return;
    }
    if matches!(
        filter.producer.target,
        crate::RuntimeFilterProducerTarget::ContentDemand { .. }
    ) && (filter.consumers.len() != 1
        || filter.consumers[0].target != crate::RuntimeFilterConsumerTarget::ContentDemandScan)
    {
        errors.push(ValidationError::new(
            path,
            "content demand requires exactly one target scan field",
        ));
    }
    let (required_capabilities, exact_capabilities) = match &filter.domain {
        crate::RuntimeFilterDomain::Membership { .. } => (
            BTreeSet::from([
                crate::RuntimeFilterArtifactCapability::Membership,
                crate::RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            false,
        ),
        crate::RuntimeFilterDomain::Ordered { .. } => (
            BTreeSet::from([crate::RuntimeFilterArtifactCapability::OrderedRange]),
            true,
        ),
    };
    for consumer in &filter.consumers {
        let capabilities = consumer
            .capabilities
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        let invalid = capabilities.len() != consumer.capabilities.len()
            || consumer
                .capabilities
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
            || if exact_capabilities {
                capabilities != required_capabilities
            } else {
                !required_capabilities.is_subset(&capabilities)
            };
        if invalid {
            errors.push(ValidationError::new(
                path,
                "runtime filter consumer capabilities differ from its domain",
            ));
        }
        if matches!(filter.domain, crate::RuntimeFilterDomain::Ordered { .. })
            && !matches!(
                consumer.activation,
                crate::RuntimeFilterConsumerActivation::NonBlockingLive { .. }
            )
        {
            errors.push(ValidationError::new(
                path,
                "ordered-bound runtime-filter consumer requires non-blocking live-update activation",
            ));
        }
    }
}

pub(crate) fn validate_runtime_filter_endpoint(
    plan: &PhysicalPlan,
    endpoint: &RuntimeFilterEndpoint,
    domain: &crate::RuntimeFilterDomain,
    path: &str,
    errors: &mut ValidationContext,
) {
    match plan.fragments().get(&endpoint.fragment) {
        Some(fragment) => {
            validate_runtime_filter_endpoint_in_fragment(fragment, endpoint, domain, path, errors)
        }
        None => errors.push(ValidationError::new(
            path,
            "runtime filter fragment is not defined",
        )),
    }
}

pub(crate) fn validate_runtime_filter_endpoint_in_fragment(
    fragment: &Fragment,
    endpoint: &RuntimeFilterEndpoint,
    domain: &crate::RuntimeFilterDomain,
    path: &str,
    errors: &mut ValidationContext,
) {
    require_node(fragment, endpoint.node, path, errors);
    let expected = match domain {
        crate::RuntimeFilterDomain::Membership { ty, .. } => std::slice::from_ref(ty),
        // Checked below because the ordered domain wraps its scalar type.
        crate::RuntimeFilterDomain::Ordered { .. } => &[],
    };
    let expected_len = match domain {
        crate::RuntimeFilterDomain::Membership { .. } => expected.len(),
        crate::RuntimeFilterDomain::Ordered { .. } => 1,
    };
    if endpoint.values.len() != expected_len {
        errors.push(ValidationError::new(
            path,
            "runtime filter endpoint width differs from its logical domain",
        ));
    }
    for (ordinal, value_id) in endpoint.values.iter().enumerate() {
        match fragment.values().get(value_id) {
            Some(value) => {
                let expected_type = match domain {
                    crate::RuntimeFilterDomain::Membership { ty, .. } => Some(ty),
                    crate::RuntimeFilterDomain::Ordered { key, .. } => {
                        (ordinal == 0).then_some(&key.ty)
                    }
                };
                // The domain names the type the filter's values have. Whether
                // a given endpoint's column admits null is that column's own
                // fact -- a build side may never write one where the probe
                // side may read one -- and whether a null matches is said
                // once, by the domain's null semantics.
                if expected_type.is_some_and(|expected| !expected.same_value_domain(&value.ty)) {
                    errors.push(ValidationError::new(
                        path,
                        "runtime filter endpoint type differs from its domain",
                    ));
                }
            }
            None => require_value(fragment, *value_id, path, errors),
        }
    }
}

pub(crate) fn validate_apply_point(
    plan: &PhysicalPlan,
    indexes: &mut RuntimeFilterIndexes,
    endpoint: &RuntimeFilterEndpoint,
    apply_point: crate::RuntimeFilterApplyPoint,
    path: &str,
    errors: &mut ValidationContext,
) {
    if let Some(fragment) = plan.fragments().get(&endpoint.fragment) {
        validate_apply_point_in_fragment(fragment, indexes, endpoint, apply_point, path, errors);
    }
}

pub(crate) fn validate_apply_point_in_fragment(
    fragment: &Fragment,
    indexes: &mut RuntimeFilterIndexes,
    endpoint: &RuntimeFilterEndpoint,
    apply_point: crate::RuntimeFilterApplyPoint,
    path: &str,
    errors: &mut ValidationContext,
) {
    if let Some(node) = fragment.nodes().get(&endpoint.node) {
        match indexes.apply_port_contains_all(fragment, node, apply_point, &endpoint.values) {
            Some(true) => {}
            Some(false) => errors.push(ValidationError::new(
                path,
                "runtime filter endpoint value is absent from its exact apply port",
            )),
            None => errors.push(ValidationError::new(
                path,
                "runtime filter apply point is invalid for its node",
            )),
        }
    }
}

/// The direct value one side of a hash-join equality key reads.
fn join_key_value(
    fragment: &Fragment,
    join: NodeId,
    key_ordinal: u32,
    side: crate::JoinSide,
) -> Option<ValueId> {
    let NodeKind::HashJoin { condition, .. } = &fragment.nodes().get(&join)?.kind else {
        return None;
    };
    let key = condition.keys().get(usize::try_from(key_ordinal).ok()?)?;
    crate::expression_value(
        fragment,
        join,
        match side {
            crate::JoinSide::Left => key.left,
            crate::JoinSide::Right => key.right,
        },
    )
}

/// The build side of the hash join at `join`.
fn join_build_side(fragment: &Fragment, join: NodeId) -> Option<crate::JoinSide> {
    match &fragment.nodes().get(&join)?.kind {
        NodeKind::HashJoin { build_side, .. } => Some(*build_side),
        _ => None,
    }
}

/// Whether the producer publishes exactly the build values of one equality
/// key, on a join whose kind lets those values filter its probe side.
fn is_safe_join_build_key(
    fragment: &Fragment,
    endpoint: &RuntimeFilterEndpoint,
    apply_point: crate::RuntimeFilterApplyPoint,
    key_ordinal: u32,
    domain: &crate::RuntimeFilterDomain,
) -> bool {
    let crate::RuntimeFilterDomain::Membership { ty, null_semantics } = domain else {
        return false;
    };
    let Some(node) = fragment.nodes().get(&endpoint.node) else {
        return false;
    };
    let NodeKind::HashJoin {
        kind,
        condition,
        build_side,
        ..
    } = &node.kind
    else {
        return false;
    };
    let Some(key) = usize::try_from(key_ordinal)
        .ok()
        .and_then(|ordinal| condition.keys().get(ordinal))
    else {
        return false;
    };
    let build_key = match build_side {
        crate::JoinSide::Left => key.left,
        crate::JoinSide::Right => key.right,
    };
    let key_semantics = if key.null_safe {
        crate::RuntimeFilterNullSemantics::NullSafeEqual
    } else {
        crate::RuntimeFilterNullSemantics::NeverMatches
    };
    matches!(
        (kind, build_side),
        (crate::JoinKind::Inner, _)
            | (crate::JoinKind::LeftOuter, crate::JoinSide::Left)
            | (crate::JoinKind::RightOuter, crate::JoinSide::Right)
            | (crate::JoinKind::LeftSemi, crate::JoinSide::Right)
            | (crate::JoinKind::RightSemi, crate::JoinSide::Left)
    ) && fragment
        .root_expression(node.id, build_key)
        .is_some_and(|expr| expr.ty == *ty)
        && *null_semantics == key_semantics
        && apply_point
            == (crate::RuntimeFilterApplyPoint::NodeInput {
                input_ordinal: build_side.input_ordinal(),
            })
        && crate::expression_value(fragment, node.id, build_key)
            .is_some_and(|value| endpoint.values.as_ref() == [value])
}

pub(crate) fn validate_runtime_filter_domain(
    domain: &crate::RuntimeFilterDomain,
    path: &str,
    errors: &mut ValidationContext,
) {
    if let crate::RuntimeFilterDomain::Ordered {
        key, comparator, ..
    } = domain
    {
        if *key.ty.data_type() == DataType::Null {
            errors.push(ValidationError::new(
                path,
                "ordered runtime-filter key has Null type",
            ));
        }
        if !comparator.supports_runtime_filter_key(&key.ty) {
            errors.push(ValidationError::new(
                path,
                "ordered runtime-filter key type is unsupported by its comparison algorithm",
            ));
        }
    }
}

pub(crate) fn validate_runtime_filter_producer_target(
    fragment: &Fragment,
    endpoint: &RuntimeFilterEndpoint,
    apply_point: crate::RuntimeFilterApplyPoint,
    target: crate::RuntimeFilterProducerTarget,
    domain: &crate::RuntimeFilterDomain,
    path: &str,
    errors: &mut ValidationContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CompileControlError> {
    if matches!(
        target,
        crate::RuntimeFilterProducerTarget::AggregateTopNKey { limit: 0, .. }
    ) {
        errors.push(ValidationError::new(
            path,
            "runtime filter Aggregate TopN producer has a zero limit",
        ));
        return Ok(());
    }
    let valid = match target {
        crate::RuntimeFilterProducerTarget::JoinBuildPresence => {
            required_scope::presence_domain(domain)
                && endpoint.values.is_empty()
                && apply_point == (crate::RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 })
                && required_scope::exact_build_owner(fragment, endpoint).is_some()
        }
        crate::RuntimeFilterProducerTarget::JoinBuildKey { key_ordinal } => {
            is_safe_join_build_key(fragment, endpoint, apply_point, key_ordinal, domain)
        }
        crate::RuntimeFilterProducerTarget::ContentDemand { content_ordinal } => {
            matches!(
                domain,
                crate::RuntimeFilterDomain::Membership {
                    null_semantics: crate::RuntimeFilterNullSemantics::NullSafeEqual,
                    ..
                }
            ) && apply_point == (crate::RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 })
                && fragment.nodes().get(&endpoint.node).is_some_and(|node| {
                    matches!(&node.kind, NodeKind::ContentApply(spec)
                        if spec.weighted_content.get(content_ordinal as usize).is_some_and(|value|
                            endpoint.values.as_ref() == [*value]))
                })
        }
        crate::RuntimeFilterProducerTarget::AggregateTopNKey {
            group_key_ordinal,
            topn,
            phase,
            order_key_ordinal,
            limit,
            offset,
            direction,
            null_ordering,
        } if matches!(domain, crate::RuntimeFilterDomain::Ordered { .. }) && limit > 0 => {
            let Some(aggregate) = fragment.nodes().get(&endpoint.node) else {
                return Ok(());
            };
            let NodeKind::Aggregate {
                group_by, grouping, ..
            } = &aggregate.kind
            else {
                errors.push(ValidationError::new(
                    path,
                    "runtime filter Aggregate TopN producer does not belong to an aggregate",
                ));
                return Ok(());
            };
            let Some(topn_node) = fragment.nodes().get(&topn) else {
                errors.push(ValidationError::new(
                    path,
                    "runtime filter Aggregate TopN producer references an absent TopN node",
                ));
                return Ok(());
            };
            let NodeKind::TopN {
                order_by,
                limit: actual_limit,
                offset: actual_offset,
                phase: actual_phase,
                reduction: topn_reduction,
            } = &topn_node.kind
            else {
                errors.push(ValidationError::new(
                    path,
                    "runtime filter Aggregate TopN producer witness is not a TopN node",
                ));
                return Ok(());
            };
            let group_key = group_by.get(usize::try_from(group_key_ordinal).unwrap_or(usize::MAX));
            let order_key = order_by.get(usize::try_from(order_key_ordinal).unwrap_or(usize::MAX));
            let ordered_domain_matches = matches!(
                domain,
                crate::RuntimeFilterDomain::Ordered { key, .. }
                    if key.direction == direction && key.null_ordering == null_ordering
            );
            let parent_matches = match (grouping, topn_reduction, phase) {
                (
                    crate::AggregateGrouping::Complete,
                    crate::TopNReduction::Rows,
                    crate::TopNPhase::Single | crate::TopNPhase::Partial,
                ) => true,
                (
                    crate::AggregateGrouping::Partial,
                    crate::TopNReduction::GroupedStates { .. },
                    crate::TopNPhase::Partial,
                ) => aggregate::aggregate_topn_grouped_parent_matches_observed(
                    fragment, aggregate, topn_node, work,
                )?,
                _ => false,
            };
            parent_matches
                && apply_point == (crate::RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 })
                && aggregate.inputs.len() == 1
                && group_by.len() == 1
                && topn_node.inputs.as_ref() == [aggregate.id]
                && order_by.len() == 1
                && phase == *actual_phase
                && limit == *actual_limit
                && offset == *actual_offset
                && offset == 0
                && order_key.is_some_and(|item| {
                    item.direction == direction
                        && item.null_ordering == null_ordering
                        && group_key.is_some_and(|(_, output)| {
                            crate::expression_value(fragment, topn_node.id, item.expr)
                                == Some(*output)
                        })
                })
                && ordered_domain_matches
                && group_key
                    .and_then(|(expression, _)| {
                        crate::expression_value(fragment, aggregate.id, *expression)
                    })
                    .is_some_and(|value| endpoint.values.as_ref() == [value])
        }
        _ => false,
    };
    if !valid {
        let detail = match target {
            crate::RuntimeFilterProducerTarget::JoinBuildPresence => {
                "required scope presence producer must own the exact singleton LeftSemi right build"
            }
            crate::RuntimeFilterProducerTarget::JoinBuildKey { .. } => {
                "runtime filter producer does not match one safe hash-join build key"
            }
            crate::RuntimeFilterProducerTarget::AggregateTopNKey { .. } => {
                "runtime filter Aggregate TopN producer target does not match its exact group key"
            }
            crate::RuntimeFilterProducerTarget::ContentDemand { .. } => {
                "runtime filter content demand does not name the exact weighted content field"
            }
        };
        errors.push(ValidationError::new(path, detail));
    }
    Ok(())
}

pub(crate) fn validate_runtime_filter_consumer_semantics(
    fragment: &Fragment,
    producer: Option<(&RuntimeFilterEndpoint, crate::RuntimeFilterProducerTarget)>,
    domain: &crate::RuntimeFilterDomain,
    consumer: &crate::RuntimeFilterConsumer,
    indexes: &mut RuntimeFilterIndexes,
    path: &str,
    errors: &mut ValidationContext,
) {
    if let crate::RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete { late_apply }
    | crate::RuntimeFilterConsumerActivation::NonBlockingLive { late_apply } =
        consumer.activation
    {
        // What a filter can be applied at follows from what it decides, not
        // from where it is applied. A membership set decides which rows
        // survive, so it is applied to the rows as they come, a batch at a
        // time, by the scan reading them just as by the join probing them. An
        // ordered bound decides what is worth reading at all, so at a scan it
        // reaches the units a connector reads in.
        let supported = match domain {
            crate::RuntimeFilterDomain::Membership { .. } => matches!(
                late_apply,
                crate::LateApplyGranularity::Row | crate::LateApplyGranularity::Batch
            ),
            crate::RuntimeFilterDomain::Ordered { .. } => match consumer.target {
                crate::RuntimeFilterConsumerTarget::RequiredScopeScan => false,
                crate::RuntimeFilterConsumerTarget::JoinProbeKey => matches!(
                    late_apply,
                    crate::LateApplyGranularity::Row | crate::LateApplyGranularity::Batch
                ),
                crate::RuntimeFilterConsumerTarget::ScanField
                | crate::RuntimeFilterConsumerTarget::AggregateTopNScan
                | crate::RuntimeFilterConsumerTarget::ContentDemandScan => matches!(
                    late_apply,
                    crate::LateApplyGranularity::Batch
                        | crate::LateApplyGranularity::RowGroup
                        | crate::LateApplyGranularity::Split
                        | crate::LateApplyGranularity::File
                ),
            },
        };
        if !supported {
            errors.push(ValidationError::new(
                path,
                "runtime filter late-apply granularity is unsupported at its consumer target",
            ));
        }
    }

    // A fragment sees only its own endpoints, so a scan there may have no
    // visible producer. A join probe always shares its producer's join.
    let producer_matches = match producer {
        Some((_, target)) => matches!(
            (&consumer.target, target),
            (
                crate::RuntimeFilterConsumerTarget::RequiredScopeScan,
                crate::RuntimeFilterProducerTarget::JoinBuildPresence
            ) | (
                crate::RuntimeFilterConsumerTarget::JoinProbeKey
                    | crate::RuntimeFilterConsumerTarget::ScanField,
                crate::RuntimeFilterProducerTarget::JoinBuildKey { .. }
            ) | (
                crate::RuntimeFilterConsumerTarget::AggregateTopNScan,
                crate::RuntimeFilterProducerTarget::AggregateTopNKey { .. }
            ) | (
                crate::RuntimeFilterConsumerTarget::ContentDemandScan,
                crate::RuntimeFilterProducerTarget::ContentDemand { .. }
            )
        ),
        None => true,
    };
    let local_match = match &consumer.target {
        crate::RuntimeFilterConsumerTarget::RequiredScopeScan => {
            required_scope::presence_domain(domain)
                && required_scope::exact_consumer(consumer)
                && fragment
                    .nodes()
                    .get(&consumer.endpoint.node)
                    .is_some_and(|node| {
                        matches!(
                            &node.kind,
                            NodeKind::Scan { relation, .. }
                                if matches!(relation.as_ref(), crate::Relation::Data(_))
                        )
                    })
        }
        crate::RuntimeFilterConsumerTarget::JoinProbeKey => match producer {
            Some((endpoint, crate::RuntimeFilterProducerTarget::JoinBuildKey { key_ordinal }))
                if endpoint.fragment == consumer.endpoint.fragment
                    && endpoint.node == consumer.endpoint.node =>
            {
                join_build_side(fragment, consumer.endpoint.node).is_some_and(|build_side| {
                    let probe_side = build_side.opposite();
                    consumer.apply_point
                        == (crate::RuntimeFilterApplyPoint::NodeInput {
                            input_ordinal: probe_side.input_ordinal(),
                        })
                        && join_key_value(fragment, consumer.endpoint.node, key_ordinal, probe_side)
                            .is_some_and(|value| consumer.endpoint.values.as_ref() == [value])
                })
            }
            _ => false,
        },
        crate::RuntimeFilterConsumerTarget::ScanField
        | crate::RuntimeFilterConsumerTarget::AggregateTopNScan
        | crate::RuntimeFilterConsumerTarget::ContentDemandScan => {
            let requires_root = matches!(
                &consumer.target,
                crate::RuntimeFilterConsumerTarget::ContentDemandScan
            );
            consumer.apply_point == crate::RuntimeFilterApplyPoint::ScanSource
                && (!requires_root || consumer.endpoint.node == fragment.root())
                && fragment
                    .nodes()
                    .get(&consumer.endpoint.node)
                    .is_some_and(|node| {
                        consumer.endpoint.values.len() == 1
                            && indexes.scan_connector_contains(
                                fragment,
                                node,
                                consumer.endpoint.values[0],
                            )
                    })
        }
    };
    if !producer_matches || !local_match {
        let detail = match &consumer.target {
            crate::RuntimeFilterConsumerTarget::RequiredScopeScan => {
                "required scope consumer must name the exact prepared connector scan"
            }
            crate::RuntimeFilterConsumerTarget::AggregateTopNScan => {
                "runtime filter Aggregate TopN consumer needs a group-key producer and one scan field"
            }
            crate::RuntimeFilterConsumerTarget::ContentDemandScan => {
                "runtime filter content demand consumer must name the corresponding target scan field"
            }
            crate::RuntimeFilterConsumerTarget::JoinProbeKey
            | crate::RuntimeFilterConsumerTarget::ScanField => {
                "runtime filter consumer does not match its producer's join key"
            }
        };
        errors.push(ValidationError::new(path, detail));
    }
}

/// Each input occurrence counts, including repeated uses by one parent.
pub(crate) fn node_has_exact_parent(
    indexes: &mut BTreeMap<FragmentId, BTreeMap<NodeId, Option<NodeId>>>,
    fragment: &Fragment,
    child: NodeId,
    expected_parent: NodeId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, CompileControlError> {
    let parents = match indexes.entry(fragment.id()) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => {
            let mut parents = BTreeMap::new();
            for node in fragment.nodes().values() {
                work.step()?;
                for child in &node.inputs {
                    work.step()?;
                    parents
                        .entry(*child)
                        .and_modify(|parent| *parent = None)
                        .or_insert(Some(node.id));
                }
            }
            entry.insert(parents)
        }
    };
    Ok(parents.get(&child).copied().flatten() == Some(expected_parent))
}
