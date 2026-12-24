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
        let witnesses = runtime_filter_witness_index(&filter.equality_witnesses);
        for witness in &filter.equality_witnesses {
            work.step()?;
            match plan.fragments().get(&witness.fragment) {
                Some(fragment) => validate_runtime_filter_equality_witness(
                    fragment,
                    witness,
                    &filter.domain,
                    &path,
                    errors,
                ),
                None => errors.push(ValidationError::new(
                    &path,
                    "runtime filter equality witness fragment is not defined",
                )),
            }
        }
        for producer in &filter.producers {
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
                    &witnesses,
                    &producer.endpoint,
                    producer.apply_point,
                    producer.target,
                    &filter.domain,
                    &path,
                    errors,
                    work,
                )?;
                validate_runtime_filter_join_coverage(fragment, filter, producer, &path, errors);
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
            if !matches!(
                consumer.target,
                crate::RuntimeFilterConsumerTarget::RequiredScopeScan { .. }
            ) {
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
                    &witnesses,
                    Some(&filter.producers),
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

pub(crate) type RuntimeFilterWitnessIndex<'a> = BTreeMap<
    crate::RuntimeFilterEqualityWitnessId,
    Option<&'a crate::RuntimeFilterEqualityWitness>,
>;

pub(crate) fn runtime_filter_witness_index(
    witnesses: &[crate::RuntimeFilterEqualityWitness],
) -> RuntimeFilterWitnessIndex<'_> {
    let mut index = BTreeMap::new();
    for witness in witnesses {
        index
            .entry(witness.id)
            .and_modify(|existing| *existing = None)
            .or_insert(Some(witness));
    }
    index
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
    if filter.producers.is_empty() {
        errors.push(ValidationError::new(
            path,
            "runtime filter has no producers",
        ));
    }
    if filter.consumers.is_empty() {
        errors.push(ValidationError::new(
            path,
            "runtime filter has no consumers",
        ));
    }
    let equality_witnesses = filter
        .equality_witnesses
        .iter()
        .map(|witness| witness.id)
        .collect::<BTreeSet<_>>();
    if equality_witnesses.len() != filter.equality_witnesses.len() {
        errors.push(ValidationError::new(
            path,
            "runtime filter equality witness identities are not unique",
        ));
    }
    let equality_anchors = filter
        .equality_witnesses
        .iter()
        .map(|witness| {
            (
                witness.fragment,
                witness.join,
                witness.key_ordinal,
                witness.domain_side,
            )
        })
        .collect::<BTreeSet<_>>();
    if equality_anchors.len() != filter.equality_witnesses.len() {
        errors.push(ValidationError::new(
            path,
            "runtime filter equality witnesses duplicate one hash-join key direction",
        ));
    }
    let producer_equalities = filter
        .producers
        .iter()
        .filter_map(|producer| match &producer.target {
            crate::RuntimeFilterProducerTarget::JoinBuildKey { equality } => Some(*equality),
            crate::RuntimeFilterProducerTarget::AggregateTopNKey { .. }
            | crate::RuntimeFilterProducerTarget::ContentDemand { .. }
            | crate::RuntimeFilterProducerTarget::JoinBuildPresence => None,
        })
        .collect::<BTreeSet<_>>();
    let consumer_equalities = filter
        .consumers
        .iter()
        .filter_map(|consumer| match &consumer.target {
            crate::RuntimeFilterConsumerTarget::JoinProbeKey { equality }
            | crate::RuntimeFilterConsumerTarget::ScanField { equality } => Some(*equality),
            crate::RuntimeFilterConsumerTarget::AggregateTopNScanField { .. }
            | crate::RuntimeFilterConsumerTarget::ContentDemandScanField { .. }
            | crate::RuntimeFilterConsumerTarget::RequiredScopeScan { .. } => None,
        })
        .collect::<BTreeSet<_>>();
    if !consumer_equalities.is_subset(&producer_equalities) {
        errors.push(ValidationError::new(
            path,
            "runtime filter consumer equality witness has no producer for the same join key",
        ));
    }
    let referenced_equalities = producer_equalities
        .union(&consumer_equalities)
        .copied()
        .collect::<BTreeSet<_>>();
    if equality_witnesses != referenced_equalities {
        errors.push(ValidationError::new(
            path,
            "runtime filter equality witness references differ from their definitions",
        ));
    }
    if filter.policy.max_contribution_bytes == 0 || filter.policy.max_artifact_bytes == 0 {
        errors.push(ValidationError::new(
            path,
            "runtime filter policy has a zero byte budget",
        ));
    }
    if filter.policy.max_contribution_bytes > filter.policy.max_artifact_bytes {
        errors.push(ValidationError::new(
            path,
            "runtime filter contribution budget exceeds its artifact budget",
        ));
    }
    let producer_witnesses = filter
        .producers
        .iter()
        .map(|producer| producer.witness)
        .collect::<BTreeSet<_>>();
    if producer_witnesses.len() != filter.producers.len() {
        errors.push(ValidationError::new(
            path,
            "runtime filter producer witnesses are not unique",
        ));
    }
    let (availability, availability_safe) = validate_runtime_filter_coverage(
        &filter.availability_coverage,
        "availability",
        path,
        errors,
    );
    if availability != producer_witnesses {
        errors.push(ValidationError::new(
            path,
            "runtime filter availability coverage differs from its producer witnesses",
        ));
    }
    let (terminal, terminal_safe) =
        validate_runtime_filter_coverage(&filter.terminal_coverage, "terminal", path, errors);
    if !terminal.is_subset(&producer_witnesses) {
        errors.push(ValidationError::new(
            path,
            "runtime filter terminal coverage references an unknown producer witness",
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
    validate_runtime_filter_matrix(filter, availability_safe && terminal_safe, path, errors);
    true
}

pub(crate) fn validate_runtime_filter_matrix(
    filter: &crate::RuntimeFilter,
    coverage_comparison_safe: bool,
    path: &str,
    errors: &mut ValidationContext,
) {
    if required_scope::mentions_required_scope(filter) {
        required_scope::validate_matrix(filter, path, errors);
        return;
    }
    if filter.producers.iter().any(|producer| {
        matches!(
            producer.target,
            crate::RuntimeFilterProducerTarget::ContentDemand { .. }
        )
    }) && (filter.producers.len() != 1
        || filter.consumers.len() != 1
        || !filter.equality_witnesses.is_empty()
        || !coverage_is_all_of_only(&filter.availability_coverage)
        || !matches!(
            filter.consumers[0].target,
            crate::RuntimeFilterConsumerTarget::ContentDemandScanField { producer }
                if producer == filter.producers[0].witness
        ))
    {
        errors.push(ValidationError::new(
            path,
            "content demand requires one producer, one target field and complete AllOf coverage",
        ));
    }
    let (required_capabilities, exact_capabilities) = match &filter.domain {
        crate::RuntimeFilterDomain::Membership { .. } => {
            if coverage_comparison_safe && filter.availability_coverage != filter.terminal_coverage
            {
                errors.push(ValidationError::new(
                    path,
                    "membership runtime filter has different availability and terminal coverage",
                ));
            }
            (
                BTreeSet::from([
                    crate::RuntimeFilterArtifactCapability::Membership,
                    crate::RuntimeFilterArtifactCapability::EmptyDomain,
                ]),
                false,
            )
        }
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

pub(crate) fn coverage_is_all_of_only(coverage: &crate::RuntimeFilterCoverage) -> bool {
    let Some(crate::RuntimeFilterCoverageNode::AllOf { .. }) = usize::try_from(coverage.root)
        .ok()
        .and_then(|root| coverage.nodes.get(root))
    else {
        return false;
    };
    let mut pending = vec![coverage.root];
    let mut visited = BTreeSet::new();
    while let Some(current) = pending.pop() {
        if !visited.insert(current) {
            continue;
        }
        match usize::try_from(current)
            .ok()
            .and_then(|index| coverage.nodes.get(index))
        {
            Some(crate::RuntimeFilterCoverageNode::Witness(_)) => {}
            Some(crate::RuntimeFilterCoverageNode::AllOf { children }) => {
                pending.extend(children.iter().copied());
            }
            Some(crate::RuntimeFilterCoverageNode::AnyOf { .. }) | None => return false,
        }
    }
    true
}

pub(crate) fn validate_runtime_filter_coverage(
    coverage: &crate::RuntimeFilterCoverage,
    label: &str,
    path: &str,
    errors: &mut ValidationContext,
) -> (BTreeSet<crate::RuntimeFilterWitnessId>, bool) {
    if coverage.nodes.is_empty()
        || coverage.nodes.len() > errors.limits().runtime_filter_coverage_nodes
    {
        errors.push(ValidationError::new(
            path,
            format!(
                "runtime filter {label} coverage requires 1..={} arena nodes",
                errors.limits().runtime_filter_coverage_nodes
            ),
        ));
        return (BTreeSet::new(), false);
    }
    let Ok(root) = usize::try_from(coverage.root) else {
        errors.push(ValidationError::new(
            path,
            format!("runtime filter {label} coverage root is outside its arena"),
        ));
        return (BTreeSet::new(), false);
    };
    if root >= coverage.nodes.len() {
        errors.push(ValidationError::new(
            path,
            format!("runtime filter {label} coverage root is outside its arena"),
        ));
        return (BTreeSet::new(), false);
    }

    let mut witnesses = Vec::new();
    let mut safe = true;
    let mut depths = Vec::with_capacity(coverage.nodes.len());
    let mut child_references = 0_usize;
    for (index, node) in coverage.nodes.iter().enumerate() {
        match node {
            crate::RuntimeFilterCoverageNode::Witness(_) => depths.push(1_usize),
            crate::RuntimeFilterCoverageNode::AllOf { children }
            | crate::RuntimeFilterCoverageNode::AnyOf { children } => {
                if children.is_empty() {
                    errors.push(ValidationError::new(
                        path,
                        format!("runtime filter {label} coverage has an empty composite"),
                    ));
                }
                child_references = child_references.saturating_add(children.len());
                if child_references > errors.limits().runtime_filter_coverage_nodes {
                    safe = false;
                    errors.push(ValidationError::resource_limit(
                        path,
                        format!(
                            "runtime filter {label} coverage exceeds {} child references",
                            errors.limits().runtime_filter_coverage_nodes
                        ),
                    ));
                    break;
                }
                if children.windows(2).any(|pair| pair[0] >= pair[1]) {
                    errors.push(ValidationError::new(
                        path,
                        format!(
                            "runtime filter {label} coverage children are not strictly ordered"
                        ),
                    ));
                }
                let child_depth = children
                    .iter()
                    .filter_map(|child| usize::try_from(*child).ok())
                    .filter_map(|child| depths.get(child))
                    .copied()
                    .max()
                    .unwrap_or(0);
                if children
                    .iter()
                    .any(|child| usize::try_from(*child).map_or(true, |child| child >= index))
                {
                    safe = false;
                    errors.push(ValidationError::new(
                        path,
                        format!(
                            "runtime filter {label} coverage child does not precede its parent"
                        ),
                    ));
                }
                let depth = child_depth.saturating_add(1);
                if depth > errors.limits().runtime_filter_coverage_depth {
                    safe = false;
                    errors.push(ValidationError::resource_limit(
                        path,
                        format!(
                            "runtime filter {label} coverage exceeds semantic depth {}",
                            errors.limits().runtime_filter_coverage_depth
                        ),
                    ));
                }
                depths.push(depth);
            }
        }
    }
    let mut reachable = BTreeSet::new();
    let mut pending = vec![coverage.root];
    while let Some(current) = pending.pop() {
        if !reachable.insert(current) {
            continue;
        }
        match usize::try_from(current)
            .ok()
            .and_then(|index| coverage.nodes.get(index))
        {
            Some(crate::RuntimeFilterCoverageNode::Witness(witness)) => {
                witnesses.push(*witness);
            }
            Some(crate::RuntimeFilterCoverageNode::AllOf { children })
            | Some(crate::RuntimeFilterCoverageNode::AnyOf { children }) => {
                pending.extend(children.iter().copied());
            }
            None => safe = false,
        }
    }
    if reachable.len() != coverage.nodes.len() {
        safe = false;
        errors.push(ValidationError::new(
            path,
            format!("runtime filter {label} coverage arena contains unreachable nodes"),
        ));
    }
    let unique = witnesses.iter().copied().collect::<BTreeSet<_>>();
    if unique.len() != witnesses.len() {
        errors.push(ValidationError::new(
            path,
            format!("runtime filter {label} coverage repeats a producer witness"),
        ));
    }
    (unique, safe)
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

pub(crate) fn runtime_filter_equality_witness<'a>(
    witnesses: &RuntimeFilterWitnessIndex<'a>,
    id: crate::RuntimeFilterEqualityWitnessId,
) -> Option<&'a crate::RuntimeFilterEqualityWitness> {
    witnesses.get(&id).copied().flatten()
}

pub(crate) fn equality_key_value(
    fragment: &Fragment,
    witness: &crate::RuntimeFilterEqualityWitness,
    side: crate::JoinSide,
) -> Option<ValueId> {
    let node = fragment.nodes().get(&witness.join)?;
    let NodeKind::HashJoin { condition, .. } = &node.kind else {
        return None;
    };
    let key = condition
        .keys()
        .get(usize::try_from(witness.key_ordinal).ok()?)?;
    crate::expression_value(
        fragment,
        node.id,
        match side {
            crate::JoinSide::Left => key.left,
            crate::JoinSide::Right => key.right,
        },
    )
}

pub(crate) fn validate_runtime_filter_equality_witness(
    fragment: &Fragment,
    witness: &crate::RuntimeFilterEqualityWitness,
    domain: &crate::RuntimeFilterDomain,
    path: &str,
    errors: &mut ValidationContext,
) {
    let valid = fragment.nodes().get(&witness.join).is_some_and(|node| {
        let NodeKind::HashJoin {
            kind,
            condition,
            build_side,
            ..
        } = &node.kind
        else {
            return false;
        };
        let keys = condition.keys();
        if witness.fragment != fragment.id() || *build_side != witness.domain_side {
            return false;
        }
        let Some(key) = usize::try_from(witness.key_ordinal)
            .ok()
            .and_then(|ordinal| keys.get(ordinal))
        else {
            return false;
        };
        let domain_type = match witness.domain_side {
            crate::JoinSide::Left => fragment
                .root_expression(node.id, key.left)
                .map(|expr| &expr.ty),
            crate::JoinSide::Right => fragment
                .root_expression(node.id, key.right)
                .map(|expr| &expr.ty),
        };
        let crate::RuntimeFilterDomain::Membership { ty, null_semantics } = domain else {
            return false;
        };
        let domain_matches = domain_type.is_some_and(|actual| {
            ty == actual
                && *null_semantics
                    == if key.null_safe {
                        crate::RuntimeFilterNullSemantics::NullSafeEqual
                    } else {
                        crate::RuntimeFilterNullSemantics::NeverMatches
                    }
        });
        domain_matches
            && matches!(
                (kind, witness.domain_side),
                (crate::JoinKind::Inner, _)
                    | (crate::JoinKind::LeftOuter, crate::JoinSide::Left)
                    | (crate::JoinKind::RightOuter, crate::JoinSide::Right)
                    | (crate::JoinKind::LeftSemi, crate::JoinSide::Right)
                    | (crate::JoinKind::RightSemi, crate::JoinSide::Left)
            )
    });
    if !valid {
        errors.push(ValidationError::new(
            path,
            "runtime filter equality witness does not prove a safe hash-join key direction",
        ));
    }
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
    witnesses: &RuntimeFilterWitnessIndex<'_>,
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
        crate::RuntimeFilterProducerTarget::JoinBuildKey { equality }
            if matches!(domain, crate::RuntimeFilterDomain::Membership { .. }) =>
        {
            runtime_filter_equality_witness(witnesses, equality).is_some_and(|witness| {
                witness.fragment == fragment.id()
                    && witness.join == endpoint.node
                    && apply_point
                        == (crate::RuntimeFilterApplyPoint::NodeInput {
                            input_ordinal: witness.domain_side.input_ordinal(),
                        })
                    && equality_key_value(fragment, witness, witness.domain_side)
                        .is_some_and(|value| endpoint.values.as_ref() == [value])
            })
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
                "runtime filter producer target does not match its equality witness and exact build key"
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
    witnesses: &RuntimeFilterWitnessIndex<'_>,
    plan_producers: Option<&[crate::RuntimeFilterProducer]>,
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
                crate::RuntimeFilterConsumerTarget::RequiredScopeScan { .. } => false,
                crate::RuntimeFilterConsumerTarget::JoinProbeKey { .. } => matches!(
                    late_apply,
                    crate::LateApplyGranularity::Row | crate::LateApplyGranularity::Batch
                ),
                crate::RuntimeFilterConsumerTarget::ScanField { .. }
                | crate::RuntimeFilterConsumerTarget::AggregateTopNScanField { .. }
                | crate::RuntimeFilterConsumerTarget::ContentDemandScanField { .. } => matches!(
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

    // Only the complete plan can connect scan references to remote producers.
    // A join probe always references a local witness, even in a fragment.
    let references_match = plan_producers.is_none_or(|producers| match &consumer.target {
        crate::RuntimeFilterConsumerTarget::RequiredScopeScan { producer } => {
            producers.iter().any(|candidate| {
                candidate.witness == *producer
                    && candidate.target == crate::RuntimeFilterProducerTarget::JoinBuildPresence
            })
        }
        crate::RuntimeFilterConsumerTarget::JoinProbeKey { .. } => true,
        crate::RuntimeFilterConsumerTarget::ScanField { equality } => {
            runtime_filter_equality_witness(witnesses, *equality).is_some()
        }
        crate::RuntimeFilterConsumerTarget::AggregateTopNScanField { producer } => {
            producers.iter().any(|candidate| {
                candidate.witness == *producer
                    && matches!(
                        candidate.target,
                        crate::RuntimeFilterProducerTarget::AggregateTopNKey { .. }
                    )
            })
        }
        crate::RuntimeFilterConsumerTarget::ContentDemandScanField { producer } => {
            producers.iter().any(|candidate| {
                candidate.witness == *producer
                    && matches!(
                        candidate.target,
                        crate::RuntimeFilterProducerTarget::ContentDemand { .. }
                    )
            })
        }
    });
    let local_match = match &consumer.target {
        crate::RuntimeFilterConsumerTarget::RequiredScopeScan { producer } => {
            required_scope::presence_domain(domain)
                && required_scope::exact_consumer(consumer, *producer)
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
        crate::RuntimeFilterConsumerTarget::JoinProbeKey { equality } => {
            runtime_filter_equality_witness(witnesses, *equality).is_some_and(|witness| {
                let probe_side = witness.domain_side.opposite();
                witness.fragment == fragment.id()
                    && witness.join == consumer.endpoint.node
                    && consumer.apply_point
                        == (crate::RuntimeFilterApplyPoint::NodeInput {
                            input_ordinal: probe_side.input_ordinal(),
                        })
                    && equality_key_value(fragment, witness, probe_side)
                        .is_some_and(|value| consumer.endpoint.values.as_ref() == [value])
            })
        }
        crate::RuntimeFilterConsumerTarget::ScanField { .. }
        | crate::RuntimeFilterConsumerTarget::AggregateTopNScanField { .. }
        | crate::RuntimeFilterConsumerTarget::ContentDemandScanField { .. } => {
            let requires_root = matches!(
                &consumer.target,
                crate::RuntimeFilterConsumerTarget::ContentDemandScanField { .. }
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
    if !references_match || !local_match {
        let detail = match &consumer.target {
            crate::RuntimeFilterConsumerTarget::RequiredScopeScan { .. } => {
                "required scope consumer must name the exact prepared connector scan"
            }
            crate::RuntimeFilterConsumerTarget::AggregateTopNScanField { .. } => {
                "runtime filter Aggregate TopN consumer has no exact producer witness or scan field"
            }
            crate::RuntimeFilterConsumerTarget::ContentDemandScanField { .. } => {
                "runtime filter content demand consumer must name the corresponding target scan field"
            }
            crate::RuntimeFilterConsumerTarget::JoinProbeKey { .. }
            | crate::RuntimeFilterConsumerTarget::ScanField { .. } => {
                "runtime filter consumer target is not locally valid for its equality witness"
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
