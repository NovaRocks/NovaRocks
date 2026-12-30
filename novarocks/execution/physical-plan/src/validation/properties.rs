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

use crate::FrozenCallError;
use crate::frozen_calls::OccurrencePropertyProof;
use crate::{
    Distribution, Fragment, FragmentCuts, NodeId, NodeKind, PhysicalNode, PhysicalPlan,
    RootOrdinal, RowMultiplicity, ValueId,
};
use novarocks_scalar_types::CompileCheckpoints;

pub(super) type PropertyResourceAdmission<'a> = dyn FnMut(
        &novarocks_scalar_types::ControlOwnedResourceFacts,
    ) -> Result<(), novarocks_scalar_types::CompileControlError>
    + 'a;

/// Local definition validation consumes sealed occurrence claims. The package
/// route supplies a checked proof of the same source and its original meter.
pub(crate) enum PropertyEffectSource<'proof, 'work, 'control> {
    Sealed,
    Frozen {
        proof: &'proof OccurrencePropertyProof<'proof>,
        work: &'work mut CompileCheckpoints<'control>,
    },
}
impl PropertyEffectSource<'_, '_, '_> {
    fn expressions_safe(
        &mut self,
        fragment: &Fragment,
        node: NodeId,
        expressions: impl IntoIterator<Item = RootOrdinal>,
        allow_values: bool,
    ) -> Result<bool, FrozenCallError> {
        match self {
            Self::Sealed => node_expressions_are_replica_deterministic(
                fragment,
                node,
                expressions,
                allow_values,
            ),
            Self::Frozen { proof, work } => {
                proof.require_fragment(fragment, work)?;
                if !allow_values {
                    // Preserve the original static closed-value prerequisite
                    // separately from actual occurrence effect authority.
                    // The original graph walker allocates opaque scratch;
                    // this boundary does not claim its internal cooperation.
                    work.flush()?;
                    let mut expressions = expressions.into_iter().peekable();
                    let closed = if expressions.peek().is_none() {
                        true
                    } else {
                        crate::expression::expressions_have_closed_value_scope(
                            fragment.unit(node).ok_or(FrozenCallError::InvalidSite)?,
                            expressions,
                        )
                    };
                    work.step()?;
                    work.flush()?;
                    if !closed {
                        return Ok(false);
                    }
                }
                proof.replica_safe(node, work)
            }
        }
    }

    fn table_safe(
        &mut self,
        fragment: &Fragment,
        node: NodeId,
        function: &crate::BoundTableFunction,
        arguments: &[RootOrdinal],
    ) -> Result<bool, FrozenCallError> {
        match self {
            Self::Sealed => {
                let _ = (function, arguments);
                node_expressions_are_replica_deterministic(
                    fragment,
                    node,
                    arguments.iter().copied(),
                    true,
                )
            }
            Self::Frozen { proof, work } => {
                proof.require_fragment(fragment, work)?;
                proof.replica_safe(node, work)
            }
        }
    }
}

#[derive(Debug)]
pub enum FragmentPropertyError {
    Control(novarocks_scalar_types::CompileControlError),
    Calls(FrozenCallError),
    Structure(ValidationErrors),
}
impl From<FrozenCallError> for FragmentPropertyError {
    fn from(error: FrozenCallError) -> Self {
        match error {
            FrozenCallError::Control(cause) => Self::Control(cause),
            error => Self::Calls(error),
        }
    }
}
impl From<novarocks_scalar_types::CompileControlError> for FragmentPropertyError {
    fn from(cause: novarocks_scalar_types::CompileControlError) -> Self {
        Self::Control(cause)
    }
}
impl From<novarocks_scalar_types::ControlResourceError> for FragmentPropertyError {
    fn from(error: novarocks_scalar_types::ControlResourceError) -> Self {
        match error {
            novarocks_scalar_types::ControlResourceError::Control(cause) => Self::Control(cause),
            novarocks_scalar_types::ControlResourceError::SourceModel(message) => {
                Self::Calls(FrozenCallError::ResourceSource(message))
            }
        }
    }
}

impl std::fmt::Display for FragmentPropertyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Control(cause) => cause.fmt(f),
            Self::Calls(cause) => cause.fmt(f),
            Self::Structure(cause) => cause.fmt(f),
        }
    }
}
impl std::error::Error for FragmentPropertyError {}

/// Validate the sole output-property formulas against this fragment's exact
/// invocation claims. This stage neither derives/replans required inputs nor
/// authenticates an installed kernel. The final package must still validate
/// cuts, constants, parameters, pruning and all other application-owned facts.
///
/// The explicit projection ceilings admit the occurrence index. Existing
/// structural validators and property formulas retain opaque scratch work;
/// this API does not claim a complete first-allocation model or host MEM grant.
pub fn validate_fragment_output_properties_observed(
    fragment: &Fragment,
    source_retained_bytes: usize,
    projection_limits: crate::PropertyProofProjectionLimits,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::PropertyProofProjectionFacts, FragmentPropertyError> {
    validate_fragment_output_properties_observed_with_admission(
        fragment,
        Some((source_retained_bytes, projection_limits)),
        control,
    )
}

pub(crate) fn validate_fragment_output_properties_observed_with_admission(
    fragment: &Fragment,
    admission: Option<(usize, crate::PropertyProofProjectionLimits)>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::PropertyProofProjectionFacts, FragmentPropertyError> {
    let mut work =
        CompileCheckpoints::try_new(control, novarocks_scalar_types::CompilePhase::Validate)?;
    let result = validate_fragment_output_properties_core(fragment, admission, None, &mut work);
    if matches!(&result, Err(FragmentPropertyError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

/// Validate the same complete property laws on the caller's original meter.
/// No nested entry or footer is created. Opaque structural/formula scratch
/// still requires its original resource author; this is only a scope port.
pub fn validate_fragment_output_properties_in(
    fragment: &Fragment,
    source_retained_bytes: usize,
    projection_limits: crate::PropertyProofProjectionLimits,
    admit: &mut dyn FnMut(
        &novarocks_scalar_types::ControlOwnedResourceFacts,
    ) -> Result<(), novarocks_scalar_types::CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<crate::PropertyProofProjectionFacts, FragmentPropertyError> {
    validate_fragment_output_properties_with_admission_in(
        fragment,
        Some((source_retained_bytes, projection_limits)),
        admit,
        work,
    )
}

pub(crate) fn validate_fragment_output_properties_with_admission_in(
    fragment: &Fragment,
    admission: Option<(usize, crate::PropertyProofProjectionLimits)>,
    admit: &mut PropertyResourceAdmission<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<crate::PropertyProofProjectionFacts, FragmentPropertyError> {
    validate_fragment_output_properties_core(fragment, admission, Some(admit), work)
}

fn validate_fragment_output_properties_core(
    fragment: &Fragment,
    admission: Option<(usize, crate::PropertyProofProjectionLimits)>,
    mut admit: Option<&mut PropertyResourceAdmission<'_>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<crate::PropertyProofProjectionFacts, FragmentPropertyError> {
    let mut resources = novarocks_scalar_types::ControlResourceCounter::default();
    (|| {
        work.flush()?;
        let proof = if let Some(parent) = admit.as_deref_mut() {
            let mut contribution = novarocks_scalar_types::ControlOwnedResourceFacts::default();
            let proof = fragment.calls().property_proof_with_admission_in(
                fragment,
                admission,
                &mut |next| {
                    contribution = *next;
                    parent(next)
                },
                work,
            )?;
            resources.merge(contribution)?;
            proof
        } else {
            fragment
                .calls()
                .property_proof_observed(fragment, admission, work.control())?
        };
        work.flush()?;
        let structure = if let Some(parent) = admit.as_deref_mut() {
            super::validate_fragment_construction_after_admission_in(
                fragment,
                &mut resources,
                parent,
                work,
            )
        } else {
            super::validate_fragment_construction_after_admission(fragment)
                .map_err(FragmentPropertyError::Structure)
        };
        if matches!(&structure, Err(FragmentPropertyError::Control(_))) {
            return structure.map(|_| proof.facts());
        }
        work.step()?;
        work.flush()?;
        structure?;
        proof.require_declared_broadcast_equivalence(work)?;
        let facts = proof.facts();
        let mut errors = ValidationContext::new();
        let _completion =
            visit_property_graph(fragment, &mut resources, &mut admit, work, |event, work| {
                match event {
                    super::graph::NodeGraphEvent::Step => work.step()?,
                    super::graph::NodeGraphEvent::Ready(id) => {
                        let node = fragment
                            .nodes()
                            .get(&id)
                            .ok_or(FrozenCallError::InvalidSite)?;
                        // The sole schedule never emits a parent before its actual
                        // children. Formula scratch/clone/format remains opaque.
                        work.flush()?;
                        validate_node_output_properties_from(
                            fragment,
                            node,
                            "fragment.output_properties",
                            &mut errors,
                            &mut PropertyEffectSource::Frozen {
                                proof: &proof,
                                work,
                            },
                        )?;
                        work.step()?;
                        work.flush()?;
                        if errors.is_saturated() {
                            errors.mark_truncated();
                            return Ok(false);
                        }
                    }
                }
                Ok::<_, FragmentPropertyError>(true)
            })?;
        if !errors.is_empty() {
            return Err(FragmentPropertyError::Structure(
                ValidationErrors::from_collector(errors),
            ));
        }
        Ok(facts)
    })()
}

fn visit_property_graph(
    fragment: &Fragment,
    resources: &mut novarocks_scalar_types::ControlResourceCounter,
    admit: &mut Option<&mut PropertyResourceAdmission<'_>>,
    work: &mut CompileCheckpoints<'_>,
    mut observe: impl FnMut(
        super::graph::NodeGraphEvent,
        &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FragmentPropertyError>,
) -> Result<Option<usize>, FragmentPropertyError> {
    if let Some(parent) = admit.as_deref_mut() {
        super::graph::visit_node_graph_child_first_in(fragment, resources, parent, work, observe)
    } else {
        super::graph::visit_node_graph_child_first(fragment, |event| observe(event, work))
    }
}

pub(crate) fn validate_fragment_partition_identities(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    errors: &mut ValidationContext,
) {
    let mut spaces = BTreeMap::new();
    let mut counts = BTreeMap::new();
    for node in fragment.nodes().values() {
        for (ordinal, properties) in node.required_inputs.iter().enumerate() {
            register_partition_identity(
                &properties.distribution,
                &format!("nodes[{}].required_inputs[{ordinal}]", node.id.get()),
                &mut spaces,
                &mut counts,
                errors,
            );
        }
        register_partition_identity(
            &node.output_properties.distribution,
            &format!("nodes[{}].output_properties", node.id.get()),
            &mut spaces,
            &mut counts,
            errors,
        );
        if let NodeKind::TableWriter { target } = &node.kind {
            register_partition_identity(
                &target.required_distribution,
                &format!("nodes[{}].writer.required_distribution", node.id.get()),
                &mut spaces,
                &mut counts,
                errors,
            );
        }
    }
    for (direction, ordinal, partitioning) in cuts
        .inbound
        .iter()
        .enumerate()
        .flat_map(|(ordinal, cut)| {
            [
                ("inbound.source", ordinal, &cut.partitioning.source),
                (
                    "inbound.destination",
                    ordinal,
                    &cut.partitioning.destination,
                ),
            ]
        })
        .chain(cuts.outbound.iter().enumerate().flat_map(|(ordinal, cut)| {
            [
                ("outbound.source", ordinal, &cut.partitioning.source),
                (
                    "outbound.destination",
                    ordinal,
                    &cut.partitioning.destination,
                ),
            ]
        }))
    {
        register_partition_identity(
            partitioning,
            &format!("cuts.{direction}[{ordinal}].partitioning"),
            &mut spaces,
            &mut counts,
            errors,
        );
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PartitionSpaceDefinition {
    Hash(crate::HashPartitionScheme),
    Bucket(crate::BucketPartitionScheme),
}

pub(crate) fn validate_partition_identities(plan: &PhysicalPlan, errors: &mut ValidationContext) {
    let mut spaces = BTreeMap::new();
    let mut counts = BTreeMap::new();
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            for (ordinal, properties) in node.required_inputs.iter().enumerate() {
                register_partition_identity(
                    &properties.distribution,
                    &format!(
                        "fragments[{}].nodes[{}].required_inputs[{ordinal}]",
                        fragment.id().get(),
                        node.id.get()
                    ),
                    &mut spaces,
                    &mut counts,
                    errors,
                );
            }
            register_partition_identity(
                &node.output_properties.distribution,
                &format!(
                    "fragments[{}].nodes[{}].output_properties",
                    fragment.id().get(),
                    node.id.get()
                ),
                &mut spaces,
                &mut counts,
                errors,
            );
            if let NodeKind::TableWriter { target } = &node.kind {
                register_partition_identity(
                    &target.required_distribution,
                    &format!(
                        "fragments[{}].nodes[{}].writer.required_distribution",
                        fragment.id().get(),
                        node.id.get()
                    ),
                    &mut spaces,
                    &mut counts,
                    errors,
                );
            }
        }
    }
    for edge in plan.edges().values() {
        register_partition_identity(
            &edge.partitioning.source,
            &format!("edges[{}].partitioning.source", edge.id.get()),
            &mut spaces,
            &mut counts,
            errors,
        );
        register_partition_identity(
            &edge.partitioning.destination,
            &format!("edges[{}].partitioning.destination", edge.id.get()),
            &mut spaces,
            &mut counts,
            errors,
        );
    }
}

pub(crate) fn register_partition_identity(
    distribution: &Distribution,
    path: &str,
    spaces: &mut BTreeMap<novarocks_scalar_types::PartitionSpaceId, PartitionSpaceDefinition>,
    counts: &mut BTreeMap<
        novarocks_scalar_types::PartitionCountParameterId,
        crate::PartitionCountDomain,
    >,
    errors: &mut ValidationContext,
) {
    let (space, definition) = match distribution {
        Distribution::Hash { scheme, .. } | Distribution::ConditionalKey { scheme, .. } => {
            if counts
                .insert(scheme.count.id, scheme.count.admissible)
                .is_some_and(|existing| existing != scheme.count.admissible)
            {
                errors.push(ValidationError::new(
                    path,
                    "partition-count parameter identity has conflicting admissible domains",
                ));
            }
            (scheme.space, PartitionSpaceDefinition::Hash(scheme.clone()))
        }
        Distribution::BucketShuffle { scheme, .. } => (
            scheme.space,
            PartitionSpaceDefinition::Bucket(scheme.clone()),
        ),
        Distribution::Unconstrained
        | Distribution::Singleton
        | Distribution::RoundRobin
        | Distribution::Broadcast => return,
    };
    if spaces
        .insert(space, definition.clone())
        .is_some_and(|existing| existing != definition)
    {
        errors.push(ValidationError::new(
            path,
            "partition-space identity has conflicting definitions",
        ));
    }
}

pub(crate) fn validate_distribution(
    fragment: &Fragment,
    distribution: &Distribution,
    label: &str,
    errors: &mut ValidationContext,
) {
    let path = format!("fragments[{}].{label}", fragment.id().get());
    let (keys, algorithm) = match distribution {
        Distribution::Hash { keys, scheme } => {
            if !matches!(
                scheme.definition.algorithm,
                novarocks_scalar_types::PartitionHashAlgorithm::ExchangeV1
                    | novarocks_scalar_types::PartitionHashAlgorithm::ExchangeV2
                    | novarocks_scalar_types::PartitionHashAlgorithm::VariantV1
                    | novarocks_scalar_types::PartitionHashAlgorithm::VariantGroupingV1
                    | novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1
            ) {
                errors.push(ValidationError::new(
                    &path,
                    "ordinary hash partitioning uses the wrong hash algorithm",
                ));
            }
            validate_partition_count_domain(&scheme.count.admissible, &path, errors);
            (Some(keys), Some(scheme.definition.algorithm))
        }
        Distribution::ConditionalKey {
            applies,
            keys,
            scheme,
        } => {
            require_value(fragment, *applies, &path, errors);
            if fragment
                .values()
                .get(applies)
                .is_some_and(|value| value.ty.data_type() != &arrow_schema::DataType::Boolean)
            {
                errors.push(ValidationError::new(
                    &path,
                    "conditional partition applicability is not Boolean",
                ));
            }
            if scheme.definition.algorithm
                != novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1
            {
                errors.push(ValidationError::new(
                    &path,
                    "conditional partitioning requires the hierarchical hash identity",
                ));
            }
            validate_partition_count_domain(&scheme.count.admissible, &path, errors);
            (Some(keys), Some(scheme.definition.algorithm))
        }
        Distribution::BucketShuffle { keys, scheme } => {
            if scheme.bucket_count == 0 || scheme.bucket_count > MAX_PARTITION_COUNT {
                errors.push(ValidationError::new(
                    &path,
                    "bucket partition count must be within the supported bound",
                ));
            }
            if scheme.hash != novarocks_scalar_types::PartitionHashAlgorithm::BucketCrc32V1 {
                errors.push(ValidationError::new(
                    &path,
                    "bucket partitioning uses the wrong hash algorithm",
                ));
            }
            if scheme.layout != novarocks_scalar_types::BucketLayoutAlgorithm::DenseZeroBasedV1
                || scheme.ordinal_domain.first_ordinal != 0
                || scheme.ordinal_domain.ordinal_count != scheme.bucket_count
                || scheme.ordinal_domain.evidence_digest == [0; 32]
            {
                errors.push(ValidationError::new(
                    &path,
                    "bucket partitioning lacks a complete dense ordinal-domain proof",
                ));
            }
            (Some(keys), Some(scheme.hash))
        }
        Distribution::Unconstrained
        | Distribution::Singleton
        | Distribution::RoundRobin
        | Distribution::Broadcast => (None, None),
    };
    if let Some(keys) = keys {
        if keys.is_empty() {
            errors.push(ValidationError::new(
                &path,
                "keyed distribution has no keys",
            ));
        }
        if algorithm.is_some_and(|algorithm| algorithm.is_variant())
            && !keys.iter().any(|key| {
                fragment.values().get(key).is_some_and(|value| {
                    novarocks_scalar_types::contains_variant(value.ty.value_type())
                })
            })
        {
            errors.push(ValidationError::new(
                &path,
                "Variant partition identity requires a declared Variant leaf",
            ));
        }
        for value in keys.iter() {
            require_value(fragment, *value, &path, errors);
            if let (Some(algorithm), Some(value)) = (algorithm, fragment.values().get(value))
                && !algorithm.supports_partition_value_type(&value.ty)
            {
                errors.push(ValidationError::new(
                    &path,
                    "keyed distribution uses a data type outside its hash algorithm domain",
                ));
            }
        }
    }
}

pub(crate) fn validate_partition_count_domain(
    domain: &crate::PartitionCountDomain,
    path: &str,
    errors: &mut ValidationContext,
) {
    if domain.min == 0 || domain.min > domain.max || domain.max > MAX_PARTITION_COUNT {
        errors.push(ValidationError::new(
            path,
            "partition-count domain must be non-zero, ordered and bounded",
        ));
    }
    if domain.requires_power_of_two
        && domain
            .min
            .checked_next_power_of_two()
            .is_none_or(|first| first > domain.max)
    {
        errors.push(ValidationError::new(
            path,
            "power-of-two partition-count domain has no admissible member",
        ));
    }
}

pub(crate) fn properties_satisfy(
    actual: &crate::PhysicalProperties,
    required: &crate::PhysicalProperties,
) -> bool {
    let distribution = match &required.distribution {
        Distribution::Unconstrained => true,
        required => &actual.distribution == required,
    };
    distribution
        && (required.local == crate::LocalLayout::Unknown || actual.local == required.local)
        && actual.row_multiplicity == required.row_multiplicity
        && actual.ordering.len() >= required.ordering.len()
        && actual.ordering[..required.ordering.len()] == *required.ordering
}

fn nest_loop_join_output_distribution(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    kind: crate::JoinKind,
    distribution: crate::NestLoopJoinDistribution,
    predicate: Option<RootOrdinal>,
    source: &mut PropertyEffectSource<'_, '_, '_>,
) -> Result<Option<Distribution>, FrozenCallError> {
    let Some(mut output) =
        nest_loop_join_placement_distribution_from(fragment, node, kind, distribution, children)
    else {
        return Ok(None);
    };
    if output == Distribution::Broadcast
        && let Some(predicate) = predicate
        && !source.expressions_safe(fragment, node.id, std::iter::once(predicate), true)?
    {
        output = Distribution::Unconstrained;
    }
    Ok(Some(output))
}

/// Placement is a structural prerequisite, independently of predicate effects
/// that may relinquish an otherwise provided output distribution.
pub(crate) fn nest_loop_join_placement_distribution(
    fragment: &Fragment,
    node: &PhysicalNode,
    kind: crate::JoinKind,
    distribution: crate::NestLoopJoinDistribution,
) -> Option<Distribution> {
    nest_loop_join_placement_distribution_from(
        fragment,
        node,
        kind,
        distribution,
        ChildProperties::Declared,
    )
}

fn nest_loop_join_placement_distribution_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    kind: crate::JoinKind,
    distribution: crate::NestLoopJoinDistribution,
    children: ChildProperties<'_>,
) -> Option<Distribution> {
    let [left, right] = node.inputs.as_ref() else {
        return None;
    };
    if node.required_inputs.len() != 2 {
        return None;
    }
    let inputs = [
        children.get(fragment, left)?,
        children.get(fragment, right)?,
    ];
    match distribution {
        crate::NestLoopJoinDistribution::Singleton => {
            let complete = inputs
                .iter()
                .zip(&node.required_inputs)
                .all(|(input, required)| {
                    input.distribution == Distribution::Singleton
                        && required.distribution == Distribution::Singleton
                        && input.row_multiplicity == RowMultiplicity::SingleCopy
                        && required.row_multiplicity == RowMultiplicity::SingleCopy
                });
            complete.then_some(Distribution::Singleton)
        }
        crate::NestLoopJoinDistribution::BroadcastRight => {
            if !matches!(
                kind,
                crate::JoinKind::Cross
                    | crate::JoinKind::Inner
                    | crate::JoinKind::LeftOuter
                    | crate::JoinKind::LeftSemi
                    | crate::JoinKind::LeftAnti
                    | crate::JoinKind::NullAwareLeftAnti
            ) || inputs[1].distribution != Distribution::Broadcast
                || node.required_inputs[1].distribution != Distribution::Broadcast
                || inputs[1].row_multiplicity != RowMultiplicity::Replicated
                || node.required_inputs[1].row_multiplicity != RowMultiplicity::Replicated
                || inputs[0].row_multiplicity != RowMultiplicity::SingleCopy
                || node.required_inputs[0].row_multiplicity != RowMultiplicity::SingleCopy
                || node.required_inputs[0].distribution != inputs[0].distribution
            {
                return None;
            }
            Some(inputs[0].distribution.clone())
        }
    }
}

pub(crate) fn set_operation_output_distribution(
    fragment: &Fragment,
    node: &PhysicalNode,
    kind: crate::SetOperationKind,
) -> Option<Distribution> {
    set_operation_output_distribution_from(fragment, node, kind, ChildProperties::Declared)
}

fn set_operation_output_distribution_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    kind: crate::SetOperationKind,
    children: ChildProperties<'_>,
) -> Option<Distribution> {
    let NodeKind::SetOp { input_mappings, .. } = &node.kind else {
        return None;
    };
    let inputs = node
        .inputs
        .iter()
        .map(|input| children.get(fragment, input))
        .collect::<Option<Vec<_>>>()?;
    if inputs.len() < 2
        || inputs.len() != input_mappings.len()
        || inputs.len() != node.required_inputs.len()
        || inputs
            .iter()
            .any(|input| input.row_multiplicity != RowMultiplicity::SingleCopy)
        || node
            .required_inputs
            .iter()
            .any(|required| required.row_multiplicity != RowMultiplicity::SingleCopy)
    {
        return None;
    }
    if kind == crate::SetOperationKind::UnionAll {
        return Some(
            if inputs
                .iter()
                .all(|input| input.distribution == Distribution::Singleton)
            {
                Distribution::Singleton
            } else {
                Distribution::Unconstrained
            },
        );
    }
    let exact_inputs = inputs
        .iter()
        .zip(&node.required_inputs)
        .all(|(input, required)| required.distribution == input.distribution);
    if !exact_inputs {
        return None;
    }
    if inputs
        .iter()
        .all(|input| input.distribution == Distribution::Singleton)
    {
        return Some(Distribution::Singleton);
    }

    let comparison_pattern = occurrence_equivalence_pattern(input_mappings.first()?);
    if input_mappings
        .iter()
        .skip(1)
        .any(|mapping| occurrence_equivalence_pattern(mapping) != comparison_pattern)
    {
        return None;
    }
    let mut output_sources = BTreeMap::new();
    for (output, source) in node.output.columns.iter().zip(input_mappings.first()?) {
        if output_sources
            .insert(*output, *source)
            .is_some_and(|existing| existing != *source)
        {
            return None;
        }
    }
    let representative_ordinals = comparison_pattern
        .iter()
        .enumerate()
        .filter_map(|(ordinal, representative)| (*representative == ordinal).then_some(ordinal))
        .collect::<Vec<_>>();

    let hash_scheme =
        inputs
            .iter()
            .zip(input_mappings)
            .try_fold(None, |expected, (input, mapping)| {
                match &input.distribution {
                    Distribution::Hash { keys, scheme }
                        if mapping_keys_match(keys, mapping, &representative_ordinals)
                            && supports_grouping_hash_identity(fragment, keys, scheme) =>
                    {
                        match expected {
                            None => Some(Some(scheme)),
                            Some(expected) if expected == scheme => Some(Some(expected)),
                            Some(_) => None,
                        }
                    }
                    _ => None,
                }
            });
    if let Some(Some(scheme)) = hash_scheme {
        return Some(Distribution::Hash {
            keys: representative_ordinals
                .iter()
                .map(|ordinal| node.output.columns[*ordinal])
                .collect(),
            scheme: scheme.clone(),
        });
    }

    let bucket_scheme =
        inputs
            .iter()
            .zip(input_mappings)
            .try_fold(None, |expected, (input, mapping)| {
                match &input.distribution {
                    Distribution::BucketShuffle { keys, scheme }
                        if mapping_keys_match(keys, mapping, &representative_ordinals) =>
                    {
                        match expected {
                            None => Some(Some(scheme)),
                            Some(expected) if expected == scheme => Some(Some(expected)),
                            Some(_) => None,
                        }
                    }
                    _ => None,
                }
            });
    bucket_scheme
        .flatten()
        .map(|scheme| Distribution::BucketShuffle {
            keys: representative_ordinals
                .iter()
                .map(|ordinal| node.output.columns[*ordinal])
                .collect(),
            scheme: scheme.clone(),
        })
}

pub(crate) fn occurrence_equivalence_pattern(values: &[ValueId]) -> Vec<usize> {
    let mut representatives = BTreeMap::new();
    values
        .iter()
        .enumerate()
        .map(|(ordinal, value)| *representatives.entry(*value).or_insert(ordinal))
        .collect()
}

pub(crate) fn mapping_keys_match(
    keys: &[ValueId],
    mapping: &[ValueId],
    ordinals: &[usize],
) -> bool {
    keys.iter()
        .copied()
        .eq(ordinals.iter().map(|ordinal| mapping[*ordinal]))
}

pub(crate) fn validate_node_output_properties(
    fragment: &Fragment,
    node: &PhysicalNode,
    path: &str,
    errors: &mut ValidationContext,
) {
    if let Err(error) = validate_node_output_properties_from(
        fragment,
        node,
        path,
        errors,
        &mut PropertyEffectSource::Sealed,
    ) {
        // Legacy mode has no compile owner and cannot produce Control; any
        // new invariant failure must still prevent standalone publication.
        match error {
            FrozenCallError::MissingLegacyMetadata(_) => {
                errors.push(ValidationError::unsupported_capability(
                    path,
                    "legacy property publication requires original binding metadata",
                ));
            }
            error => errors.push(ValidationError::new(path, error.to_string())),
        }
    }
}

/// Stage the sole output formulas in the original child-first DAG schedule.
/// Every child read uses its candidate; absent candidates and unsatisfied
/// authored input requirements fail instead of consulting old declarations.
/// Values retain their explicit placement choice; Exchange reads its exact
/// inbound cut. The source and its occurrence proof remain immutable.
///
/// This returns candidate facts, not a published snapshot. Applying them must
/// consume the source after dropping its loans, rebuild roots/calls/proofs and
/// validate the complete Package. Claim correspondence does not authenticate
/// installed implementations. Projection limits cover the occurrence index
/// only: structural/Kahn/cut scratch, candidate maps and property clones need
/// caller admission; this API neither models all allocations nor grants MEM.
pub fn derive_fragment_output_properties_observed(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    source_retained_bytes: usize,
    projection_limits: crate::PropertyProofProjectionLimits,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<
    (
        BTreeMap<NodeId, crate::PhysicalProperties>,
        crate::PropertyProofProjectionFacts,
    ),
    FragmentPropertyError,
> {
    derive_fragment_output_properties_observed_with_admission(
        fragment,
        cuts,
        Some((source_retained_bytes, projection_limits)),
        control,
    )
}

pub(crate) fn derive_fragment_output_properties_observed_with_admission(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    admission: Option<(usize, crate::PropertyProofProjectionLimits)>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<
    (
        BTreeMap<NodeId, crate::PhysicalProperties>,
        crate::PropertyProofProjectionFacts,
    ),
    FragmentPropertyError,
> {
    let mut work =
        CompileCheckpoints::try_new(control, novarocks_scalar_types::CompilePhase::Validate)?;
    let result = derive_fragment_output_properties_core(fragment, cuts, admission, None, &mut work);
    if matches!(&result, Err(FragmentPropertyError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

/// Derive the same candidate formulas on the caller's meter and resource hook.
/// Graph/index scratch is included; candidate/diagnostic/formula owners still
/// require admission. This port creates no new entry/footer or runtime owner.
pub fn derive_fragment_output_properties_in(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    source_retained_bytes: usize,
    projection_limits: crate::PropertyProofProjectionLimits,
    admit: &mut PropertyResourceAdmission<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<
    (
        BTreeMap<NodeId, crate::PhysicalProperties>,
        crate::PropertyProofProjectionFacts,
    ),
    FragmentPropertyError,
> {
    derive_fragment_output_properties_core(
        fragment,
        cuts,
        Some((source_retained_bytes, projection_limits)),
        Some(admit),
        work,
    )
}

fn derive_fragment_output_properties_core(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    admission: Option<(usize, crate::PropertyProofProjectionLimits)>,
    mut admit: Option<&mut PropertyResourceAdmission<'_>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<
    (
        BTreeMap<NodeId, crate::PhysicalProperties>,
        crate::PropertyProofProjectionFacts,
    ),
    FragmentPropertyError,
> {
    let mut resources = novarocks_scalar_types::ControlResourceCounter::default();
    (|| {
        work.flush()?;
        let proof = if let Some(parent) = admit.as_deref_mut() {
            let mut contribution = novarocks_scalar_types::ControlOwnedResourceFacts::default();
            let proof = fragment.calls().property_proof_with_admission_in(
                fragment,
                admission,
                &mut |next| {
                    contribution = *next;
                    parent(next)
                },
                work,
            )?;
            resources.merge(contribution)?;
            proof
        } else {
            fragment
                .calls()
                .property_proof_observed(fragment, admission, work.control())?
        };
        work.flush()?;
        let structure = if let Some(parent) = admit.as_deref_mut() {
            super::validate_fragment_construction_after_admission_in(
                fragment,
                &mut resources,
                parent,
                work,
            )
        } else {
            super::validate_fragment_construction_after_admission(fragment)
                .map_err(FragmentPropertyError::Structure)
        };
        if let Err(FragmentPropertyError::Control(cause)) = &structure {
            return Err(FragmentPropertyError::Control(cause.clone()));
        }
        work.step()?;
        work.flush()?;
        structure?;
        let mut candidates = BTreeMap::new();
        let mut errors = ValidationContext::new();
        let completion = visit_property_graph(
            fragment,
            &mut resources,
            &mut admit,
            work,
            |event, work| {
                match event {
                    super::graph::NodeGraphEvent::Step => work.step()?,
                    super::graph::NodeGraphEvent::Ready(id) => {
                        let node = fragment
                            .nodes()
                            .get(&id)
                            .ok_or(FrozenCallError::InvalidSite)?;
                        for (input, required) in node.inputs.iter().zip(&node.required_inputs) {
                            let Some(actual) = candidates.get(input) else {
                                errors.push(ValidationError::new(
                                    "fragment.property_derivation",
                                    "property derivation lacks a child candidate",
                                ));
                                work.step()?;
                                return Ok(false);
                            };
                            work.flush()?;
                            let satisfies = properties_satisfy(actual, required);
                            work.step()?;
                            work.flush()?;
                            if !satisfies {
                                errors.push(ValidationError::new("fragment.property_derivation", "candidate child properties do not satisfy the authored input requirement"));
                                return Ok(false);
                            }
                        }
                        let mut exchange_anchor = None;
                        if matches!(node.kind, NodeKind::ExchangeSource { .. }) {
                            for cut in &cuts.inbound {
                                work.step()?;
                                if cut.destination_node == id {
                                    if exchange_anchor.is_some()
                                        || cut.source_fragment == fragment.id()
                                        || !super::cuts::inbound_cut_matches_exchange_source(
                                            cut, node,
                                        )
                                    {
                                        errors.push(ValidationError::new(
                                        "fragment.property_derivation",
                                        "exchange property derivation lacks one exact inbound cut",
                                    ));
                                        return Ok(false);
                                    }
                                    exchange_anchor = Some(cut);
                                }
                            }
                            if exchange_anchor.is_none() {
                                errors.push(ValidationError::new(
                                    "fragment.property_derivation",
                                    "exchange property derivation lacks one exact inbound cut",
                                ));
                                return Ok(false);
                            }
                        }
                        work.flush()?;
                        let expected = derive_node_output_properties_from(
                            fragment,
                            node,
                            ChildProperties::Candidates(&candidates),
                            PropertyOutputTarget::Derived,
                            exchange_anchor,
                            "fragment.property_derivation",
                            &mut errors,
                            &mut PropertyEffectSource::Frozen {
                                proof: &proof,
                                work,
                            },
                        )?;
                        work.step()?;
                        work.flush()?;
                        let Some(expected) = expected else {
                            errors.push(ValidationError::new(
                                "fragment.property_derivation",
                                "operator properties lack their exact construction prerequisites",
                            ));
                            return Ok(false);
                        };
                        if !errors.is_empty() {
                            return Ok(false);
                        }
                        candidates.insert(id, expected);
                        work.step()?;
                    }
                }
                Ok::<_, FragmentPropertyError>(true)
            },
        )?;
        work.flush()?;
        if (completion != Some(fragment.nodes().len())
            || candidates.len() != fragment.nodes().len())
            && errors.is_empty()
        {
            errors.push(ValidationError::new(
                "fragment.property_derivation",
                "property derivation did not complete the source DAG",
            ));
        }
        if !errors.is_empty() {
            return Err(FragmentPropertyError::Structure(
                ValidationErrors::from_collector(errors),
            ));
        }
        Ok((candidates, proof.facts()))
    })()
}

/// Derive the original replica-sensitive operator formulas from complete
/// occurrence claims for this immutable snapshot. The child properties must
/// already be final in this same source. This does not plan placement, derive
/// the other operator families, mutate the source or publish a fragment.
///
/// `None` explicitly means this node has no formula in this port. Consumers
/// must not substitute a default. After applying a result to a new snapshot,
/// rebuild its exact roots/call proofs and perform full package admission.
///
/// This port validates claim correspondence, not installed implementation
/// ownership; the FE must prepare the original selected owner first.
///
/// Projection ceilings cover only the occurrence index. The caller must admit
/// delegated structural scratch and output property clones before entry;
/// neither these ceilings nor the returned facts grant host memory.
pub fn derive_replica_sensitive_output_properties_observed(
    fragment: &Fragment,
    node: NodeId,
    source_retained_bytes: usize,
    projection_limits: crate::PropertyProofProjectionLimits,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<
    Option<(
        crate::PhysicalProperties,
        crate::PropertyProofProjectionFacts,
    )>,
    FragmentPropertyError,
> {
    let mut work =
        CompileCheckpoints::try_new(control, novarocks_scalar_types::CompilePhase::Validate)?;
    let result = (|| {
        work.flush()?;
        let proof = fragment.calls().property_proof(
            fragment,
            source_retained_bytes,
            projection_limits,
            control,
        )?;
        work.flush()?;
        let structure = super::validate_fragment_construction_after_admission(fragment);
        work.step()?;
        work.flush()?;
        structure.map_err(FragmentPropertyError::Structure)?;
        let found = fragment.nodes().get(&node);
        work.step()?;
        let Some(node) = found else {
            let mut errors = ValidationContext::new();
            errors.push(ValidationError::new(
                "fragment.property_derivation.node",
                "property derivation references an absent node",
            ));
            return Err(FragmentPropertyError::Structure(
                ValidationErrors::from_collector(errors),
            ));
        };
        // Provisional output claims are not replica authority. In particular,
        // a Filter or Project may relinquish an unsafe Broadcast claim here.
        // Final package validation checks the rebuilt snapshot, not this loan.
        let mut source = PropertyEffectSource::Frozen {
            proof: &proof,
            work: &mut work,
        };
        let properties = match &node.kind {
            NodeKind::Filter { predicates } => filter_output_properties_from(
                fragment,
                node,
                ChildProperties::Declared,
                predicates,
                &mut source,
            )?,
            NodeKind::Project { expressions } => project_output_properties_from(
                fragment,
                node,
                ChildProperties::Declared,
                expressions,
                &mut source,
            )?,
            NodeKind::TableFunction {
                function,
                arguments,
                outputs,
                ..
            } => table_function_output_properties_from(
                fragment,
                node,
                ChildProperties::Declared,
                (function, arguments, outputs),
                &mut source,
            )?,
            _ => None,
        };
        work.step()?;
        work.flush()?;
        Ok(properties.map(|properties| (properties, proof.facts())))
    })();
    if matches!(&result, Err(FragmentPropertyError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

/// Candidate mode never falls back to an old declaration. All other node
/// facts and occurrence proofs still borrow the original immutable source.
#[derive(Clone, Copy)]
enum ChildProperties<'a> {
    Declared,
    Candidates(&'a BTreeMap<NodeId, crate::PhysicalProperties>),
}
impl<'a> ChildProperties<'a> {
    fn get<'source>(
        self,
        fragment: &'source Fragment,
        id: &NodeId,
    ) -> Option<&'source crate::PhysicalProperties>
    where
        'a: 'source,
    {
        match self {
            Self::Declared => fragment.nodes().get(id).map(|node| &node.output_properties),
            Self::Candidates(properties) => properties.get(id),
        }
    }
}

/// Both routes execute one formula and the same prerequisite predicates.
/// Derivation tests the computed output; validation tests the declared output.
#[derive(Clone, Copy)]
enum PropertyOutputTarget {
    Declared,
    Derived,
}
impl PropertyOutputTarget {
    fn actual<'a>(
        self,
        node: &'a PhysicalNode,
        expected: &'a crate::PhysicalProperties,
    ) -> &'a crate::PhysicalProperties {
        match self {
            Self::Declared => &node.output_properties,
            Self::Derived => expected,
        }
    }
}

fn filter_output_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    predicates: &[RootOrdinal],
    source: &mut PropertyEffectSource<'_, '_, '_>,
) -> Result<Option<crate::PhysicalProperties>, FrozenCallError> {
    let Some(input) = node
        .inputs
        .first()
        .and_then(|input| children.get(fragment, input))
    else {
        return Ok(None);
    };
    Ok(Some(crate::derive_filter_output_properties(
        input,
        source.expressions_safe(fragment, node.id, predicates.iter().copied(), true)?,
    )))
}

fn project_output_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    expressions: &[(RootOrdinal, ValueId)],
    source: &mut PropertyEffectSource<'_, '_, '_>,
) -> Result<Option<crate::PhysicalProperties>, FrozenCallError> {
    let Some(input) = node
        .inputs
        .first()
        .and_then(|input| children.get(fragment, input))
    else {
        return Ok(None);
    };
    Ok(Some(crate::derive_project_output_properties(
        input,
        &node.output.columns,
        source.expressions_safe(
            fragment,
            node.id,
            expressions.iter().map(|(expression, _)| *expression),
            true,
        )?,
    )))
}

pub(crate) fn validate_node_output_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    path: &str,
    errors: &mut ValidationContext,
    source: &mut PropertyEffectSource<'_, '_, '_>,
) -> Result<(), FrozenCallError> {
    derive_node_output_properties_from(
        fragment,
        node,
        ChildProperties::Declared,
        PropertyOutputTarget::Declared,
        None,
        path,
        errors,
        source,
    )
    .map(|_| ())
}

fn derive_node_output_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    target: PropertyOutputTarget,
    exchange_anchor: Option<&crate::InboundFragmentCut>,
    path: &str,
    errors: &mut ValidationContext,
    source: &mut PropertyEffectSource<'_, '_, '_>,
) -> Result<Option<crate::PhysicalProperties>, FrozenCallError> {
    let empty = crate::PhysicalProperties {
        local: crate::LocalLayout::Unknown,
        distribution: Distribution::Unconstrained,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let expected = match &node.kind {
        NodeKind::Scan { relation, .. } => {
            if relation.provided_properties().row_multiplicity != RowMultiplicity::SingleCopy
                || relation.provided_properties().distribution == Distribution::Broadcast
            {
                errors.push(ValidationError::new(
                    path,
                    "scan output requires single-copy connector work ownership",
                ));
            }
            Some(relation.provided_properties().clone())
        }
        NodeKind::Filter { predicates } => {
            let Some(expected) =
                filter_output_properties_from(fragment, node, children, predicates, source)?
            else {
                return Ok(None);
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "filter output properties exceed its deterministic predicate proof",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::Limit { phase, .. } => {
            let Some(input) = node
                .inputs
                .first()
                .and_then(|input| children.get(fragment, input))
            else {
                return Ok(None);
            };
            let expected = phase.output_properties(input);
            if input.row_multiplicity != RowMultiplicity::SingleCopy
                || target.actual(node, &expected) != &expected
            {
                errors.push(ValidationError::new(
                    path,
                    "limit output properties do not match its phase and input",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::Project { expressions } => {
            let Some(expected) =
                project_output_properties_from(fragment, node, children, expressions, source)?
            else {
                return Ok(None);
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "project output properties differ from the guarantees preserved by its output",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::Sort { order_by, mode } => {
            let Some(input) = node
                .inputs
                .first()
                .and_then(|input| children.get(fragment, input))
            else {
                return Ok(None);
            };
            let required = node.required_inputs.first();
            let partition_by = match mode {
                crate::SortMode::Global | crate::SortMode::Lanes => &[][..],
                crate::SortMode::Analytic { partition_by, .. }
                | crate::SortMode::PartitionTopN { partition_by, .. } => partition_by,
            };
            let partition_values = direct_order_values(fragment, node.id, partition_by);
            let expected_ordering = derive_ordering(fragment, node.id, partition_by, order_by);
            let expected = crate::PhysicalProperties {
                local: if matches!(mode, crate::SortMode::Global) {
                    crate::LocalLayout::Single
                } else {
                    input.local.clone()
                },
                distribution: if matches!(mode, crate::SortMode::Global) {
                    Distribution::Singleton
                } else {
                    input.distribution.clone()
                },
                row_multiplicity: if matches!(mode, crate::SortMode::Global) {
                    RowMultiplicity::SingleCopy
                } else {
                    input.row_multiplicity
                },
                ordering: expected_ordering.clone().unwrap_or_default().into(),
            };
            let actual = target.actual(node, &expected);
            let distribution_valid = match mode {
                crate::SortMode::Global => {
                    required.is_some_and(|required| {
                        required.distribution == Distribution::Singleton
                            && required.ordering.is_empty()
                    }) && input.distribution == Distribution::Singleton
                        && actual.distribution == Distribution::Singleton
                }
                crate::SortMode::Lanes => {
                    required.is_some_and(|required| {
                        required.ordering.is_empty()
                            && required.distribution == input.distribution
                            && properties_satisfy(input, required)
                    }) && input.distribution == actual.distribution
                }
                crate::SortMode::Analytic { .. } | crate::SortMode::PartitionTopN { .. } => {
                    required.is_some_and(|required| {
                        let prefix = match mode {
                            crate::SortMode::Analytic { known_prefix, .. } => {
                                *known_prefix as usize
                            }
                            _ => 0,
                        };
                        expected.ordering.get(..prefix) == Some(&*required.ordering)
                            && properties_satisfy(input, required)
                            && required.distribution == input.distribution
                    }) && input.distribution == actual.distribution
                        && partition_values.is_some_and(|keys| {
                            distribution_colocates_by(&input.distribution, &keys)
                                && locally_colocated(fragment, input, &keys)
                        })
                }
            };
            let multiplicity_valid = match mode {
                crate::SortMode::Global | crate::SortMode::Lanes => {
                    required.is_some_and(|required| {
                        required.row_multiplicity == RowMultiplicity::SingleCopy
                    }) && input.row_multiplicity == RowMultiplicity::SingleCopy
                        && actual.row_multiplicity == RowMultiplicity::SingleCopy
                }
                crate::SortMode::Analytic { .. } | crate::SortMode::PartitionTopN { .. } => {
                    required
                        .is_some_and(|required| required.row_multiplicity == input.row_multiplicity)
                        && actual.row_multiplicity == input.row_multiplicity
                }
            };
            if !distribution_valid || !multiplicity_valid || actual.local != expected.local {
                errors.push(ValidationError::new(
                    path,
                    "sort mode lacks its exact input and output distribution contract",
                ));
            }
            if expected_ordering.as_deref() != Some(actual.ordering.as_ref()) {
                errors.push(ValidationError::new(
                    path,
                    "sort output ordering differs from its exact partition and order keys",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::TopN {
            order_by, phase, ..
        } => {
            let Some(input) = node
                .inputs
                .first()
                .and_then(|input| children.get(fragment, input))
            else {
                return Ok(None);
            };
            let required = node.required_inputs.first();
            let expected_ordering = derive_ordering(fragment, node.id, &[], order_by);
            let expected = crate::PhysicalProperties {
                local: if matches!(phase, crate::TopNPhase::Partial) {
                    crate::partial_top_n_layout(&input.local)
                } else {
                    crate::LocalLayout::Single
                },
                distribution: if matches!(phase, crate::TopNPhase::Single | crate::TopNPhase::Final)
                {
                    Distribution::Singleton
                } else {
                    input.distribution.clone()
                },
                row_multiplicity: if matches!(
                    phase,
                    crate::TopNPhase::Single | crate::TopNPhase::Final
                ) {
                    RowMultiplicity::SingleCopy
                } else {
                    input.row_multiplicity
                },
                ordering: expected_ordering.clone().unwrap_or_default().into(),
            };
            let actual = target.actual(node, &expected);
            let distribution_valid = match phase {
                crate::TopNPhase::Single | crate::TopNPhase::Final => {
                    required.is_some_and(|required| {
                        required.distribution == Distribution::Singleton
                            && required.ordering.is_empty()
                    }) && input.distribution == Distribution::Singleton
                        && actual.distribution == Distribution::Singleton
                }
                crate::TopNPhase::Partial => {
                    required.is_some_and(|required| {
                        required.distribution == input.distribution && required.ordering.is_empty()
                    }) && actual.distribution == input.distribution
                }
            };
            let multiplicity_valid = match phase {
                crate::TopNPhase::Single | crate::TopNPhase::Final => {
                    required.is_some_and(|required| {
                        required.row_multiplicity == RowMultiplicity::SingleCopy
                    }) && input.row_multiplicity == RowMultiplicity::SingleCopy
                        && actual.row_multiplicity == RowMultiplicity::SingleCopy
                }
                crate::TopNPhase::Partial => {
                    required
                        .is_some_and(|required| required.row_multiplicity == input.row_multiplicity)
                        && actual.row_multiplicity == input.row_multiplicity
                }
            };
            if !distribution_valid || !multiplicity_valid || actual.local != expected.local {
                errors.push(ValidationError::new(
                    path,
                    "TopN phase lacks its exact distribution contract",
                ));
            }
            if expected_ordering.as_deref() != Some(actual.ordering.as_ref()) {
                errors.push(ValidationError::new(
                    path,
                    "TopN output ordering differs from its exact order keys",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::LocalExchange(exchange) => {
            let Some(input) = node
                .inputs
                .first()
                .and_then(|id| children.get(fragment, id))
            else {
                return Ok(None);
            };
            let expected = exchange.output_properties(input);
            if target.actual(node, &expected) != &expected
                || input.row_multiplicity != RowMultiplicity::SingleCopy
                || matches!(exchange, crate::LocalExchange::MergeLanes { keys, .. }
                    if *keys != input.ordering)
            {
                errors.push(ValidationError::new(
                    path,
                    "local exchange requires one copy and its declared routing",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::RowNumber(number) => {
            let Some(input) = node
                .inputs
                .first()
                .and_then(|id| children.get(fragment, id))
            else {
                return Ok(None);
            };
            let keys = direct_order_values(fragment, node.id, &number.window.partition_by);
            if input.row_multiplicity != RowMultiplicity::SingleCopy
                || !keys.is_some_and(|keys| {
                    distribution_colocates_by(&input.distribution, &keys)
                        && locally_colocated(fragment, input, &keys)
                })
                || target.actual(node, input) != input
            {
                errors.push(ValidationError::new(
                    path,
                    "RowNumber must preserve its colocated input",
                ));
            }
            return Ok(Some(input.clone()));
        }
        NodeKind::Window(spec) => {
            return Ok(validate_window_properties_from(
                fragment, node, children, target, spec, path, errors,
            ));
        }
        NodeKind::RowPattern(spec) => {
            return Ok(validate_row_pattern_properties_from(
                fragment, node, children, target, spec, path, errors,
            ));
        }
        NodeKind::AssertOneRow(spec) => {
            return Ok(validate_assertion_properties_from(
                fragment, node, children, target, spec, path, errors,
            ));
        }
        NodeKind::TableFunction {
            function,
            arguments,
            outputs,
            ..
        } => {
            return validate_table_function_properties_from(
                fragment,
                node,
                children,
                target,
                (function, arguments, outputs),
                path,
                errors,
                source,
            );
        }
        NodeKind::ExchangeSource { .. } => {
            return Ok(exchange_anchor.map(super::cuts::inbound_cut_output_properties));
        }
        NodeKind::SystemRelation { .. } => {
            let expected = crate::PhysicalProperties {
                local: crate::LocalLayout::Single,
                distribution: Distribution::Singleton,
                ordering: Box::default(),
                row_multiplicity: RowMultiplicity::SingleCopy,
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "system relation requires single-copy singleton placement",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::Values { .. } => {
            let NodeKind::Values { rows } = &node.kind else {
                unreachable!();
            };
            let expected = node.output_properties.clone();
            let actual = target.actual(node, &expected);
            let valid = !matches!(actual.local, crate::LocalLayout::Hash(_))
                && actual.ordering.is_empty()
                && match (&actual.distribution, rows.is_empty()) {
                    (Distribution::Unconstrained, true) | (Distribution::Singleton, _) => {
                        actual.row_multiplicity == RowMultiplicity::SingleCopy
                    }
                    (Distribution::Broadcast, _) => {
                        actual.row_multiplicity == RowMultiplicity::Replicated
                            && source.expressions_safe(
                                fragment,
                                node.id,
                                rows.iter().flat_map(|row| row.iter().copied()),
                                false,
                            )?
                    }
                    (
                        Distribution::Unconstrained
                        | Distribution::RoundRobin
                        | Distribution::Hash { .. }
                        | Distribution::ConditionalKey { .. }
                        | Distribution::BucketShuffle { .. },
                        _,
                    ) => false,
                };
            if !valid {
                errors.push(ValidationError::new(
                    path,
                    "VALUES distribution and row multiplicity lack an exact placement proof",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::Aggregate {
            group_by, grouping, ..
        } => {
            let input = node
                .inputs
                .first()
                .and_then(|input| children.get(fragment, input));
            let output_values = node.output.columns.iter().copied().collect::<BTreeSet<_>>();
            let distribution = input
                .map(|input| match &input.distribution {
                    Distribution::Singleton => Distribution::Singleton,
                    Distribution::Hash { scheme, .. }
                        if scheme.definition.algorithm == novarocks_scalar_types::PartitionHashAlgorithm::VariantGroupingV1 =>
                    {
                        Distribution::Unconstrained
                    }
                    Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. }
                        if keys.iter().all(|key| output_values.contains(key)) =>
                    {
                        input.distribution.clone()
                    }
                    Distribution::ConditionalKey { applies, keys, .. }
                        if output_values.contains(applies)
                            && keys.iter().all(|key| output_values.contains(key)) =>
                    {
                        input.distribution.clone()
                    }
                    Distribution::Unconstrained
                    | Distribution::RoundRobin
                    | Distribution::Broadcast
                    | Distribution::Hash { .. }
                    | Distribution::ConditionalKey { .. }
                    | Distribution::BucketShuffle { .. } => Distribution::Unconstrained,
                })
                .unwrap_or(Distribution::Unconstrained);
            if *grouping == crate::AggregateGrouping::Complete {
                let required = node.required_inputs.first();
                let grouping_values = group_by
                    .iter()
                    .map(|(expression, _)| crate::expression_value(fragment, node.id, *expression))
                    .collect::<Option<Vec<_>>>();
                let colocated = input.is_some_and(|input| {
                    required.is_some_and(|required| required.distribution == input.distribution)
                        && if group_by.is_empty() {
                            input.distribution == Distribution::Singleton
                        } else {
                            grouping_values.as_deref().is_some_and(|keys| {
                                grouping_distribution_colocates(fragment, &input.distribution, keys)
                            })
                        }
                });
                if !colocated {
                    errors.push(ValidationError::new(
                        path,
                        "aggregate finalization lacks complete group co-location",
                    ));
                }
            }
            let single_copy = input
                .is_some_and(|input| input.row_multiplicity == RowMultiplicity::SingleCopy)
                && node.required_inputs.first().is_some_and(|required| {
                    required.row_multiplicity == RowMultiplicity::SingleCopy
                });
            let expected = crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            };
            if !single_copy || target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "aggregate output properties differ from its proven input distribution",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::HashJoin {
            kind,
            condition,
            build_side,
            distribution,
            ..
        } => {
            let keys = condition.keys();
            let residual = condition.residual();
            let inputs = node
                .inputs
                .iter()
                .filter_map(|input| children.get(fragment, input))
                .collect::<Vec<_>>();
            if inputs.len() != 2 {
                return Ok(None);
            }
            let mut output_distribution = match (kind, distribution, build_side) {
                (_, crate::JoinDistribution::Singleton, _) => Distribution::Singleton,
                (crate::JoinKind::Inner, _, crate::JoinSide::Left) => {
                    inputs[1].distribution.clone()
                }
                (
                    crate::JoinKind::Inner
                    | crate::JoinKind::LeftOuter
                    | crate::JoinKind::LeftSemi
                    | crate::JoinKind::LeftAnti
                    | crate::JoinKind::LeftMark
                    | crate::JoinKind::NullAwareLeftAnti,
                    _,
                    _,
                ) => inputs[0].distribution.clone(),
                (
                    crate::JoinKind::RightOuter
                    | crate::JoinKind::RightSemi
                    | crate::JoinKind::RightAnti,
                    _,
                    _,
                ) => inputs[1].distribution.clone(),
                (crate::JoinKind::FullOuter | crate::JoinKind::Cross, _, _) => {
                    Distribution::Unconstrained
                }
            };
            let Some(checked) =
                crate::checked_join_output_distribution(fragment, node, output_distribution)
            else {
                errors.push(ValidationError::new(
                    path,
                    "hash join output key replacement is not justified by the bound comparisons",
                ));
                return Ok(None);
            };
            output_distribution = checked;
            if output_distribution == Distribution::Broadcast
                && (inputs
                    .iter()
                    .any(|input| input.distribution != Distribution::Broadcast)
                    || !source.expressions_safe(
                        fragment,
                        node.id,
                        keys.iter()
                            .chain(condition.scope_keys().into_iter().flatten())
                            .flat_map(|key| [key.left, key.right])
                            .chain(residual.iter().copied()),
                        true,
                    )?)
            {
                output_distribution = Distribution::Unconstrained;
            }
            let expected = crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution: output_distribution,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "hash join output properties differ from its preserved partition side",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::NestLoopJoin {
            kind,
            distribution,
            predicate,
            ..
        } => {
            let Some(distribution) = nest_loop_join_output_distribution(
                fragment,
                node,
                children,
                *kind,
                *distribution,
                *predicate,
                source,
            )?
            else {
                return Ok(None);
            };
            let expected = crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "nested-loop join output properties differ from its execution placement",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::SetOp { kind, .. } => {
            let Some(distribution) =
                set_operation_output_distribution_from(fragment, node, *kind, children)
            else {
                return Ok(None);
            };
            let expected = crate::PhysicalProperties {
                local: if *kind == crate::SetOperationKind::UnionAll {
                    crate::LocalLayout::Single
                } else {
                    crate::LocalLayout::Unknown
                },
                distribution,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "set operation output properties differ from its equality co-location proof",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::Repeat { .. } => {
            let Some(input) = node
                .inputs
                .first()
                .and_then(|input| children.get(fragment, input))
            else {
                return Ok(None);
            };
            let Some(input_node) = node.inputs.first().and_then(|id| fragment.nodes().get(id))
            else {
                return Ok(None);
            };
            let value_mapping = input_node
                .output
                .columns
                .iter()
                .copied()
                .filter(|value| node.output.columns.contains(value))
                .map(|value| (value, value))
                .collect::<BTreeMap<_, _>>();
            let mut expected = crate::remap_properties_through_values(input, &value_mapping);
            expected.ordering = Box::default();
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "row-expanding operator output properties differ from its exact passthrough mapping",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::WriteLayoutKey { .. } | NodeKind::PersistentGroupingHash { .. } => {
            let Some(child) = node
                .inputs
                .first()
                .and_then(|id| children.get(fragment, id))
            else {
                return Ok(None);
            };
            if target.actual(node, child) != child {
                errors.push(ValidationError::new(
                    path,
                    "appending a partition key must preserve child row properties",
                ));
            }
            return Ok(Some(child.clone()));
        }
        NodeKind::PositionShard(spec) => {
            let Some(first) = node
                .inputs
                .first()
                .and_then(|id| children.get(fragment, id))
            else {
                return Ok(None);
            };
            let Distribution::Hash { scheme, .. } = &first.distribution else {
                errors.push(ValidationError::new(
                    path,
                    "position contributions require file hash distribution",
                ));
                return Ok(None);
            };
            for (id, input) in node.inputs.iter().zip(&spec.inputs) {
                let expected = crate::PhysicalProperties {
                    local: crate::LocalLayout::Unknown,
                    distribution: Distribution::Hash {
                        keys: Box::new([input.file]),
                        scheme: scheme.clone(),
                    },
                    row_multiplicity: RowMultiplicity::SingleCopy,
                    ordering: Box::default(),
                };
                if children.get(fragment, id) != Some(&expected) {
                    errors.push(ValidationError::new(
                        path,
                        "position contributions must use one shared file hash partition space",
                    ));
                }
            }
            let expected = crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution: Distribution::Hash {
                    keys: Box::new([spec.output.file]),
                    scheme: scheme.clone(),
                },
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "position shard output must preserve file hash ownership",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::ChangeEventExpand { .. } => {
            let Some(input) = node
                .inputs
                .first()
                .and_then(|input| children.get(fragment, input))
            else {
                return Ok(None);
            };
            let expected = crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution: Distribution::Unconstrained,
                row_multiplicity: input.row_multiplicity,
                ordering: Box::default(),
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "change-event expansion must declare unconstrained output properties",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::ContentApply(spec) => {
            let [weighted, target_input] = node.inputs.as_ref() else {
                return Ok(None);
            };
            let (Some(weighted), Some(target_input)) = (
                children.get(fragment, weighted),
                children.get(fragment, target_input),
            ) else {
                return Ok(None);
            };
            if !super::content_apply::routes_agree(spec, weighted, target_input) {
                errors.push(ValidationError::new(
                    path,
                    "content application requires one shared exchange hash partition space",
                ));
            }
            Some(empty)
        }
        NodeKind::GenerateSeries { .. } => {
            let expected = crate::PhysicalProperties {
                local: crate::LocalLayout::Single,
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            };
            if target.actual(node, &expected) != &expected {
                errors.push(ValidationError::new(
                    path,
                    "generate-series requires singleton placement with single-copy row ownership",
                ));
            }
            return Ok(Some(expected));
        }
        NodeKind::TableWriter { .. } => Some(empty),
        NodeKind::TableFinish(_) => {
            let finish = crate::PhysicalProperties {
                local: crate::LocalLayout::Unknown,
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            };
            if target.actual(node, &finish) != &finish {
                errors.push(ValidationError::new(
                    path,
                    "table finish output requires singleton placement with single-copy ownership",
                ));
            }
            return Ok(Some(finish));
        }
    };
    if expected
        .as_ref()
        .is_some_and(|expected| target.actual(node, expected) != expected)
    {
        errors.push(ValidationError::new(
            path,
            "node output properties are not proven by its operator semantics",
        ));
    }
    Ok(expected)
}

/// Exact sealed occurrence claims, never legacy provenance. Static closure
/// remains an independent prerequisite for closed inline expressions.
pub(crate) fn node_expressions_are_replica_deterministic(
    fragment: &Fragment,
    node: NodeId,
    expressions: impl IntoIterator<Item = RootOrdinal>,
    allow_values: bool,
) -> Result<bool, FrozenCallError> {
    let Some(definition) = fragment.nodes().get(&node) else {
        return Err(FrozenCallError::InvalidSite);
    };
    if !allow_values {
        let mut expressions = expressions.into_iter().peekable();
        if expressions.peek().is_some() {
            let Some(unit) = &definition.expressions else {
                return Ok(false);
            };
            if !crate::expression::expressions_have_closed_value_scope(unit, expressions) {
                return Ok(false);
            }
        }
    }
    if let Some(unit) = &definition.expressions {
        for claim in unit.claims().values() {
            if !crate::frozen_calls::replica::call_is_replica_equivalent(
                crate::FunctionKind::Scalar,
                &claim.effects,
            ) {
                return Ok(false);
            }
        }
    }
    for (site, call) in fragment.calls().entries() {
        if site.node() == node {
            let binding = fragment
                .calls()
                .binding(fragment, *site)
                .ok_or(FrozenCallError::InvalidSite)?;
            if !crate::frozen_calls::replica::call_is_replica_equivalent(
                binding.kind(),
                &call.effects,
            ) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(crate) fn direct_order_values(
    fragment: &Fragment,
    node: NodeId,
    ordering: &[crate::SortExpr],
) -> Option<Vec<ValueId>> {
    ordering
        .iter()
        .map(|item| crate::expression_value(fragment, node, item.expr))
        .collect()
}

pub(crate) fn derive_ordering(
    fragment: &Fragment,
    node: NodeId,
    partition_by: &[crate::SortExpr],
    order_by: &[crate::SortExpr],
) -> Option<Vec<crate::OrderingKey>> {
    crate::ordering_keys(fragment, node, partition_by, order_by)
}

fn supports_grouping_hash_identity(
    fragment: &Fragment,
    keys: &[ValueId],
    scheme: &crate::HashPartitionScheme,
) -> bool {
    use novarocks_scalar_types::PartitionHashAlgorithm;
    let expected = PartitionHashAlgorithm::for_grouping_keys(
        keys.iter()
            .filter_map(|key| fragment.values().get(key).map(|value| value.ty.data_type())),
    );
    !scheme.definition.algorithm.is_variant()
        && (expected != PartitionHashAlgorithm::ExchangeV2
            || scheme.definition.algorithm == PartitionHashAlgorithm::ExchangeV2)
}

fn grouping_distribution_colocates(
    fragment: &Fragment,
    distribution: &Distribution,
    grouping: &[ValueId],
) -> bool {
    use novarocks_scalar_types::PartitionHashAlgorithm;
    let algorithm = |keys: &[ValueId]| {
        PartitionHashAlgorithm::for_grouping_value_types(
            keys.iter()
                .filter_map(|key| fragment.values().get(key).map(|value| &value.ty)),
        )
    };
    match (distribution, algorithm(grouping)) {
        (Distribution::Singleton, _) => true,
        (Distribution::Hash { keys, scheme }, PartitionHashAlgorithm::VariantGroupingV1) => {
            keys.as_ref() == grouping
                && scheme.definition.algorithm == PartitionHashAlgorithm::VariantGroupingV1
        }
        (_, PartitionHashAlgorithm::VariantGroupingV1) => false,
        (Distribution::Hash { keys, scheme }, _) => {
            (algorithm(keys) != PartitionHashAlgorithm::ExchangeV2
                || scheme.definition.algorithm == PartitionHashAlgorithm::ExchangeV2)
                && distribution_colocates_by(distribution, grouping)
        }
        _ => distribution_colocates_by(distribution, grouping),
    }
}

pub(crate) fn distribution_colocates_by(distribution: &Distribution, keys: &[ValueId]) -> bool {
    let key_index = ValuePortIndex::new(keys);
    match distribution {
        Distribution::Singleton => true,
        Distribution::Hash { scheme, .. }
            if scheme.definition.algorithm
                == novarocks_scalar_types::PartitionHashAlgorithm::VariantGroupingV1 =>
        {
            false
        }
        Distribution::Hash {
            keys: distribution_keys,
            ..
        }
        | Distribution::BucketShuffle {
            keys: distribution_keys,
            ..
        } => distribution_keys.iter().all(|key| key_index.contains(key)),
        Distribution::Unconstrained
        | Distribution::RoundRobin
        | Distribution::Broadcast
        | Distribution::ConditionalKey { .. } => false,
    }
}

fn locally_colocated(
    fragment: &Fragment,
    input: &crate::PhysicalProperties,
    partition: &[ValueId],
) -> bool {
    match &input.local {
        crate::LocalLayout::Single => true,
        crate::LocalLayout::Hash(keys) => {
            fragment.dop_domain().min > 1
                && !keys.is_empty()
                && keys.iter().all(|key| partition.contains(key))
        }
        crate::LocalLayout::Unknown => fragment.dop_domain().max == 1,
    }
}

fn validate_window_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    target: PropertyOutputTarget,
    spec: &crate::WindowSpec,
    path: &str,
    errors: &mut ValidationContext,
) -> Option<crate::PhysicalProperties> {
    let input = node
        .inputs
        .first()
        .and_then(|input| children.get(fragment, input))?;
    let required = node.required_inputs.first()?;
    let expected_ordering = derive_ordering(fragment, node.id, &spec.partition_by, &spec.order_by);
    let partition_values = direct_order_values(fragment, node.id, &spec.partition_by);
    let expected = input.clone();
    let actual = target.actual(node, &expected);
    let distribution_valid = if spec.partition_by.is_empty() {
        locally_colocated(fragment, input, &[])
            && required.distribution == Distribution::Singleton
            && input.distribution == Distribution::Singleton
            && actual.distribution == Distribution::Singleton
    } else {
        properties_satisfy(input, required)
            && input.distribution == actual.distribution
            && partition_values.is_some_and(|keys| {
                distribution_colocates_by(&input.distribution, &keys)
                    && locally_colocated(fragment, input, &keys)
            })
    };
    let single_copy = required.row_multiplicity == RowMultiplicity::SingleCopy
        && input.row_multiplicity == RowMultiplicity::SingleCopy
        && actual.row_multiplicity == RowMultiplicity::SingleCopy;
    if !distribution_valid || !single_copy {
        errors.push(ValidationError::new(
            path,
            "window partition lacks its exact input and output distribution contract",
        ));
    }
    let n = spec.partition_by.len();
    if !expected_ordering.as_deref().is_some_and(|expected| {
        partitions_are_ordered(
            &required.ordering,
            expected[..n].iter().map(|key| key.value),
            &expected[n..],
        ) && properties_satisfy(input, required)
    }) || *input != *actual
    {
        errors.push(ValidationError::new(
            path,
            "window child and output properties differ from its exact partition ordering",
        ));
    }
    Some(expected)
}

/// Only equality matters for partition boundaries. Each SQL occurrence
/// must be present, including repeated keys. Peers still use exactly O.
fn partitions_are_ordered(
    ordering: &[crate::OrderingKey],
    partition: impl Iterator<Item = ValueId>,
    order: &[crate::OrderingKey],
) -> bool {
    let mut remaining = partition.collect::<Vec<_>>();
    let Some((prefix, suffix)) = ordering.split_at_checked(remaining.len()) else {
        return false;
    };
    for key in prefix {
        let Some(pos) = remaining.iter().position(|value| *value == key.value) else {
            return false;
        };
        remaining.swap_remove(pos);
    }
    suffix.starts_with(order)
}

/// The rows of one partition meet at one operator in their declared order.
/// Matches keep that placement, but a row can repeat, so no order survives.
fn validate_row_pattern_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    target: PropertyOutputTarget,
    spec: &crate::RowPatternSpec,
    path: &str,
    errors: &mut ValidationContext,
) -> Option<crate::PhysicalProperties> {
    let input = node
        .inputs
        .first()
        .and_then(|input| children.get(fragment, input))?;
    let required = node.required_inputs.first()?;
    let expected = crate::PhysicalProperties {
        ordering: Box::default(),
        ..input.clone()
    };
    let colocated = if spec.partition_by.is_empty() {
        required.distribution == Distribution::Singleton
            && input.distribution == Distribution::Singleton
    } else {
        distribution_colocates_by(&input.distribution, &spec.partition_by)
    };
    if !colocated
        || !locally_colocated(fragment, input, &spec.partition_by)
        || required.row_multiplicity != RowMultiplicity::SingleCopy
        || !properties_satisfy(input, required)
        || *target.actual(node, &expected) != expected
    {
        errors.push(ValidationError::new(
            path,
            "row pattern lacks its exact input and output distribution contract",
        ));
    }
    if !partitions_are_ordered(
        &required.ordering,
        spec.partition_by.iter().copied(),
        &spec.order_by,
    ) {
        errors.push(ValidationError::new(
            path,
            "row pattern input lacks its exact partition ordering",
        ));
    }
    Some(expected)
}

fn validate_assertion_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    target: PropertyOutputTarget,
    spec: &crate::RowCountAssertionSpec,
    path: &str,
    errors: &mut ValidationContext,
) -> Option<crate::PhysicalProperties> {
    let input = node
        .inputs
        .first()
        .and_then(|input| children.get(fragment, input))?;
    let required = node.required_inputs.first()?;
    let mut expected = input.clone();
    if matches!(spec, crate::RowCountAssertionSpec::PerKeyAtMostOne { .. }) {
        expected.local = crate::LocalLayout::Unknown;
        expected.ordering = Box::default();
    }
    let actual = target.actual(node, &expected);
    let distribution_valid = match spec {
        crate::RowCountAssertionSpec::Global { .. }
        | crate::RowCountAssertionSpec::RecursionProbe { .. } => {
            required.distribution == Distribution::Singleton
                && input.distribution == Distribution::Singleton
                && actual.distribution == Distribution::Singleton
        }
        crate::RowCountAssertionSpec::PerKeyAtMostOne {
            keys,
            applicability,
            ..
        } => {
            properties_satisfy(input, required)
                && input.distribution == actual.distribution
                && assertion_keys_are_colocated(&input.distribution, keys, *applicability)
        }
    };
    let single_copy = required.row_multiplicity == RowMultiplicity::SingleCopy
        && input.row_multiplicity == RowMultiplicity::SingleCopy
        && actual.row_multiplicity == RowMultiplicity::SingleCopy;
    if !distribution_valid || !single_copy || !required.ordering.is_empty() {
        errors.push(ValidationError::new(
            path,
            "row-count assertion lacks its exact distribution contract",
        ));
    }
    if *actual != expected {
        errors.push(ValidationError::new(
            path,
            "row-count assertion output properties differ from its assertion mode",
        ));
    }
    Some(expected)
}

fn assertion_keys_are_colocated(
    distribution: &Distribution,
    keys: &[ValueId],
    applicability: crate::AssertionApplicability,
) -> bool {
    match applicability {
        crate::AssertionApplicability::AllRows => distribution_colocates_by(distribution, keys),
        crate::AssertionApplicability::WhenTrue(mask) => match distribution {
            Distribution::Singleton => true,
            Distribution::ConditionalKey {
                applies,
                keys: partition_keys,
                ..
            } => {
                *applies == mask
                    && !partition_keys.is_empty()
                    && partition_keys.iter().all(|key| keys.contains(key))
            }
            _ => false,
        },
    }
}

fn validate_table_function_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    target: PropertyOutputTarget,
    table: (
        &crate::BoundTableFunction,
        &[RootOrdinal],
        &[crate::TableFunctionOutput],
    ),
    path: &str,
    errors: &mut ValidationContext,
    source: &mut PropertyEffectSource<'_, '_, '_>,
) -> Result<Option<crate::PhysicalProperties>, FrozenCallError> {
    let Some(expected) =
        table_function_output_properties_from(fragment, node, children, table, source)?
    else {
        return Ok(None);
    };
    if target.actual(node, &expected) != &expected {
        let message = if node.inputs.is_empty() {
            "standalone table function requires singleton placement with single-copy ownership"
        } else {
            "table function output properties differ from its explicit passthrough guarantees"
        };
        errors.push(ValidationError::new(path, message));
    }
    Ok(Some(expected))
}

fn table_function_output_properties_from(
    fragment: &Fragment,
    node: &PhysicalNode,
    children: ChildProperties<'_>,
    table: (
        &crate::BoundTableFunction,
        &[RootOrdinal],
        &[crate::TableFunctionOutput],
    ),
    source: &mut PropertyEffectSource<'_, '_, '_>,
) -> Result<Option<crate::PhysicalProperties>, FrozenCallError> {
    let (function, arguments, outputs) = table;
    let Some(input) = node
        .inputs
        .first()
        .and_then(|input| children.get(fragment, input))
    else {
        if matches!(children, ChildProperties::Candidates(_)) && !node.inputs.is_empty() {
            return Ok(None);
        }
        return Ok(Some(crate::PhysicalProperties {
            local: crate::LocalLayout::Unknown,
            distribution: Distribution::Singleton,
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::default(),
        }));
    };
    let passthrough = outputs
        .iter()
        .filter_map(|output| match output {
            crate::TableFunctionOutput::PassThrough(value) => Some(*value),
            crate::TableFunctionOutput::FunctionResult { .. }
            | crate::TableFunctionOutput::Ordinality(_) => None,
        })
        .collect::<BTreeSet<_>>();
    let distribution = match &input.distribution {
        Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. }
            if keys.iter().all(|key| passthrough.contains(key)) =>
        {
            input.distribution.clone()
        }
        Distribution::ConditionalKey { applies, keys, .. }
            if passthrough.contains(applies)
                && keys.iter().all(|key| passthrough.contains(key)) =>
        {
            input.distribution.clone()
        }
        Distribution::Hash { .. }
        | Distribution::ConditionalKey { .. }
        | Distribution::BucketShuffle { .. } => Distribution::Unconstrained,
        Distribution::Broadcast
            if !source.table_safe(fragment, node.id, function, arguments)? =>
        {
            Distribution::Unconstrained
        }
        distribution => distribution.clone(),
    };
    let ordering_len = input
        .ordering
        .iter()
        .take_while(|key| passthrough.contains(&key.value))
        .count();
    let ordering = Box::from(&input.ordering[..ordering_len]);
    Ok(Some(crate::PhysicalProperties {
        local: match &input.local {
            crate::LocalLayout::Hash(keys) if !keys.iter().all(|key| passthrough.contains(key)) => {
                crate::LocalLayout::Unknown
            }
            layout => layout.clone(),
        },
        distribution,
        row_multiplicity: input.row_multiplicity,
        ordering,
    }))
}

pub(crate) fn validate_property_keys_on_port(
    fragment: &Fragment,
    properties: &crate::PhysicalProperties,
    port_values: &ValuePortIndex,
    path: &str,
    errors: &mut ValidationContext,
) {
    if properties.distribution == Distribution::Broadcast
        && properties.row_multiplicity != RowMultiplicity::Replicated
    {
        errors.push(ValidationError::new(
            path,
            "broadcast physical properties require replicated row multiplicity",
        ));
    }
    let mut keys = properties
        .ordering
        .iter()
        .map(|key| key.value)
        .collect::<Vec<_>>();
    if matches!(&properties.local, crate::LocalLayout::Hash(keys) if keys.is_empty()) {
        errors.push(ValidationError::new(path, "local hash has no keys"));
    }
    keys.extend_from_slice(properties.local.keys());
    keys.extend(properties.distribution.value_references());
    for key in keys {
        require_value(fragment, key, path, errors);
        if !port_values.contains(&key) {
            errors.push(ValidationError::new(
                path,
                format!(
                    "physical property key {} is absent from the port",
                    key.get()
                ),
            ));
        }
    }
}

#[cfg(test)]
mod tests;
