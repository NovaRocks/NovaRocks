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

//! Exact content roles and the independent deletion summary of ContentApply.

use super::{
    FragmentValidationIndexes, RuntimeFilterIndexes, ValidationContext, ValidationError,
    node_has_exact_parent, value_bindings_match_ignoring_root_nullability,
};
use crate::{
    ContentApplySpec, Distribution, EdgeId, EdgeKind, Fragment, FragmentOutputPort, FragmentSink,
    InboundFragmentCut, NodeId, NodeKind, OutboundFragmentCut, PhysicalNode, PhysicalPlan,
    PhysicalProperties, RowMultiplicity, RuntimeFilter, RuntimeFilterEndpoint,
    RuntimeFilterProducerTarget, SummaryAuthor, SummaryKind, ValueId, ValueOrigin,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError, PartitionHashAlgorithm};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn validate_content_apply(
    fragment: &Fragment,
    node: &PhysicalNode,
    spec: &ContentApplySpec,
    indexes: &FragmentValidationIndexes,
    path: &str,
    errors: &mut ValidationContext,
) {
    let [weighted, target] = node.inputs.as_ref() else {
        return;
    };
    let (Some(weighted), Some(target)) = (indexes.output(*weighted), indexes.output(*target))
    else {
        return;
    };
    let width = spec.weighted_content.len();
    let data = node.data_output_columns();
    let binding = |id: ValueId| fragment.values().get(&id).map(|definition| &definition.ty);
    if width == 0
        || width != spec.target_content.len()
        || data.len() != width.saturating_add(5)
        || !spec
            .weighted_content
            .iter()
            .zip(spec.target_content.iter())
            .zip(data)
            .all(|((&weighted_key, &target_key), &output)| {
                weighted.contains(&weighted_key)
                    && target.contains(&target_key)
                    && matches!(
                        (binding(weighted_key), binding(target_key), binding(output)),
                        (Some(left), Some(right), Some(out)) if left == right && left == out && crate::supports_result_content_key(left.data_type())
                    )
            })
    {
        errors.push(ValidationError::new(
            path,
            "content application requires corresponding input and output content declarations",
        ));
    }
    let is_weight =
        |id| binding(id).is_some_and(|ty| ty == &crate::ValueType::new(DataType::Int8, false));
    if !weighted.contains(&spec.weight)
        || !is_weight(spec.weight)
        || !data.last().copied().is_some_and(is_weight)
    {
        errors.push(ValidationError::new(
            path,
            "content application requires non-null Int8 input weight and output effect",
        ));
    }
    let identities = spec.target.columns();
    let valid_identity = identities.iter().enumerate().all(|(index, &value)| {
        target.contains(&value)
            && binding(value).is_some_and(|ty| {
                !ty.nullable()
                    && matches!(
                        (index, ty.data_type()),
                        (0, DataType::Utf8)
                            | (1, DataType::Int64)
                            | (2, DataType::Int32)
                            | (3, DataType::Struct(_))
                    )
                    && data
                        .get(width.saturating_add(index))
                        .and_then(|&output| binding(output))
                        .is_some_and(|output| {
                            output.nullable()
                                && value_bindings_match_ignoring_root_nullability(ty, output)
                        })
            })
    });
    if !valid_identity
        || data.iter().enumerate().any(|(ordinal, value)| {
            !fragment.values().get(value).is_some_and(|definition| {
                matches!(
                    definition.origin,
                    ValueOrigin::NodeOutput { node: owner, output_ordinal }
                    if owner == node.id && output_ordinal as usize == ordinal
                )
            })
        })
    {
        errors.push(ValidationError::new(
            path,
            "content application requires exact live positions and its own ordered data outputs",
        ));
    }
    let route_type = PartitionHashAlgorithm::ExchangeV1;
    if spec.route_keys.is_empty()
        || spec.route_keys.iter().collect::<BTreeSet<_>>().len() != spec.route_keys.len()
        || !spec.route_keys.iter().all(|&ordinal| {
            spec.weighted_content
                .get(ordinal as usize)
                .and_then(|&value| binding(value))
                .is_some_and(|ty| route_type.supports_partition_value_type(ty))
        })
    {
        errors.push(ValidationError::new(
            path,
            "content application requires distinct exchange hash content ordinals",
        ));
    }
    let summary = fragment.summaries().iter().find(|summary| {
        summary.kind() == SummaryKind::DeleteVerification
            && summary.author == SummaryAuthor::Node(node.id)
    });
    let has_write_counts = fragment.summaries().iter().any(|summary| {
        summary.kind() == SummaryKind::WriteCounts && summary.author == SummaryAuthor::RouterSink
    });
    let mode_matches = if spec.verify_only {
        fragment.root() == node.id
            && matches!(fragment.sink(), FragmentSink::Noop)
            && !has_write_counts
    } else {
        fragment.root() != node.id
            && matches!(fragment.sink(), FragmentSink::Router { .. })
            && has_write_counts
    };
    if !mode_matches
        || !summary.is_some_and(|summary| {
            node.output.columns.get(data.len()..) == Some(summary.columns.values())
        })
    {
        errors.push(ValidationError::new(
            path,
            "content application mode requires its exact data sink and ordered deletion verification",
        ));
    }
}

/// Check the two original child placements, including their shared partition
/// count parameter. Shape alone cannot identify a common owner.
pub(super) fn routes_agree(
    spec: &ContentApplySpec,
    weighted: &PhysicalProperties,
    target: &PhysicalProperties,
) -> bool {
    let (
        Distribution::Hash {
            keys: weighted_keys,
            scheme: weighted_scheme,
        },
        Distribution::Hash {
            keys: target_keys,
            scheme: target_scheme,
        },
    ) = (&weighted.distribution, &target.distribution)
    else {
        return false;
    };
    weighted.row_multiplicity == RowMultiplicity::SingleCopy
        && target.row_multiplicity == RowMultiplicity::SingleCopy
        && weighted_scheme == target_scheme
        && weighted_scheme.definition.algorithm == PartitionHashAlgorithm::ExchangeV1
        && weighted_keys.len() == spec.route_keys.len()
        && target_keys.len() == spec.route_keys.len()
        && spec
            .route_keys
            .iter()
            .zip(weighted_keys.iter().zip(target_keys.iter()))
            .all(|(&ordinal, (weighted, target))| {
                spec.weighted_content.get(ordinal as usize) == Some(weighted)
                    && spec.target_content.get(ordinal as usize) == Some(target)
            })
}

/// The producer reads the weighted key. Its ordinal selects a different
/// value on the target input, wired directly to the requested scan field.
pub(super) struct ContentDemand<'a> {
    producer: &'a RuntimeFilterEndpoint,
    scan: &'a RuntimeFilterEndpoint,
    ordinal: usize,
}

impl<'a> ContentDemand<'a> {
    pub(super) fn from_filter(filter: &'a RuntimeFilter) -> Option<Self> {
        // The filter matrix rejects any other number of producers or consumers.
        let ([producer], [consumer]) = (filter.producers.as_ref(), filter.consumers.as_ref())
        else {
            return None;
        };
        let RuntimeFilterProducerTarget::ContentDemand { content_ordinal } = producer.target else {
            return None;
        };
        Some(Self {
            producer: &producer.endpoint,
            scan: &consumer.endpoint,
            ordinal: content_ordinal as usize,
        })
    }

    fn target_import(
        &self,
        fragment: &Fragment,
        indexes: &mut RuntimeFilterIndexes,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<(EdgeId, NodeId, ValueId)>, CompileControlError> {
        let Some(apply) = fragment.nodes().get(&self.producer.node) else {
            return Ok(None);
        };
        let (NodeKind::ContentApply(spec), [_, target], [source]) = (
            &apply.kind,
            apply.inputs.as_ref(),
            self.scan.values.as_ref(),
        ) else {
            return Ok(None);
        };
        let Some(&destination) = spec.target_content.get(self.ordinal) else {
            return Ok(None);
        };
        let Some(NodeKind::ExchangeSource { edge, imports }) =
            fragment.nodes().get(target).map(|node| &node.kind)
        else {
            return Ok(None);
        };
        if imports.get(self.ordinal) != Some(&(*source, destination))
            || !node_has_exact_parent(&mut indexes.parents, fragment, *target, apply.id, work)?
        {
            return Ok(None);
        }
        Ok(Some((*edge, *target, destination)))
    }

    pub(super) fn validate_plan(
        &self,
        plan: &PhysicalPlan,
        indexes: &mut RuntimeFilterIndexes,
        path: &str,
        errors: &mut ValidationContext,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), CompileControlError> {
        let valid = if let (Some(apply), Some(scan), [source]) = (
            plan.fragments().get(&self.producer.fragment),
            plan.fragments().get(&self.scan.fragment),
            self.scan.values.as_ref(),
        ) && let Some((edge, target, destination)) =
            self.target_import(apply, indexes, work)?
            && let Some(contract) = plan.edges().get(&edge)
        {
            apply.id() != scan.id()
                && contract.kind == EdgeKind::Stream
                && contract.destination.fragment == apply.id()
                && contract.destination.node == target
                && contract.destination.receive_mapping.get(self.ordinal)
                    == Some(&(*source, destination))
                && contract.source.fragment == scan.id()
                && contract.source.port == FragmentOutputPort::Root
                && contract.source.projection.get(self.ordinal) == Some(source)
                && scan.root() == self.scan.node
                && matches!(scan.sink(), FragmentSink::Stream { edge: id } if *id == edge)
        } else {
            false
        };
        if !valid {
            errors.push(ValidationError::new(path,
                "content demand requires the matching target input ordinal directly from the root scan stream"));
        }
        Ok(())
    }

    pub(super) fn validate_local(
        &self,
        fragment: &Fragment,
        inbound: &BTreeMap<EdgeId, &InboundFragmentCut>,
        outbound: &BTreeMap<EdgeId, &OutboundFragmentCut>,
        indexes: &mut RuntimeFilterIndexes,
        path: &str,
        errors: &mut ValidationContext,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), CompileControlError> {
        if fragment.id() == self.producer.fragment {
            let valid = if let Some((edge, target, destination)) =
                self.target_import(fragment, indexes, work)?
                && let Some(cut) = inbound.get(&edge)
                && let Some(import) = cut.imports.get(self.ordinal)
            {
                cut.kind == EdgeKind::Stream
                    && cut.source_port == FragmentOutputPort::Root
                    && cut.source_fragment == self.scan.fragment
                    && cut.destination_node == target
                    && import.destination == destination
                    && self.scan.values.as_ref() == [import.source.value]
            } else {
                false
            };
            if !valid {
                errors.push(ValidationError::new(path,
                    "content demand requires the target input to import the requested scan field at its content ordinal"));
            }
        }
        if fragment.id() == self.scan.fragment {
            let valid = if let FragmentSink::Stream { edge } = fragment.sink()
                && let Some(cut) = outbound.get(edge)
                && let Some(import) = cut.destination_imports.get(self.ordinal)
            {
                cut.kind == EdgeKind::Stream
                    && cut.source_port == FragmentOutputPort::Root
                    && cut.destination_fragment == self.producer.fragment
                    && cut.projection.get(self.ordinal) == Some(&import.source)
                    && self.scan.values.as_ref() == [import.source.value]
            } else {
                false
            };
            if !valid {
                errors.push(ValidationError::new(path,
                    "content demand requires the requested scan field at the exported content ordinal"));
            }
        }
        Ok(())
    }
}
