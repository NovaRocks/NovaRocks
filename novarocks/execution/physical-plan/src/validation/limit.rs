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

// Design: ADR-0293 (docs/adr/ADR-0293-partial-limits-pair-with-exclusive-demand-driven-gathers.md)

use std::collections::{BTreeMap, BTreeSet};

use super::{ValidationContext, ValidationError};
use crate::{
    DeliveryRequirement, Distribution, EdgeKind, EdgePartitioning, ExchangeInputOrder,
    ExchangePayloadContract, Fragment, FragmentCuts, FragmentOutputPort, FragmentSink, LimitPhase,
    NodeKind, PhysicalNode, RowMultiplicity,
};

fn is_gather(
    kind: EdgeKind,
    source_port: FragmentOutputPort,
    partitioning: &EdgePartitioning,
) -> bool {
    kind == EdgeKind::Stream
        && source_port == FragmentOutputPort::Root
        && partitioning.source == Distribution::Singleton
        && partitioning.destination == Distribution::Singleton
        && partitioning.source_multiplicity == RowMultiplicity::SingleCopy
        && partitioning.destination_multiplicity == RowMultiplicity::SingleCopy
        && partitioning.routing_only.is_empty()
}

/// The one ordered stream of this instance must come from operators that
/// absorbed all of their input. A merge of lanes reads and writes at once, so
/// the blocking operator is the one below it.
fn blocking_producer(fragment: &Fragment, keys: &[crate::OrderingKey]) -> bool {
    use crate::wait_graph::{InputConsumption, input_consumption};
    let mut id = fragment.root();
    if !fragment.nodes().get(&id).is_some_and(|root| {
        root.output_properties.order_scope() == Some(crate::OrderScope::InstanceStream)
    }) {
        return false;
    }
    // A malformed fragment may contain a cycle before graph validation.
    for _ in 0..fragment.nodes().len() {
        let Some(node) = fragment.nodes().get(&id) else {
            return false;
        };
        if node.output_properties.ordering.as_ref() != keys {
            return false;
        }
        match (&node.kind, node.inputs.as_ref()) {
            (
                NodeKind::Project { .. }
                | NodeKind::LocalExchange(crate::LocalExchange::MergeLanes { .. }),
                [input],
            ) => id = *input,
            (
                NodeKind::Sort { .. }
                | NodeKind::TopN {
                    phase: crate::TopNPhase::Partial,
                    reduction: crate::TopNReduction::Rows,
                    offset: 0,
                    ..
                },
                [_],
            ) => return input_consumption(&node.kind, 0) == InputConsumption::DrainedBeforeOutput,
            _ => return false,
        }
    }
    false
}

pub(super) fn valid_merge_output(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    cut: &crate::OutboundFragmentCut,
) -> bool {
    cuts.outbound.len() == 1
        && matches!(fragment.sink(), FragmentSink::Stream { edge } if *edge == cut.edge)
        && is_gather(cut.kind, cut.source_port, &cut.partitioning)
        && blocking_producer(fragment, &cut.merge_keys)
        && covers_keys(
            &cut.merge_keys,
            cut.projection.iter().map(|column| column.value),
        )
}

pub(super) fn valid_merge_input(fragment: &Fragment, cut: &crate::InboundFragmentCut) -> bool {
    fragment.stage_placement() == &crate::StagePlacementPolicy::Singleton
        && is_gather(cut.kind, cut.source_port, &cut.partitioning)
        && covers_keys(
            &cut.merge_keys,
            cut.imports.iter().map(|import| import.destination),
        )
        && cut.merge_keys.iter().all(|key| {
            fragment.values().get(&key.value).is_some_and(|value| {
                crate::OrderedComparisonAlgorithm::ScalarOrderV1.supports_value_type(&value.ty)
            })
        })
}

fn covers_keys(keys: &[crate::OrderingKey], columns: impl Iterator<Item = crate::ValueId>) -> bool {
    let mut missing = keys.iter().map(|key| key.value).collect::<BTreeSet<_>>();
    for column in columns {
        missing.remove(&column);
        if missing.is_empty() {
            return true;
        }
    }
    false
}

pub(super) fn validate_limit_cuts(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    errors: &mut ValidationContext,
) {
    let mut final_inputs = BTreeMap::new();
    for node in fragment.nodes().values() {
        let NodeKind::Limit { phase, .. } = node.kind else {
            continue;
        };
        match phase {
            LimitPhase::Single => {}
            LimitPhase::Partial { .. } => {
                let valid = fragment.root() == node.id
                    && matches!(cuts.outbound.as_ref(), [cut]
                        if matches!(fragment.sink(), FragmentSink::Stream { edge } if *edge == cut.edge)
                        && cut.order == ExchangeInputOrder::Unordered
                        && matches!(cut.payload, ExchangePayloadContract::Relational)
                        && cut.delivery == DeliveryRequirement::DemandDriven
                && is_gather(cut.kind, cut.source_port, &cut.partitioning));
                if !valid {
                    errors.push(ValidationError::new(
                        format!("fragments[{}].nodes[{}]", fragment.id().get(), node.id.get()),
                        "partial limit must be the root of one demand-driven ordinary gather stream",
                    ));
                }
            }
            LimitPhase::Final { .. } | LimitPhase::OrderedFinal => {
                if let [input] = node.inputs.as_ref()
                    && let Some(PhysicalNode {
                        kind: NodeKind::ExchangeSource { edge, .. },
                        ..
                    }) = fragment.nodes().get(input)
                {
                    final_inputs.insert(
                        (*input, *edge),
                        (node.id, 0usize, false, phase == LimitPhase::OrderedFinal),
                    );
                } else {
                    errors.push(ValidationError::new(
                        format!(
                            "fragments[{}].nodes[{}]",
                            fragment.id().get(),
                            node.id.get()
                        ),
                        "final limit must directly consume its gather exchange source",
                    ));
                }
            }
        }
        if errors.is_saturated() {
            return;
        }
    }
    if final_inputs.is_empty() {
        return;
    }
    for cut in &cuts.inbound {
        if let Some((_, _, valid, ordered)) =
            final_inputs.get_mut(&(cut.destination_node, cut.edge))
        {
            let expected = if *ordered {
                ExchangeInputOrder::MergeSorted
            } else {
                ExchangeInputOrder::Unordered
            };
            *valid = cut.order == expected
                && matches!(cut.payload, ExchangePayloadContract::Relational)
                && cut.delivery == DeliveryRequirement::DemandDriven
                && is_gather(cut.kind, cut.source_port, &cut.partitioning);
        }
    }
    for input in fragment.nodes().values().flat_map(|node| &node.inputs) {
        if let Some(PhysicalNode {
            kind: NodeKind::ExchangeSource { edge, .. },
            ..
        }) = fragment.nodes().get(input)
            && let Some((_, consumers, _, _)) = final_inputs.get_mut(&(*input, *edge))
        {
            *consumers += 1;
        }
    }
    for (node, consumers, valid_cut, ordered) in final_inputs.into_values() {
        if consumers != 1 || !valid_cut {
            errors.push(ValidationError::new(
                format!("fragments[{}].nodes[{}]", fragment.id().get(), node.get()),
                if ordered { "ordered final limit requires exclusive consumption of a demand-driven merging exchange" }
                else { "final limit requires exclusive consumption of a demand-driven ordinary gather source" },
            ));
            if errors.is_saturated() {
                return;
            }
        }
    }
}
