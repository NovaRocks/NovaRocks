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

use std::collections::BTreeMap;

use super::{FragmentCutDerivation, SemanticTraceWorkBudget, ValidationContext, ValidationError};
use crate::{
    DeliveryRequirement, Distribution, EdgeKind, EdgePartitioning, ExchangePayloadContract,
    Fragment, FragmentCuts, FragmentId, FragmentOutputPort, FragmentSink, LimitPhase,
    LimitSequenceId, NodeKind, OutputRole, PhysicalNode, PhysicalPlan, RowMultiplicity,
};

fn is_limit_gather(
    kind: EdgeKind,
    source_port: FragmentOutputPort,
    delivery: DeliveryRequirement,
    partitioning: &EdgePartitioning,
) -> bool {
    kind == EdgeKind::Stream
        && source_port == FragmentOutputPort::Root
        && delivery == DeliveryRequirement::DemandDriven
        && partitioning.source == Distribution::Singleton
        && partitioning.destination == Distribution::Singleton
        && partitioning.source_multiplicity == RowMultiplicity::SingleCopy
        && partitioning.destination_multiplicity == RowMultiplicity::SingleCopy
        && partitioning.routing_only.is_empty()
}

type Endpoint<'a> = (FragmentId, &'a PhysicalNode, Option<u64>);

#[derive(Default)]
struct Pair<'a> {
    partial: Option<Endpoint<'a>>,
    final_node: Option<Endpoint<'a>>,
}

pub(super) fn validate_limit_pairs(
    plan: &PhysicalPlan,
    cuts: &FragmentCutDerivation,
    errors: &mut ValidationContext,
) {
    let mut pairs = BTreeMap::<LimitSequenceId, Pair<'_>>::new();
    let mut work = SemanticTraceWorkBudget::new(errors.limits());
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let NodeKind::Limit {
                limit,
                offset,
                phase,
            } = node.kind
            else {
                continue;
            };
            let sequence = match phase {
                LimitPhase::Single => continue,
                LimitPhase::Partial { sequence } | LimitPhase::Final { sequence } => sequence,
            };
            if !work.charge(1) {
                errors.push(ValidationError::resource_limit(
                    "limit_sequences",
                    "limit pairing exceeds the plan semantic validation budget",
                ));
                return;
            }
            let pair = pairs.entry(sequence).or_default();
            let (slot, bound) = match phase {
                LimitPhase::Partial { .. } => (&mut pair.partial, limit),
                LimitPhase::Final { .. } => (
                    &mut pair.final_node,
                    limit.and_then(|k| k.checked_add(offset)),
                ),
                LimitPhase::Single => unreachable!("single limit has no sequence"),
            };
            if slot.replace((fragment.id(), node, bound)).is_some() {
                errors.push(ValidationError::new(
                    format!("limit_sequences[{}]", sequence.get()),
                    "limit sequence has a repeated phase",
                ));
                if errors.is_saturated() {
                    return;
                }
            }
        }
    }
    for (sequence, pair) in pairs {
        let path = format!("limit_sequences[{}]", sequence.get());
        let (Some((producer, partial, bound)), Some((consumer, final_node, final_bound))) =
            (pair.partial, pair.final_node)
        else {
            errors.push(ValidationError::new(
                path,
                "limit sequence must have one partial and one final",
            ));
            if errors.is_saturated() {
                return;
            }
            continue;
        };
        let directly_paired = cuts.outbound.get(&producer).is_some_and(|outbound| {
            let [edge_id] = outbound.as_slice() else {
                return false;
            };
            let edge = &plan.edges()[edge_id];
            edge.role == OutputRole::Relational
                && is_limit_gather(
                    edge.kind,
                    edge.source.port,
                    edge.delivery,
                    &edge.partitioning,
                )
                && plan.fragments()[&producer].root() == partial.id
                && edge.destination.fragment == consumer
                && final_node.inputs.as_ref() == [edge.destination.node]
        });
        if !directly_paired || bound.is_none() || bound != final_bound {
            errors.push(ValidationError::new(
                path,
                "partial and final limits require one directly paired demand-driven gather and matching bounds",
            ));
            if errors.is_saturated() {
                return;
            }
        }
    }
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
                        && matches!(cut.payload, ExchangePayloadContract::Relational)
                        && is_limit_gather(cut.kind, cut.source_port, cut.delivery, &cut.partitioning));
                if !valid {
                    errors.push(ValidationError::new(
                        format!("fragments[{}].nodes[{}]", fragment.id().get(), node.id.get()),
                        "partial limit must be the root of one demand-driven ordinary gather stream",
                    ));
                }
            }
            LimitPhase::Final { .. } => {
                if let [input] = node.inputs.as_ref()
                    && let Some(PhysicalNode {
                        kind: NodeKind::ExchangeSource { edge, .. },
                        ..
                    }) = fragment.nodes().get(input)
                {
                    final_inputs.insert((*input, *edge), (node.id, 0usize, false));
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
        if let Some((_, _, valid)) = final_inputs.get_mut(&(cut.destination_node, cut.edge)) {
            *valid = matches!(cut.payload, ExchangePayloadContract::Relational)
                && is_limit_gather(cut.kind, cut.source_port, cut.delivery, &cut.partitioning);
        }
    }
    for input in fragment.nodes().values().flat_map(|node| &node.inputs) {
        if let Some(PhysicalNode {
            kind: NodeKind::ExchangeSource { edge, .. },
            ..
        }) = fragment.nodes().get(input)
            && let Some((_, consumers, _)) = final_inputs.get_mut(&(*input, *edge))
        {
            *consumers += 1;
        }
    }
    for (node, consumers, valid_cut) in final_inputs.into_values() {
        if consumers != 1 || !valid_cut {
            errors.push(ValidationError::new(
                format!("fragments[{}].nodes[{}]", fragment.id().get(), node.get()),
                "final limit requires exclusive consumption of a demand-driven ordinary gather source",
            ));
            if errors.is_saturated() {
                return;
            }
        }
    }
}
