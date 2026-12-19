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

use super::{ValidationContext, ValidationError};
use crate::{
    DeliveryRequirement, Distribution, EdgeKind, EdgePartitioning, ExchangePayloadContract,
    Fragment, FragmentCuts, FragmentOutputPort, FragmentSink, LimitPhase, NodeKind, PhysicalNode,
    RowMultiplicity,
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
