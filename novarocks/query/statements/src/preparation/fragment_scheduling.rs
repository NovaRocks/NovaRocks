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

//! What deciding how many backends run each fragment actually needs.
//!
//! Scheduling reads a narrow set of facts: which fragments exist and in what
//! order, which of them read a connector and how that read receives its work,
//! and how rows move between fragments. It reads none of the plan's semantics,
//! so it is given none - which is what lets one scheduler serve a plan in any
//! shape, and what keeps a change in plan representation from reaching it.

use std::collections::{BTreeMap, BTreeSet};

use novarocks_connector_types::CatalogHandle;
use novarocks_coordination::RuntimeSplitPlacement;
use novarocks_coordination::manifest::FragmentId;
use novarocks_coordination::{
    ExecutionSchedulingFacts, FragmentSchedulingFacts as QueryApplicationFragmentSchedulingFacts,
    PlanScanIdentity, PlanSeal, ScanSchedulingFacts,
    SchedulingEdgeFacts as QueryApplicationEdgeFacts,
    SchedulingStreamKind as QueryApplicationStreamKind,
};
use novarocks_execution_types::ExchangeEdgeId;

/// How rows move across one fragment boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchedulingStreamKind {
    Gather,
    Broadcast,
    Partitioned,
    Other,
}

/// One connector read, as scheduling sees it.
#[derive(Clone, Debug, PartialEq)]
pub struct SchedulingScanFacts {
    pub node_id: i32,
    /// Only selects receiver width. Empty tasks still need a terminal update.
    pub placement: RuntimeSplitPlacement,
}

/// One fragment, as scheduling sees it.
#[derive(Clone, Debug, PartialEq)]
pub struct SchedulingFragmentFacts {
    pub placement: novarocks_physical_plan::StagePlacementPolicy,
    pub scans: Vec<SchedulingScanFacts>,
    pub required_catalogs: BTreeSet<CatalogHandle>,
}

/// One edge, as scheduling sees it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchedulingEdgeFacts {
    pub edge_id: ExchangeEdgeId,
    pub source: FragmentId,
    pub target: FragmentId,
    /// The exchange node in the target fragment that receives this edge.
    pub target_exchange_node_id: i32,
    pub hash_partitioned: bool,
    pub stream_kind: SchedulingStreamKind,
}

/// Everything scheduling reads about one plan.
#[derive(Clone, Debug, PartialEq)]
pub struct FragmentSchedulingFacts {
    /// The artifact these facts were projected from, so a schedule cannot be
    /// paired with another preparation's fragments.
    pub handoff_id: u64,
    /// Producers before consumers. Scheduling walks this order so a fragment's
    /// parallelism can depend on the fragments that feed it.
    pub order: Vec<FragmentId>,
    pub anchor: FragmentId,
    pub fragments: BTreeMap<FragmentId, SchedulingFragmentFacts>,
    pub edges: Vec<SchedulingEdgeFacts>,
}

impl FragmentSchedulingFacts {
    pub fn fragment(&self, fragment_id: FragmentId) -> Option<&SchedulingFragmentFacts> {
        self.fragments.get(&fragment_id)
    }

    /// Project the exact plan membership and the connector's placement hints.
    pub fn attempt_scheduling_facts(
        &self,
        plan: PlanSeal,
    ) -> Result<ExecutionSchedulingFacts, String> {
        Ok(ExecutionSchedulingFacts {
            topological_fragment_order: self.order.clone(),
            execution_anchor_fragment_id: self.anchor,
            fragments: self
                .fragments
                .iter()
                .map(
                    |(&fragment_id, fragment)| QueryApplicationFragmentSchedulingFacts {
                        fragment_id,
                        placement: fragment.placement.clone(),
                        required_catalogs: fragment.required_catalogs.clone(),
                        scans: fragment
                            .scans
                            .iter()
                            .map(|scan| ScanSchedulingFacts {
                                scan: PlanScanIdentity::new(plan, fragment_id, scan.node_id),
                                placement: scan.placement,
                            })
                            .collect(),
                    },
                )
                .collect(),
            edges: self
                .edges
                .iter()
                .map(|edge| QueryApplicationEdgeFacts {
                    edge_id: edge.edge_id,
                    source_fragment_id: edge.source,
                    target_fragment_id: edge.target,
                    target_exchange_node_id: edge.target_exchange_node_id,
                    stream_kind: match edge.stream_kind {
                        SchedulingStreamKind::Gather => QueryApplicationStreamKind::Gather,
                        SchedulingStreamKind::Broadcast => QueryApplicationStreamKind::Broadcast,
                        SchedulingStreamKind::Partitioned => {
                            QueryApplicationStreamKind::Partitioned
                        }
                        SchedulingStreamKind::Other => QueryApplicationStreamKind::Other,
                    },
                    hash_partitioned: edge.hash_partitioned,
                })
                .collect(),
        })
    }
}

impl SchedulingFragmentFacts {
    #[cfg(any(test, feature = "test-support"))]
    pub fn has_scans(&self) -> bool {
        !self.scans.is_empty()
    }
}
