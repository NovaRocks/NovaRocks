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

//! Keep both endpoint placements and exact numbering inputs shared by binding and package checks.

use crate::testkit::plan::version;
use crate::*;

pub const PARTITIONED_FILTER: u32 = 101;
pub const PARTITIONED_PRODUCER_FRAGMENT: u32 = 101;
pub const PARTITIONED_CONSUMER_FRAGMENT: u32 = 900;
pub const BROADCAST_FILTER: u32 = 410;
pub const BROADCAST_FRAGMENT: u32 = 412;

/// One checked plan with both endpoint placements. Filter 101 is produced at
/// a join in fragment 101 and consumed by a scan in fragment 900; filter 410
/// is produced and consumed at one broadcast join in fragment 412. Fragments
/// 410 and 411 attach nothing.
pub fn numbered_plan() -> PhysicalPlan {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (partitioned, scan_fragment, join_fragment) =
        crate::testkit::runtime_filter::cross_fragment_scan_lineage_plan(&mut fixture_constants);
    assert_eq!(
        (scan_fragment.get(), join_fragment.get()),
        (PARTITIONED_CONSUMER_FRAGMENT, PARTITIONED_PRODUCER_FRAGMENT)
    );
    let broadcast =
        crate::testkit::runtime_filter_wait::acyclic_cross_fragment_fixture(&mut fixture_constants)
            .plan;
    let mut builder = PlanBuilder::new(version());
    for plan in [&partitioned, &broadcast] {
        for fragment in plan.fragments().values() {
            builder.add_fragment(fragment.clone()).unwrap();
        }
        for edge in plan.edges().values() {
            builder.add_edge(edge.clone()).unwrap();
        }
        for filter in plan.runtime_filters().values() {
            builder.add_runtime_filter(filter.clone()).unwrap();
        }
    }
    crate::testkit::constant_fixture::publish_plan(builder, &fixture_constants).unwrap()
}

pub fn binding(
    binding_id: u32,
    filter: u32,
    fragment: u32,
    node: NodeId,
    role: RuntimeFilterBindingRole,
) -> RuntimeFilterBinding {
    RuntimeFilterBinding {
        binding_id,
        filter: RuntimeFilterId::new(filter),
        fragment: FragmentId::new(fragment),
        node,
        role,
    }
}

pub fn scan_node(fragment: &Fragment) -> NodeId {
    let mut scans = fragment
        .nodes()
        .values()
        .filter(|node| matches!(node.kind, NodeKind::Scan { .. }))
        .map(|node| node.id);
    let scan = scans.next().expect("fixture fragment has a scan");
    assert!(scans.next().is_none());
    scan
}

pub fn cut(
    binding_id: u32,
    filter: u32,
    role: RuntimeFilterBindingRole,
) -> RuntimeFilterBindingCut {
    RuntimeFilterBindingCut {
        binding_id,
        filter: RuntimeFilterId::new(filter),
        role,
    }
}

/// The numbering the v1 encoder minted before the physical plan
/// owned it, transcribed verbatim as an independent oracle.
pub fn legacy_v1_numbering(physical: &PhysicalPlan) -> Result<Vec<RuntimeFilterBinding>, String> {
    let mut bindings = Vec::new();
    let mut next_binding = 1_u32;
    let mut mint = |filter: RuntimeFilterId,
                    fragment: FragmentId,
                    node: NodeId,
                    role: RuntimeFilterBindingRole|
     -> Result<(), String> {
        let binding_id = next_binding;
        next_binding = next_binding.checked_add(1).ok_or_else(|| {
            "RPC wire v1 runtime-filter binding identity space exhausted".to_string()
        })?;
        bindings.push(RuntimeFilterBinding {
            binding_id,
            filter,
            fragment,
            node,
            role,
        });
        Ok(())
    };
    for fragment in physical.fragments().values() {
        for filter_id in fragment.runtime_filters() {
            let filter = physical.runtime_filters().get(filter_id).ok_or_else(|| {
                format!(
                    "fragment references absent runtime filter {}",
                    filter_id.get()
                )
            })?;
            for (index, producer) in filter.producers.iter().enumerate() {
                if producer.endpoint.fragment == fragment.id() {
                    mint(
                        filter.id,
                        fragment.id(),
                        producer.endpoint.node,
                        RuntimeFilterBindingRole::Producer(index),
                    )?;
                }
            }
            for (index, consumer) in filter.consumers.iter().enumerate() {
                if consumer.endpoint.fragment == fragment.id() {
                    mint(
                        filter.id,
                        fragment.id(),
                        consumer.endpoint.node,
                        RuntimeFilterBindingRole::Consumer(index),
                    )?;
                }
            }
        }
    }
    Ok(bindings)
}
