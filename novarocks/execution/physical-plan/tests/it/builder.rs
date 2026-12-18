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

use novarocks_expression_types::RootOrdinal;
use novarocks_physical_plan::*;

fn add_empty_values(builder: &mut FragmentBuilder, id: u32) {
    builder
        .add_values(
            NodeId::new(id),
            Box::from([Box::<[RootOrdinal]>::default()]),
            Box::default(),
        )
        .unwrap();
}

#[test]
fn explicit_max_node_is_valid_and_only_later_reservation_is_exhausted() {
    let mut builder = FragmentBuilder::new(FragmentId::new(7));
    add_empty_values(&mut builder, u32::MAX);
    for _ in 0..2 {
        assert!(matches!(
            builder.reserve_node_id(),
            Err(BuildError::IdentitySpaceExhausted("node"))
        ));
    }
    let fragment = builder
        .finish_definition(
            NodeId::new(u32::MAX),
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    assert_eq!(fragment.root().get(), u32::MAX);
    assert_eq!(fragment.nodes().len(), 1);
}

#[test]
fn monotone_reservation_returns_both_last_legal_ids_without_wraparound() {
    let mut builder = FragmentBuilder::new(FragmentId::new(7));
    add_empty_values(&mut builder, u32::MAX - 2);
    assert_eq!(builder.reserve_node_id().unwrap().get(), u32::MAX - 1);
    assert_eq!(builder.reserve_node_id().unwrap().get(), u32::MAX);
    assert!(matches!(
        builder.reserve_node_id(),
        Err(BuildError::IdentitySpaceExhausted("node"))
    ));
    // Explicit sparse insertion does not reopen automatic allocation.
    add_empty_values(&mut builder, 0);
    assert!(matches!(
        builder.reserve_node_id(),
        Err(BuildError::IdentitySpaceExhausted("node"))
    ));
}

#[test]
fn duplicate_max_node_reports_duplicate_and_keeps_the_original_node() {
    let mut builder = FragmentBuilder::new(FragmentId::new(7));
    add_empty_values(&mut builder, u32::MAX);
    assert!(matches!(
        builder.add_values(NodeId::new(u32::MAX), Box::default(), Box::default()),
        Err(BuildError::DuplicateNode(id)) if id.get() == u32::MAX
    ));
    let fragment = builder
        .finish_definition(
            NodeId::new(u32::MAX),
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let NodeKind::Values { rows } = &fragment.nodes()[&fragment.root()].kind else {
        panic!("original node was replaced");
    };
    assert_eq!(rows.len(), 1);
}

mod structure;
