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

//! Change the validated fragment parts to isolate mark-join placement and condition errors.

use crate::testkit::mark_join::mark_fragment;
use crate::*;
use arrow_schema::DataType;

#[test]
fn left_mark_broadcast_requires_complete_build_and_single_copy_probe() {
    let mut parts = mark_fragment(
        ValueType::new(DataType::Boolean, true),
        NodeId::new(3),
        true,
        false,
        true,
    )
    .unwrap()
    .into_parts();
    let join = NodeId::new(3);
    let replicated = PhysicalProperties {
        local: crate::LocalLayout::Unknown,
        distribution: Distribution::Broadcast,
        row_multiplicity: RowMultiplicity::Replicated,
        ordering: Box::default(),
    };
    parts
        .nodes
        .get_mut(&NodeId::new(2))
        .unwrap()
        .output_properties = replicated.clone();
    let node = parts.nodes.get_mut(&join).unwrap();
    node.required_inputs[1] = replicated;
    let NodeKind::HashJoin { distribution, .. } = &mut node.kind else {
        unreachable!()
    };
    *distribution = JoinDistribution::BroadcastBuild;
    let fragment = Fragment::from(parts);
    validate_fragment(&fragment, &FragmentCuts::default()).unwrap();
    for side in [NodeId::new(1), NodeId::new(2)] {
        let mut parts = fragment.clone().into_parts();
        let input = parts.nodes.get_mut(&side).unwrap();
        input.output_properties.row_multiplicity = match side.get() {
            1 => RowMultiplicity::Replicated,
            _ => RowMultiplicity::SingleCopy,
        };
        assert!(validate_fragment(&Fragment::from(parts), &FragmentCuts::default()).is_err());
    }
}
#[test]
fn left_mark_rejects_noncanonical_hash_condition_and_placement() {
    let fragment = mark_fragment(
        ValueType::new(DataType::Boolean, true),
        NodeId::new(3),
        true,
        false,
        true,
    )
    .unwrap();
    for variant in 0..5 {
        let mut parts = fragment.clone().into_parts();
        let NodeKind::HashJoin {
            condition,
            distribution,
            build_side,
            ..
        } = &mut parts.nodes.get_mut(&NodeId::new(3)).unwrap().kind
        else {
            unreachable!()
        };
        match variant {
            0 => {
                *condition = HashJoinCondition::Ordinary {
                    keys: condition.keys().clone(),
                    residual: None,
                }
            }
            1 => *distribution = JoinDistribution::Partitioned,
            2 => *build_side = JoinSide::Left,
            3 => condition.keys_mut()[0].null_safe = true,
            _ => *condition.keys_mut() = Box::default(),
        }
        assert!(validate_fragment(&Fragment::from(parts), &FragmentCuts::default()).is_err());
    }
}
#[test]
fn nested_loop_left_mark_requires_member_ports_and_singleton_inputs() {
    let fragment = mark_fragment(
        ValueType::new(DataType::Boolean, true),
        NodeId::new(3),
        true,
        false,
        false,
    )
    .unwrap();
    validate_fragment(&fragment, &FragmentCuts::default()).unwrap();

    for change_port in [true, false] {
        let mut parts = fragment.clone().into_parts();
        let node = parts.nodes.get_mut(&NodeId::new(3)).unwrap();
        let NodeKind::NestLoopJoin {
            member,
            distribution,
            ..
        } = &mut node.kind
        else {
            unreachable!()
        };
        if change_port {
            let member = member.as_mut().unwrap();
            std::mem::swap(&mut member.probe, &mut member.build);
        } else {
            *distribution = NestLoopJoinDistribution::BroadcastRight;
        }
        assert!(validate_fragment(&Fragment::from(parts), &FragmentCuts::default()).is_err());
    }
}
