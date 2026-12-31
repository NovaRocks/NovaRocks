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

//! The graph clones share a private node Arc and expose the original private expression walk.
use super::*;
use crate::testkit::program::{profile, read_units, values};
#[test]
fn shares_flat_values_and_expressions_across_instances() {
    let (values, layout) = values();
    let exprs = read_units(
        &layout,
        &crate::testkit::rng_catalogue(&novarocks_numeric_functions::NumericFunctions),
        novarocks_expression::EvaluationEnvironment {
            constants: &novarocks_constant_types::ConstantPools::empty(),
            parameters: &novarocks_scalar_types::SemanticParameters::try_new([]).unwrap(),
        },
    );
    let nodes = vec![
        ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::Values { values },
            layout.clone(),
        ),
        ProgramNode::new_local(
            ProgramNodeId::new(1),
            vec![],
            ProgramNodeKind::Project {
                input: ProgramNodeId::new(0),
                is_subordinate: false,
                validate_final_result_input: false,
                exprs: vec![crate::testkit::root(0, 0)],
                expr_slot_ids: vec![SlotId::new(1)],
                expr_slot_schemas: None,
                output_indices: None,
            },
            layout.clone(),
        ),
    ];
    let program = LocalProgramGraph::try_new(
        nodes,
        ProgramNodeId::new(1),
        &exprs,
        profile(),
        BindingRequirements::try_new(vec![BindingRequirement::ResultSink {
            layout: layout.clone(),
        }])
        .unwrap(),
    )
    .unwrap();
    let shared = program.clone();
    assert!(Arc::ptr_eq(&program.nodes, &shared.nodes));
    assert_eq!(
        program.nodes()[1]
            .kind()
            .clone()
            .try_for_each_expression(|reference, _| {
                assert_eq!(reference, Some(crate::testkit::root(0, 0)));
                Ok::<_, ()>(())
            }),
        Ok(())
    );
}

#[test]
fn flat_program_node_counts_scale_n_2n_4n() {
    for width in [8usize, 16, 32] {
        let (values, layout) = values();
        let mut nodes = vec![ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::Values { values },
            layout.clone(),
        )];
        for ordinal in 0..width {
            nodes.push(ProgramNode::new_local(
                ProgramNodeId::new(ordinal + 1),
                vec![],
                ProgramNodeKind::Limit {
                    input: ProgramNodeId::new(ordinal),
                    limit: Some(1),
                    offset: 0,
                    scope: crate::LimitScope::WholeInput,
                },
                layout.clone(),
            ));
        }
        let program = LocalProgramGraph::try_new(
            nodes,
            ProgramNodeId::new(width),
            &Vec::new(),
            profile(),
            BindingRequirements::try_new(vec![]).unwrap(),
        )
        .unwrap();
        assert_eq!(program.nodes().len(), width + 1);
        assert!(program.nodes().iter().all(|node| matches!(
            node.kind(),
            ProgramNodeKind::Values { .. } | ProgramNodeKind::Limit { .. }
        )));
        let shared = program.clone();
        assert!(Arc::ptr_eq(&program.nodes, &shared.nodes));
    }
}

#[test]
fn nested_loop_members_and_eligibility_use_distinct_root_demands() {
    use crate::testkit::root;
    use novarocks_scalar_types::EvaluationDemand::{TruthOnly, Value};
    let (_, layout) = values();
    let node = ProgramNodeKind::NestedLoopJoin {
        left: ProgramNodeId::new(0),
        right: ProgramNodeId::new(1),
        join_type: NestedLoopJoinType::LeftMark,
        member: Some(ProgramNestLoopMember {
            probe: root(0, 0),
            build: root(0, 1),
            member_relation: novarocks_scalar_types::KeyRelation::Equal,
        }),
        join_conjunct: Some(root(0, 2)),
        left_layout: layout.clone(),
        right_layout: layout.clone(),
        join_scope_layout: layout,
    };
    let mut actual = Vec::new();
    node.try_for_each_expression(|reference, demand| {
        actual.push((reference.unwrap(), demand));
        Ok::<_, ()>(())
    })
    .unwrap();
    assert_eq!(
        actual,
        [
            (root(0, 0), Value),
            (root(0, 1), Value),
            (root(0, 2), TruthOnly)
        ]
    );
}
