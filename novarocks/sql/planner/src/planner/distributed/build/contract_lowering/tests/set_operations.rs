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

use super::super::super::fixtures::{column, literal_int, stats, values};
use super::super::*;
use super::fixtures::{
    checked_constant_for_test, column_ref, finish_for_test, literal_int32, receiver_estimates,
    redistribute, with_cost,
};
use crate::analysis::ProjectItem;
use crate::planner::payload::PlanProjectNode;
use novarocks_physical_plan::{NodeKind, ValueOrigin};

fn operation(
    kind: PlanSetOpKind,
    left: PhysicalPlanNode,
    right: PhysicalPlanNode,
    result: OutputColumn,
) -> PhysicalPlanNode {
    PhysicalPlanNode {
        kind: PhysicalPlanKind::SetOp(crate::planner::physical::PhysicalSetOpNode {
            kind,
            output_columns: vec![result.clone()],
            child_output_columns: vec![left.output_columns.clone(), right.output_columns.clone()],
        }),
        children: vec![left, right],
        output_columns: vec![result],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

fn hash_values(column: OutputColumn, rows: Vec<Vec<TypedExpr>>) -> PhysicalPlanNode {
    let column_id = column.column_id;
    redistribute(
        values(vec![column], rows),
        RedistributeMode::Hash {
            cols: vec![column_id],
            source: crate::planner::physical::HashSource::ShuffleJoin,
        },
    )
}

#[test]
fn comparison_repartitions_the_aligned_output_of_a_prepartitioned_set_branch() {
    let prior = operation(
        PlanSetOpKind::Except,
        hash_values(
            column(1, "a", DataType::Int32, false),
            vec![vec![literal_int32(7)]],
        ),
        hash_values(
            column(2, "b", DataType::Int32, false),
            vec![vec![literal_int32(9)]],
        ),
        column(3, "prior", DataType::Int32, false),
    );
    let current = operation(
        PlanSetOpKind::Intersect,
        prior,
        hash_values(
            column(4, "wider", DataType::Int64, false),
            vec![vec![literal_int(7)]],
        ),
        column(5, "result", DataType::Int64, false),
    );

    let plan = finish_for_test(&current).unwrap();
    let (fragment_id, node) = plan
        .fragments()
        .iter()
        .find_map(|(fragment_id, fragment)| {
            fragment.nodes().values().find_map(|node| {
                matches!(
                    &node.kind,
                    NodeKind::SetOp {
                        kind: SetOperationKind::Intersect,
                        ..
                    }
                )
                .then_some((fragment_id, node))
            })
        })
        .expect("outer INTERSECT");
    let edge = plan
        .edges()
        .values()
        .find(|edge| {
            edge.destination.fragment == *fragment_id && edge.destination.node == node.inputs[0]
        })
        .expect("re-shuffle of the left branch");
    let source = &plan.fragments()[&edge.source.fragment];
    let projection = &source.nodes()[&source.root()];
    assert!(matches!(&projection.kind, NodeKind::Project { .. }));
    let comparison = &source.nodes()[&projection.inputs[0]];
    assert!(matches!(
        &comparison.kind,
        NodeKind::SetOp {
            kind: SetOperationKind::Except,
            ..
        }
    ));
    let original = comparison.output.columns[0];
    let converted = projection.output.columns[0];
    assert_ne!(original, converted);
    assert_eq!(source.values()[&original].ty.data_type(), &DataType::Int32);
    assert_eq!(source.values()[&converted].ty.data_type(), &DataType::Int64);
    let Distribution::Hash { keys, .. } = &edge.partitioning.source else {
        panic!("comparison must hash the converted value");
    };
    assert_eq!(keys.as_ref(), &[converted]);
    assert_eq!(edge.source.projection.as_ref(), &[converted]);
}

#[test]
fn a_comparison_exchange_records_its_own_estimate() {
    let branch = |id, cost| {
        with_cost(
            hash_values(
                column(id, "value", DataType::Int32, false),
                vec![vec![literal_int32(7)]],
            ),
            cost,
        )
    };
    let plan = finish_for_test(&operation(
        PlanSetOpKind::Except,
        branch(1, [1.0, 2.0, 4.0]),
        branch(2, [3.0, 5.0, 6.0]),
        column(3, "result", DataType::Int32, false),
    ))
    .unwrap();
    let mut estimates = receiver_estimates(&plan)
        .into_values()
        .flatten()
        .collect::<Vec<_>>();
    estimates.sort();
    assert_eq!(
        estimates,
        [
            "{rows: 1 (8B), cpu: 1, memory: 2B, network: 4B}",
            "{rows: 1 (8B), cpu: 3, memory: 5B, network: 6B}",
        ]
    );
}

#[test]
fn singleton_comparison_aligns_types_without_an_exchange() {
    let comparison = operation(
        PlanSetOpKind::Except,
        values(
            vec![column(1, "a", DataType::Int32, false)],
            vec![vec![literal_int32(7)]],
        ),
        values(
            vec![column(2, "b", DataType::Int64, false)],
            vec![vec![literal_int(9)]],
        ),
        column(3, "result", DataType::Int64, false),
    );
    let plan = finish_for_test(&comparison).unwrap();
    assert!(plan.edges().is_empty());
    let fragment = &plan.fragments()[&ROOT_FRAGMENT_ID];
    let set_op = &fragment.nodes()[&fragment.root()];
    let NodeKind::SetOp {
        kind: SetOperationKind::Except,
        input_mappings,
    } = &set_op.kind
    else {
        panic!("local EXCEPT must remain in its original singleton fragment");
    };
    assert_eq!(
        set_op.output_properties.distribution,
        Distribution::Singleton
    );
    assert_eq!(
        fragment.values()[&input_mappings[0][0]].ty.data_type(),
        &DataType::Int64
    );
    assert!(matches!(
        &fragment.nodes()[&set_op.inputs[0]].kind,
        NodeKind::Project { .. }
    ));
}

#[test]
fn all_constant_union_all_needs_no_branch_exchange() {
    let union = operation(
        PlanSetOpKind::UnionAll,
        values(
            vec![column(1, "a", DataType::Int64, false)],
            vec![vec![literal_int(7)]],
        ),
        values(
            vec![column(2, "b", DataType::Int64, false)],
            vec![vec![literal_int(9)]],
        ),
        column(3, "result", DataType::Int64, false),
    );
    let plan = finish_for_test(&union).unwrap();
    assert!(plan.edges().is_empty());
    assert_eq!(plan.fragments().len(), 1);
    let fragment = &plan.fragments()[&ROOT_FRAGMENT_ID];
    let node = &fragment.nodes()[&fragment.root()];
    assert_eq!(node.output_properties.distribution, Distribution::Singleton);
    assert_eq!(
        fragment.stage_placement(),
        &novarocks_physical_plan::StagePlacementPolicy::Singleton
    );
}

#[test]
fn split_union_branch_aligns_selected_null_at_the_sender() {
    let mut union = union_with_selected_variant_constant(1, false);
    let left = union.children.remove(0);
    let left_column = left.output_columns[0].column_id;
    union.children.insert(
        0,
        redistribute(
            left,
            RedistributeMode::Hash {
                cols: vec![left_column],
                source: crate::planner::physical::HashSource::ShuffleJoin,
            },
        ),
    );

    let plan = finish_for_test(&union).unwrap();
    let edge = plan
        .edges()
        .values()
        .find(|edge| edge.partitioning.source == Distribution::RoundRobin)
        .expect("singleton branch was split");
    let source = &plan.fragments()[&edge.source.fragment];
    let aligned = &source.values()[&edge.source.projection[0]];
    assert_eq!(aligned.ty, ValueType::new(DataType::Utf8, true));
    let ValueOrigin::Expr { node, root } = aligned.origin else {
        panic!("expected checked NULL to be retyped in the source projection");
    };
    let expr = source.root_expression(node, root).unwrap();
    assert!(
        checked_constant_for_test(&plan, expr)
            .is_null_observed(
                CompilePhase::Validate,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap()
    );
}

fn union_with_selected_variant_constant(ordinal: u32, project: bool) -> PhysicalPlanNode {
    use arrow::array::{Array, LargeBinaryArray};
    use novarocks_constant_types::ConstantPool;
    let ty = ValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        novarocks_scalar_types::ValueLogicalType::Variant,
    )
    .unwrap();
    // The other ordinal is deliberately non-NULL: the proof must read the
    // selected value, not infer the pool or nominal domain is all NULL.
    let array = LargeBinaryArray::from(vec![Some(&b"opaque"[..]), None]);
    let pool = ConstantPool::try_new(
        Arc::new(ty.try_to_field("variant").unwrap()),
        ty.clone(),
        array.to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let selected = TypedExpr {
        kind: ExprKind::Constant(pool.value(ordinal).unwrap()),
        value_type: ty.clone(),
    };
    let mut right = column(2, "right", DataType::LargeBinary, true);
    right.value_type = ty;
    let branch = if project {
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Project(PlanProjectNode {
                items: vec![ProjectItem {
                    expr: selected,
                    output_name: right.name.clone(),
                    output_column_id: right.column_id,
                }],
                output_qualifier: None,
            }),
            children: vec![values(vec![], vec![vec![]])],
            output_columns: vec![right.clone()],
            stats: stats(),
            probe_runtime_filters: vec![],
        }
    } else {
        values(vec![right.clone()], vec![vec![selected]])
    };
    let left = column(1, "left", DataType::Utf8, false);
    let published = column(3, "result", DataType::Utf8, true);
    PhysicalPlanNode {
        kind: PhysicalPlanKind::SetOp(crate::planner::physical::PhysicalSetOpNode {
            kind: PlanSetOpKind::UnionAll,
            output_columns: vec![published.clone()],
            child_output_columns: vec![vec![left.clone()], vec![right]],
        }),
        children: vec![
            values(
                vec![left],
                vec![vec![TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::String("text".into())),
                    value_type: ValueType::new(DataType::Utf8, false),
                }]],
            ),
            branch,
        ],
        output_columns: vec![published],
        stats: stats(),
        probe_runtime_filters: vec![],
    }
}

#[test]
fn union_all_preserves_duplicate_output_occurrences() {
    let output = column(1, "number", DataType::Int64, false);
    let repeated_child = || PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: vec![
                ProjectItem {
                    expr: column_ref(&output),
                    output_name: "first".into(),
                    output_column_id: output.column_id,
                },
                ProjectItem {
                    expr: column_ref(&output),
                    output_name: "second".into(),
                    output_column_id: output.column_id,
                },
            ],
            output_qualifier: None,
        }),
        children: vec![values(vec![output.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![output.clone(), output.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let set_op = PhysicalPlanNode {
        kind: PhysicalPlanKind::SetOp(crate::planner::physical::PhysicalSetOpNode {
            kind: PlanSetOpKind::UnionAll,
            output_columns: vec![output.clone(), output.clone()],
            child_output_columns: vec![
                vec![output.clone(), output.clone()],
                vec![output.clone(), output.clone()],
            ],
        }),
        children: vec![repeated_child(), repeated_child()],
        output_columns: vec![output.clone(), output],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&set_op).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::SetOp { input_mappings, .. } = &root.kind else {
        panic!("expected SetOp root");
    };
    assert_eq!(root.output.columns[0], root.output.columns[1]);
    assert_eq!(input_mappings[0][0], input_mappings[0][1]);
    assert_eq!(input_mappings[1][0], input_mappings[1][1]);
}

#[test]
fn union_all_retypes_only_selected_checked_nulls_at_branch_alignment() {
    for project in [false, true] {
        let plan = finish_for_test(&union_with_selected_variant_constant(1, project)).unwrap();
        let fragment = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
        let root = fragment.nodes().get(&fragment.root()).unwrap();
        let NodeKind::SetOp { input_mappings, .. } = &root.kind else {
            panic!("SetOp root");
        };
        let aligned = fragment.values().get(&input_mappings[1][0]).unwrap();
        assert_eq!(aligned.ty, ValueType::new(DataType::Utf8, true));
        let ValueOrigin::Expr {
            node: expression_node,
            root: expression_root,
        } = aligned.origin
        else {
            panic!("typed NULL projection");
        };
        let expression = fragment
            .root_expression(expression_node, expression_root)
            .unwrap();
        assert!(matches!(expression.kind, ContractExprKind::Constant(_)));
        assert!(
            checked_constant_for_test(&plan, expression)
                .is_null_observed(
                    CompilePhase::Validate,
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap()
        );
        assert!(matches!(
            fragment.nodes().get(&root.inputs[1]).unwrap().kind,
            NodeKind::Project { .. }
        ));
    }
}

#[test]
fn union_all_does_not_retype_a_nullable_nonnull_variant_as_text() {
    for project in [false, true] {
        let error = finish_for_test(&union_with_selected_variant_constant(0, project)).unwrap_err();
        assert!(
            matches!(&error, ContractLoweringError::InvalidFunctionBinding { .. }),
            "{error:?}"
        );
        assert!(error.to_string().contains("target-carrier=Utf8"), "{error}");
    }
}

#[test]
fn union_all_widens_output_after_a_physical_branch_becomes_nullable() {
    let left = column(1, "left", DataType::Int64, false);
    let right = column(2, "right", DataType::Int64, true);
    let published = column(3, "result", DataType::Int64, false);
    let set_op = PhysicalPlanNode {
        kind: PhysicalPlanKind::SetOp(crate::planner::physical::PhysicalSetOpNode {
            kind: PlanSetOpKind::UnionAll,
            output_columns: vec![published.clone()],
            child_output_columns: vec![vec![left.clone()], vec![right.clone()]],
        }),
        children: vec![
            values(vec![left], vec![vec![literal_int(7)]]),
            values(
                vec![right],
                vec![vec![TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::Null),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),
                }]],
            ),
        ],
        output_columns: vec![published],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&set_op).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::SetOp { .. } = &root.kind else {
        panic!("expected SetOp root");
    };
    assert!(
        fragment
            .values()
            .get(&root.output.columns[0])
            .unwrap()
            .ty
            .nullable()
    );
}
