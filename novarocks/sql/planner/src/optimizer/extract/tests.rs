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

//! Inspect extraction of physical nodes from memo groups.

use std::sync::Arc;

use super::*;
use crate::analysis::{ExprKind, JoinKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::cost::CostOptions;
use crate::optimizer::derive::PropertyAlternativeKind;
use crate::optimizer::memo::{MExpr, Memo};
use crate::optimizer::operator::{
    JoinDistribution, LimitOp, Operator, PhysicalHashJoinEqCondition, PhysicalHashJoinOp,
    ProjectOp, ScalarProjectItem, ScanOp, ValuesOp,
};
use crate::optimizer::property::DistributionSpec;
use crate::optimizer::search::{EnforcerInfo, Winner};
use crate::optimizer::statistics::Statistics;
use crate::planner::optimizer_bridge::scalar::intern_typed;
use arrow::datatypes::DataType;

fn test_col(id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(id),
            qualifier: None,
            column: format!("c{id}"),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    }
}

fn scan_op(table: &str) -> Operator {
    Operator::PhysicalScan(ScanOp {
        database: "db".into(),
        table: crate::planner::table::TableDef {
            name: table.into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: vec![],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    })
}

fn winner_for_test(
    group_id: GroupId,
    expr_index: usize,
    total_cost: f64,
    enforcer: Option<EnforcerInfo>,
    output: PhysicalPropertySet,
    alt_kind: PropertyAlternativeKind,
    child_props: Vec<PhysicalPropertySet>,
    child_outputs: Vec<PhysicalPropertySet>,
) -> Winner {
    let cost_options = CostOptions::default();
    Winner::from_legacy_total(
        group_id,
        expr_index,
        total_cost,
        &cost_options,
        enforcer.into_iter().collect(),
        output,
        alt_kind,
        child_props,
        child_outputs,
    )
}

#[test]
fn winner_for_test_preserves_total_cost_argument() {
    let total_cost = 6.0e299;
    let winner = winner_for_test(
        7,
        3,
        total_cost,
        None,
        PhysicalPropertySet::gather(),
        PropertyAlternativeKind::Default,
        vec![],
        vec![],
    );

    let tolerance = total_cost * 1.0e-12;
    assert!(
        (winner.total_cost - total_cost).abs() <= tolerance,
        "test fixture winner total {} should preserve argument {}",
        winner.total_cost,
        total_cost
    );
}

#[test]
fn project_output_metadata_preserves_repeated_value_aliases() {
    let mut scalars = ScalarArena::new();
    let source_id = ColumnId(2);
    let expr = scalars.intern(
        ScalarNode::ColumnRef(source_id),
        novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true),
    );
    let columns: Vec<_> = ["name", "path"]
        .into_iter()
        .map(|name| OutputColumn {
            column_id: source_id,
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true),

            is_internal: true,
        })
        .collect();
    let project = ProjectOp {
        items: columns
            .iter()
            .map(|column| ScalarProjectItem {
                expr,
                output_name: column.name.clone(),
                output_column_id: source_id,
                expr_display: None,
            })
            .collect(),
        output_qualifier: None,
    };
    let child = OptimizedOperatorNode {
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: columns.clone(),
        }),
        children: vec![],
        stats: Statistics::default(),
        explain_stats: OptimizerExplainStats::default(),
        output_columns: columns.clone(),
        execution_props: PlanExecutionProps::default(),
    };

    for inherited in [&columns[..], &[]] {
        let outputs =
            project_output_columns(&project, &scalars, inherited, std::slice::from_ref(&child))
                .expect("repeated references to one value retain both output aliases");
        assert_eq!(outputs.len(), 2);
        for (output, expected) in outputs.iter().zip(&columns) {
            assert_eq!(output.column_id, expected.column_id);
            assert_eq!(output.name, expected.name);
            assert_eq!(
                output.value_type.data_type(),
                expected.value_type.data_type()
            );
            assert_eq!(output.value_type.nullable(), expected.value_type.nullable());
            assert_eq!(output.is_internal, expected.is_internal);
        }
    }

    for mutation in 0..3 {
        let mut conflicting = columns.clone();
        match mutation {
            0 => conflicting[1].is_internal = false,
            1 => {
                conflicting[1].value_type = conflicting[1].value_type.with_nullable(false).unwrap()
            }
            _ => {
                conflicting[1].value_type =
                    novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                        DataType::Int64,
                        conflicting[1].value_type.nullable(),
                        conflicting[1].value_type.logical_type(),
                    )
                    .unwrap()
            }
        }
        assert!(project_output_columns(&project, &scalars, &conflicting, &[]).is_err());
        let mut conflicting_child = child.clone();
        conflicting_child.output_columns = conflicting;
        assert!(project_output_columns(&project, &scalars, &[], &[conflicting_child]).is_err());
    }
}

#[test]
fn extract_project_output_columns_follow_project_items_not_stale_group_props() {
    let mut memo = Memo::new();
    let source_col = OutputColumn {
        column_id: ColumnId(1),
        name: "__change_op_source".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),

        is_internal: true,
    };
    let child = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: vec![source_col.clone()],
        }),
        children: vec![],
    });
    memo.groups[child].logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
        vec![source_col.clone()],
        0.0,
    ));

    let output_id = ColumnId(14);
    let stale_id = ColumnId(13);
    let project_expr = memo.scalars.intern(
        ScalarNode::ColumnRef(source_col.column_id),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),
    );
    let root = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalProject(ProjectOp {
            items: vec![ScalarProjectItem {
                expr: project_expr,
                output_name: "__change_op".to_string(),
                output_column_id: output_id,
                expr_display: None,
            }],
            output_qualifier: None,
        }),
        children: vec![child],
    });
    memo.groups[root].logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
        vec![OutputColumn {
            column_id: stale_id,
            name: "__change_op".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),

            is_internal: true,
        }],
        0.0,
    ));

    let required = PhysicalPropertySet::any();
    let mut winners = HashMap::new();
    winners.insert(
        (child, required.clone()),
        winner_for_test(
            child,
            0,
            1.0,
            None,
            PhysicalPropertySet::any(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    );
    winners.insert(
        (root, required.clone()),
        winner_for_test(
            root,
            0,
            2.0,
            None,
            PhysicalPropertySet::any(),
            PropertyAlternativeKind::Default,
            vec![PhysicalPropertySet::any()],
            vec![PhysicalPropertySet::any()],
        ),
    );

    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("extract");

    assert_eq!(plan.output_columns.len(), 1);
    assert_eq!(plan.output_columns[0].column_id, output_id);
    assert_eq!(plan.output_columns[0].name, "__change_op");
    assert_eq!(
        plan.output_columns[0].value_type.data_type().clone(),
        DataType::Int8
    );
    assert!(!plan.output_columns[0].value_type.nullable());
    assert!(plan.output_columns[0].is_internal);
}

#[test]
fn extract_join_output_columns_bind_selected_occurrences_in_group_order() {
    let mut memo = Memo::new();
    let left_key_col = OutputColumn {
        column_id: ColumnId(1),
        name: "id".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    };
    let action_col = OutputColumn {
        column_id: ColumnId(14),
        name: "__change_op".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int8, false),

        is_internal: true,
    };
    let right_key_col = OutputColumn {
        column_id: ColumnId(2),
        name: "id".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    };
    let left_columns = vec![left_key_col.clone(), action_col.clone()];
    let right_columns = vec![right_key_col.clone()];
    let left = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: left_columns.clone(),
        }),
        children: vec![],
    });
    memo.groups[left].logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
        left_columns.clone(),
        0.0,
    ));
    let right = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: right_columns.clone(),
        }),
        children: vec![],
    });
    memo.groups[right].logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
        right_columns.clone(),
        0.0,
    ));

    let left_key = intern_typed(
        &mut memo.scalars,
        &test_col(1),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let right_key = intern_typed(
        &mut memo.scalars,
        &test_col(2),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let root = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
            join_type: JoinKind::Inner,
            build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
            distribution: JoinDistribution::Unknown,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: vec![PhysicalHashJoinEqCondition {
                    facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                    left: left_key,
                    right: right_key,
                    null_safe: false,
                    match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                }],
                residual: None,
            },
        }),
        children: vec![left, right],
    });
    memo.groups[root].logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
        vec![right_key_col.clone(), action_col.clone()],
        0.0,
    ));

    let required = PhysicalPropertySet::any();
    let mut winners = HashMap::new();
    winners.insert(
        (left, required.clone()),
        winner_for_test(
            left,
            0,
            1.0,
            None,
            required.clone(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    );
    winners.insert(
        (right, required.clone()),
        winner_for_test(
            right,
            0,
            1.0,
            None,
            required.clone(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    );
    winners.insert(
        (root, required.clone()),
        winner_for_test(
            root,
            0,
            2.0,
            None,
            required.clone(),
            PropertyAlternativeKind::Default,
            vec![required.clone(), required.clone()],
            vec![required.clone(), required.clone()],
        ),
    );

    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("extract");
    let ids: Vec<_> = plan
        .output_columns
        .iter()
        .map(|column| column.column_id)
        .collect();

    assert_eq!(ids, vec![ColumnId(2), ColumnId(14)]);
    assert_eq!(
        plan.output_columns
            .iter()
            .find(|column| column.name == "__change_op")
            .map(|column| column.column_id),
        Some(ColumnId(14))
    );
}

#[test]
fn extract_join_output_columns_widen_outer_nullable_side() {
    let left_col = output_column_for_test(1, "l_k", false);
    let right_col = output_column_for_test(2, "r_k", false);
    let children = vec![
        physical_node_with_outputs(vec![left_col.clone()]),
        physical_node_with_outputs(vec![right_col.clone()]),
    ];

    let requested = [left_col, right_col];
    assert!(join_output_columns(JoinKind::LeftSemi, &children, &requested).is_err());
    assert!(
        join_output_columns(JoinKind::LeftOuter, &children, &[])
            .unwrap()
            .is_empty()
    );

    let left_outer = join_output_columns(JoinKind::LeftOuter, &children, &requested)
        .expect("left outer outputs");
    assert_eq!(left_outer.len(), 2);
    assert!(!left_outer[0].value_type.nullable());
    assert!(left_outer[1].value_type.nullable());

    let right_outer = join_output_columns(JoinKind::RightOuter, &children, &requested)
        .expect("right outer outputs");
    assert_eq!(right_outer.len(), 2);
    assert!(right_outer[0].value_type.nullable());
    assert!(!right_outer[1].value_type.nullable());

    let full_outer = join_output_columns(JoinKind::FullOuter, &children, &requested)
        .expect("full outer outputs");
    assert_eq!(full_outer.len(), 2);
    assert!(full_outer[0].value_type.nullable());
    assert!(full_outer[1].value_type.nullable());
}

#[test]
fn extract_join_output_columns_preserve_repeated_occurrences() {
    let shared = output_column_for_test(7, "shared", false);
    let children = vec![
        physical_node_with_outputs(vec![shared.clone()]),
        physical_node_with_outputs(vec![shared.clone()]),
    ];

    let output = join_output_columns(
        JoinKind::Inner,
        &children,
        &[shared.clone(), shared.clone()],
    )
    .expect("join extraction must preserve both input occurrences");
    assert_eq!(output.len(), 2);
    assert_eq!(output[0].column_id, shared.column_id);
    assert_eq!(output[1].column_id, shared.column_id);
}

#[test]
fn extract_scan_output_columns_reject_missing_required_occurrence() {
    let present = output_column_for_test(1, "present", false);
    let Operator::PhysicalScan(mut scan) = scan_op("t") else {
        unreachable!()
    };
    scan.columns = vec![present];
    scan.required_columns = Some(vec![ColumnId::new_for_test(99)]);

    let error = scan
        .output_columns()
        .expect_err("missing scan pruning metadata must fail closed during extraction");
    assert!(error.to_string().contains("has no exact source occurrence"));
}

fn output_column_for_test(id: u32, name: &str, nullable: bool) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, nullable),

        is_internal: false,
    }
}

fn physical_node_with_outputs(output_columns: Vec<OutputColumn>) -> OptimizedOperatorNode {
    OptimizedOperatorNode {
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: output_columns.clone(),
        }),
        children: vec![],
        stats: Statistics::default(),
        explain_stats: OptimizerExplainStats::default(),
        output_columns,
        execution_props: PlanExecutionProps::default(),
    }
}

fn install_empty_logical_props(memo: &mut Memo, groups: &[GroupId]) {
    for &group in groups {
        memo.groups[group].logical_props =
            Some(crate::optimizer::memo::LogicalProperties::new(vec![], 0.0));
    }
}

fn choose_partition_keys(
    arena: &ScalarArena,
    keys: &[PhysicalHashJoinEqCondition],
    winner: &mut Winner,
) -> Result<(), SqlCompileError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        crate::optimizer::test_optimizer_control(),
        CompilePhase::Validate,
    )?;
    winner.partition_keys = crate::optimizer::derive::hash_join::partition_key_bindings(
        arena,
        keys,
        &winner.child_props,
        &winner.child_outputs,
        &mut work,
    )?;
    work.finish()?;
    Ok(())
}

fn make_hash_join_winner_with_shuffle_child_props_for_test() -> (
    Memo,
    GroupId,
    HashMap<(GroupId, PhysicalPropertySet), Winner>,
    PhysicalPropertySet,
) {
    let mut memo = Memo::new();
    let left_key = intern_typed(
        &mut memo.scalars,
        &test_col(10),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let right_key = intern_typed(
        &mut memo.scalars,
        &test_col(20),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let eq_condition = PhysicalHashJoinEqCondition {
        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
        left: left_key,
        right: right_key,
        null_safe: false,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    };
    let left_columns = vec![
        output_column_for_test(10, "a", false),
        output_column_for_test(11, "b", true),
    ];
    let right_columns = vec![
        output_column_for_test(20, "c", false),
        output_column_for_test(21, "d", true),
    ];
    let left = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: left_columns.clone(),
        }),
        children: vec![],
    });
    let right = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: right_columns.clone(),
        }),
        children: vec![],
    });
    let root = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
            join_type: JoinKind::Inner,
            build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
            distribution: JoinDistribution::Unknown,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: vec![eq_condition],
                residual: None,
            },
        }),
        children: vec![left, right],
    });
    let root_columns = [left_columns.clone(), right_columns.clone()].concat();
    for (id, columns) in [
        (left, left_columns),
        (right, right_columns),
        (root, root_columns),
    ] {
        memo.groups[id].logical_props =
            Some(crate::optimizer::memo::LogicalProperties::new(columns, 0.));
    }

    let required = PhysicalPropertySet::gather();
    let left_req = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let right_req = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(20)]),
        ordering: OrderingSpec::Any,
    };
    let root_output = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };

    let mut winners = HashMap::new();
    winners.insert(
        (left, left_req.clone()),
        winner_for_test(
            left,
            0,
            1.0,
            None,
            left_req.clone(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    );
    winners.insert(
        (right, right_req.clone()),
        winner_for_test(
            right,
            0,
            1.0,
            None,
            right_req.clone(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    );
    winners.insert(
        (root, required.clone()),
        winner_for_test(
            root,
            0,
            3.0,
            None,
            root_output,
            PropertyAlternativeKind::ShuffleJoin,
            vec![left_req.clone(), right_req.clone()],
            vec![left_req, right_req],
        ),
    );

    let Operator::PhysicalHashJoin(join) = &memo.groups[root].physical_exprs[0].op else {
        unreachable!()
    };
    choose_partition_keys(
        &memo.scalars,
        join.condition.keys(),
        winners.get_mut(&(root, required.clone())).unwrap(),
    )
    .unwrap();
    (memo, root, winners, required)
}

fn make_enforced_limit_winner_for_test() -> (
    Memo,
    GroupId,
    HashMap<(GroupId, PhysicalPropertySet), Winner>,
    PhysicalPropertySet,
    PhysicalPropertySet,
) {
    let mut memo = Memo::new();
    let child = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let root = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalLimit(LimitOp {
            requires_order: false,
            limit: Some(1),
            offset: None,
            with_ties: false,
        }),
        children: vec![child],
    });
    install_empty_logical_props(&mut memo, &[child, root]);

    let required = PhysicalPropertySet::gather();
    let child_req = PhysicalPropertySet::any();
    let child_output = PhysicalPropertySet::any();
    let pre_enforcer_output = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };

    let mut winners = HashMap::new();
    winners.insert(
        (child, child_req.clone()),
        winner_for_test(
            child,
            0,
            1.0,
            None,
            child_output.clone(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    );
    winners.insert(
        (root, required.clone()),
        winner_for_test(
            root,
            0,
            3.0,
            Some(EnforcerInfo {
                cost_estimate: Default::default(),
                kind: EnforcerKind::Distribution(required.distribution.clone()),
                child_props: pre_enforcer_output.clone(),
            }),
            required.clone(),
            PropertyAlternativeKind::Default,
            vec![child_req],
            vec![child_output],
        ),
    );

    (memo, root, winners, required, pre_enforcer_output)
}

fn make_colocate_hash_join_winner_for_test() -> (
    Memo,
    GroupId,
    HashMap<(GroupId, PhysicalPropertySet), Winner>,
    PhysicalPropertySet,
) {
    let mut memo = Memo::new();
    let left_key = intern_typed(
        &mut memo.scalars,
        &test_col(10),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let right_key = intern_typed(
        &mut memo.scalars,
        &test_col(20),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let eq_condition = PhysicalHashJoinEqCondition {
        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
        left: left_key,
        right: right_key,
        null_safe: false,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    };
    let left = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let right = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let root = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
            join_type: JoinKind::Inner,
            build_side: crate::optimizer::operator::HashJoinBuildSide::Right,
            distribution: JoinDistribution::Colocate,
            condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                keys: vec![eq_condition],
                residual: None,
            },
        }),
        children: vec![left, right],
    });
    install_empty_logical_props(&mut memo, &[left, right, root]);

    let required = PhysicalPropertySet::any();
    let mut winners = HashMap::new();
    for child in [left, right] {
        winners.insert(
            (child, PhysicalPropertySet::any()),
            winner_for_test(
                child,
                0,
                1.0,
                None,
                PhysicalPropertySet::any(),
                PropertyAlternativeKind::Default,
                vec![],
                vec![],
            ),
        );
    }
    winners.insert(
        (root, required.clone()),
        winner_for_test(
            root,
            0,
            3.0,
            None,
            PhysicalPropertySet::any(),
            PropertyAlternativeKind::Default,
            vec![PhysicalPropertySet::any(), PhysicalPropertySet::any()],
            vec![PhysicalPropertySet::any(), PhysicalPropertySet::any()],
        ),
    );

    (memo, root, winners, required)
}

#[test]
fn extract_uses_winner_child_props_instead_of_rederiving() {
    let (mut memo, root, winners, required) =
        make_hash_join_winner_with_shuffle_child_props_for_test();

    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("extract");
    let winner = winners
        .get(&(root, required.clone()))
        .expect("fixture should record root winner");

    assert_eq!(
        plan.execution_props.join_distribution,
        Some(crate::optimizer::optimized_tree::JoinExecutionDistribution::Partitioned)
    );
    assert_eq!(plan.execution_props.child_output_properties.len(), 2);
    assert_eq!(plan.execution_props.output_property, winner.output);
    assert_eq!(
        plan.execution_props.child_output_properties,
        winner.child_outputs
    );
}

#[test]
fn extract_freezes_gathered_hash_join_as_singleton() {
    let (mut memo, root, _, required) = make_hash_join_winner_with_shuffle_child_props_for_test();
    let children = memo.groups[root].physical_exprs[0].children.clone();
    let singleton = PhysicalPropertySet::gather();
    let mut winners = HashMap::new();
    for child in &children {
        winners.insert(
            (*child, singleton.clone()),
            winner_for_test(
                *child,
                0,
                1.0,
                None,
                singleton.clone(),
                PropertyAlternativeKind::Default,
                vec![],
                vec![],
            ),
        );
    }
    winners.insert(
        (root, required.clone()),
        winner_for_test(
            root,
            0,
            3.0,
            None,
            singleton.clone(),
            PropertyAlternativeKind::SingletonJoin,
            vec![singleton.clone(), singleton.clone()],
            vec![singleton.clone(), singleton],
        ),
    );

    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("extract");
    let Operator::PhysicalHashJoin(join) = &plan.op else {
        panic!("expected hash join")
    };
    assert_eq!(join.distribution, JoinDistribution::Singleton);
    assert_eq!(
        plan.execution_props.join_distribution,
        Some(crate::optimizer::optimized_tree::JoinExecutionDistribution::Singleton)
    );
}

#[test]
fn extracted_singleton_outer_expression_join_reaches_one_final_finish() {
    let installation = installation![Identity];

    for (seed, join_type, build_side) in [
        (
            51_u8,
            JoinKind::RightOuter,
            crate::optimizer::operator::HashJoinBuildSide::Left,
        ),
        (
            52_u8,
            JoinKind::FullOuter,
            crate::optimizer::operator::HashJoinBuildSide::Right,
        ),
    ] {
        let mut memo = Memo::new();
        let left_column = OutputColumn {
            column_id: ColumnId(10),
            name: "left_key".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

            is_internal: false,
        };
        let right_column = OutputColumn {
            column_id: ColumnId(20),
            name: "right_key".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

            is_internal: false,
        };
        let left_key = memo.scalars.intern(
            ScalarNode::ColumnRef(left_column.column_id),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        );
        let right_input = memo.scalars.intern(
            ScalarNode::ColumnRef(right_column.column_id),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
        );
        let right_key = memo.scalars.intern(
            ScalarNode::Cast {
                cast_mode: None,
                child: right_input,
                target: DataType::Int64,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        );
        let left = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![left_column.clone()],
            }),
            children: vec![],
        });
        let right = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: vec![right_column.clone()],
            }),
            children: vec![],
        });
        let root = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
                join_type,
                build_side,
                distribution: JoinDistribution::Unknown,
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: vec![PhysicalHashJoinEqCondition {
                        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                        left: left_key,
                        right: right_key,
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }],
                    residual: None,
                },
            }),
            children: vec![left, right],
        });
        memo.groups[left].logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
            vec![left_column.clone()],
            0.0,
        ));
        memo.groups[right].logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
            vec![right_column.clone()],
            0.0,
        ));
        let mut output_left = left_column;
        output_left.value_type = output_left.value_type.with_nullable(true).unwrap();
        let mut output_right = right_column;
        if join_type == JoinKind::FullOuter {
            output_right.value_type = output_right.value_type.with_nullable(true).unwrap();
        }
        memo.groups[root].logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
            vec![output_left, output_right],
            0.0,
        ));

        let singleton = PhysicalPropertySet::gather();
        let required = singleton.clone();
        let mut winners = HashMap::new();
        for child in [left, right] {
            winners.insert(
                (child, singleton.clone()),
                winner_for_test(
                    child,
                    0,
                    1.0,
                    None,
                    singleton.clone(),
                    PropertyAlternativeKind::Default,
                    vec![],
                    vec![],
                ),
            );
        }
        winners.insert(
            (root, required.clone()),
            winner_for_test(
                root,
                0,
                3.0,
                None,
                singleton.clone(),
                PropertyAlternativeKind::SingletonJoin,
                vec![singleton.clone(), singleton.clone()],
                vec![singleton.clone(), singleton],
            ),
        );

        let mut extracted = extract_best(
            &mut memo,
            root,
            &required,
            &winners,
            crate::optimizer::test_optimizer_control(),
        )
        .expect("extract");
        crate::optimizer::optimized_tree::attach_scalar_arena(
            &mut extracted,
            Arc::new(memo.scalars.clone()),
        );
        let physical = crate::planner::optimizer_bridge::to_physical_plan(
            &extracted,
            crate::optimizer::test_optimizer_control(),
        )
        .expect("materialize physical plan");
        let crate::planner::physical::PhysicalPlanKind::HashJoin(join) = &physical.kind else {
            panic!("expected hash join")
        };
        assert_eq!(
            join.execution_mode,
            Some(crate::planner::physical::JoinExecutionMode::Singleton)
        );
        let control = crate::compiler::SqlCompileControl::unbounded();
        let final_plan = crate::planner::distributed::build::lower_final_physical_plan(
            &physical,
            novarocks_physical_plan::PlanVersionId::try_new([seed; 16]).unwrap(),
            novarocks_physical_plan::PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(), // This test authors a statement with throwing disabled.
            &control,
        )
        .expect("lower final physical plan")
        .finish_observed(&control)
        .expect("finish final physical plan exactly once");
        let fragment = final_plan
            .plan()
            .fragments()
            .get(&novarocks_physical_plan::FragmentId::new(0))
            .unwrap();
        let final_root = fragment.nodes().get(&fragment.root()).unwrap();
        assert!(matches!(
            final_root.kind,
            novarocks_physical_plan::NodeKind::HashJoin {
                distribution: novarocks_physical_plan::JoinDistribution::Singleton,
                ..
            }
        ));
    }
}

#[test]
fn extract_preserves_pre_enforcer_execution_output_property() {
    let (mut memo, root, winners, required, pre_enforcer_output) =
        make_enforced_limit_winner_for_test();

    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("extract");

    assert_eq!(plan.execution_props.output_property, required);
    assert_eq!(
        plan.execution_props.child_output_properties,
        vec![pre_enforcer_output.clone()]
    );
    assert_eq!(
        plan.children[0].execution_props.output_property,
        pre_enforcer_output
    );
}

#[test]
fn extract_freezes_inner_and_enforcer_explain_stats_from_winner() {
    let (mut memo, root, mut winners, required, _) = make_enforced_limit_winner_for_test();
    let winner = winners
        .get_mut(&(root, required.clone()))
        .expect("fixture should record root winner");
    winner.cost_estimate = crate::optimizer::statistics::CostEstimate {
        cpu_cost: 30.25,
        memory_cost: 14.0,
        network_cost: 7.0,
        ..Default::default()
    };
    winner.operator_cost_estimate = crate::optimizer::statistics::CostEstimate {
        cpu_cost: 11.0,
        memory_cost: 2.0,
        network_cost: 0.0,
        ..Default::default()
    };
    winner.enforcers[0].cost_estimate = crate::optimizer::statistics::CostEstimate {
        cpu_cost: 0.0,
        memory_cost: 0.0,
        network_cost: 7.0,
        ..Default::default()
    };

    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("extract");

    let selected = plan.explain_stats.estimate_facts.root.as_ref().unwrap();
    assert_eq!(selected.cost.cpu_cost, 30.25);
    assert_eq!(selected.cost.network_cost, 7.);
    assert_eq!(selected.max_memory, None);
    assert!(plan.children[0].explain_stats.estimate_facts.root.is_none());
    assert_eq!(
        plan.explain_stats
            .cost_estimate
            .as_ref()
            .expect("enforcer explain cost")
            .network_cost,
        7.0
    );
    assert_eq!(
        plan.children[0]
            .explain_stats
            .cost_estimate
            .as_ref()
            .expect("inner explain cost")
            .cpu_cost,
        11.0
    );
}

#[test]
fn scan_cumulative_cost_ends_below_the_enforced_exchange() {
    use crate::optimizer::statistics::CostEstimate;
    let mut memo = Memo::new();
    let root = memo.new_group(MExpr {
        id: 0,
        op: scan_op("orders"),
        children: vec![],
    });
    memo.groups[root].logical_props =
        Some(crate::optimizer::memo::LogicalProperties::new(vec![], 4.75));
    let required = PhysicalPropertySet::gather();
    let mut winner = winner_for_test(
        root,
        0,
        98.,
        Some(EnforcerInfo {
            kind: EnforcerKind::Distribution(required.distribution.clone()),
            child_props: PhysicalPropertySet::any(),
            cost_estimate: CostEstimate {
                network_cost: 23.5,
                ..Default::default()
            },
        }),
        required.clone(),
        PropertyAlternativeKind::Default,
        vec![],
        vec![],
    );
    winner.operator_cumulative_cost = CostEstimate {
        cpu_cost: 8.125,
        memory_cost: 0.,
        network_cost: 0.,
        ..Default::default()
    };
    winner.cost_estimate = CostEstimate {
        cpu_cost: 8.125,
        memory_cost: 13.,
        network_cost: 23.5,
        ..Default::default()
    };
    let winners = HashMap::from([((root, required.clone()), winner)]);
    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let query = plan.explain_stats.estimate_facts.root.as_ref().unwrap();
    assert_eq!(query.cost.network_cost, 23.5);
    assert_eq!(query.max_memory, None);
    assert!(plan.explain_stats.estimate_facts.scan.is_none());
    let scan = plan.children[0]
        .explain_stats
        .estimate_facts
        .scan
        .as_ref()
        .unwrap();
    assert_eq!(scan.rows, Some(4.75));
    assert_eq!(scan.cost.cpu_cost, 8.125);
    assert_eq!(scan.cost.network_cost, 0.);
    assert_eq!(scan.max_memory, Some(0.));
}

#[test]
fn reordered_join_keeps_its_inner_cost_separate_from_the_selected_root() {
    let (mut memo, root, mut winners, required) = make_colocate_hash_join_winner_for_test();
    memo.reordered_joins.insert(root);
    let winner = winners.get_mut(&(root, required.clone())).unwrap();
    winner.operator_cost_estimate.cpu_cost = 3.;
    winner.operator_cumulative_cost.cpu_cost = 11.;
    winner.cost_estimate.cpu_cost = 14.;
    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let display = &plan.explain_stats;
    assert_eq!(display.cost_estimate.as_ref().unwrap().cpu_cost, 3.);
    assert_eq!(display.reorder_cost.as_ref().unwrap().cpu_cost, 11.);
    assert_eq!(
        display.estimate_facts.root.as_ref().unwrap().cost.cpu_cost,
        14.
    );
}

#[test]
fn extract_keeps_colocate_hash_join_distribution_when_default_metadata() {
    let (mut memo, root, winners, required) = make_colocate_hash_join_winner_for_test();

    let plan = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("extract");

    let Operator::PhysicalHashJoin(join) = &plan.op else {
        panic!("expected hash join");
    };
    assert_eq!(join.distribution, JoinDistribution::Colocate);
    assert_eq!(plan.execution_props.join_distribution, None);
}

#[test]
fn extract_rejects_winner_child_prop_arity_mismatch() {
    let mut memo = Memo::new();
    let child = memo.new_group(MExpr {
        id: 0,
        op: scan_op("child"),
        children: vec![],
    });
    let root = memo.new_group(MExpr {
        id: 1,
        op: Operator::PhysicalLimit(LimitOp {
            requires_order: false,
            limit: Some(1),
            offset: None,
            with_ties: false,
        }),
        children: vec![child],
    });
    install_empty_logical_props(&mut memo, &[child, root]);

    let required = PhysicalPropertySet::any();
    let mut winners = HashMap::new();
    winners.insert(
        (child, PhysicalPropertySet::any()),
        winner_for_test(
            child,
            0,
            1.0,
            None,
            PhysicalPropertySet::any(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    );
    winners.insert(
        (root, required.clone()),
        winner_for_test(
            root,
            0,
            2.0,
            None,
            PhysicalPropertySet::any(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    );

    let err = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect_err("extract should reject missing child properties");
    assert!(
        err.to_string().contains("child_props")
            && err.to_string().contains("expected 1")
            && err.to_string().contains("got 0"),
        "unexpected error: {err}"
    );
}

#[test]
fn extract_rejects_selected_group_without_logical_properties() {
    let mut memo = Memo::new();
    let root = memo.new_group(MExpr {
        id: 0,
        op: Operator::PhysicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    });
    let required = PhysicalPropertySet::any();
    let winners = HashMap::from([(
        (root, required.clone()),
        winner_for_test(
            root,
            0,
            1.0,
            None,
            required.clone(),
            PropertyAlternativeKind::Default,
            vec![],
            vec![],
        ),
    )]);

    let error = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .expect_err("a selected group without logical properties must fail closed");
    assert!(
        error
            .to_string()
            .contains("group 0 has no logical properties"),
        "unexpected error: {error}"
    );
}

#[test]
fn sort_enforcer_binds_exact_child_output_type_and_nullability() {
    let mut arena = ScalarArena::new();
    let column = OutputColumn {
        column_id: ColumnId(42),
        name: "nullable_decimal".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            DataType::Decimal128(18, 4),
            true,
        ),

        is_internal: false,
    };
    let ordering = OrderingSpec::Required(vec![crate::optimizer::property::SortKey {
        column: column.column_id,
        asc: false,
        nulls_first: true,
    }]);

    let keys = ordering_spec_to_sort_keys(
        &mut arena,
        &ordering,
        &[column],
        crate::optimizer::test_optimizer_control(),
    )
    .expect("exact child output should bind the sort enforcer key");

    assert_eq!(keys.len(), 1);
    assert_eq!(arena.data_type(keys[0].expr), &DataType::Decimal128(18, 4));
    assert!(arena.nullable(keys[0].expr));
    assert!(!keys[0].asc);
    assert!(keys[0].nulls_first);
}

#[test]
fn sort_enforcer_rejects_key_absent_from_exact_child_outputs() {
    let mut arena = ScalarArena::new();
    let ordering = OrderingSpec::Required(vec![crate::optimizer::property::SortKey {
        column: ColumnId(42),
        asc: true,
        nulls_first: false,
    }]);

    let error = ordering_spec_to_sort_keys(
        &mut arena,
        &ordering,
        &[],
        crate::optimizer::test_optimizer_control(),
    )
    .expect_err("an absent sort key must fail closed");

    assert!(
        error.to_string().contains("ColumnId(42)") && error.to_string().contains("absent"),
        "unexpected error: {error}"
    );
}

#[test]
fn sort_enforcer_actual_insertion_retains_full_source_and_typed_control_failure() {
    use novarocks_scalar_types::{CompileControlError, FunctionValueType, ValueLogicalType};
    struct RefusePositive(CompileControlError, std::sync::Mutex<Vec<u32>>);
    impl PureCompileControl for RefusePositive {
        fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            self.1.lock().unwrap().push(units);
            if units > 0 {
                Err(self.0.clone())
            } else {
                Ok(())
            }
        }
    }
    let column = OutputColumn {
        column_id: ColumnId(77),
        name: "json_source".to_string(),
        value_type: FunctionValueType::try_from_legacy_declared_projection(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .expect("valid temporary legacy value projection"),
        is_internal: false,
    };
    let ordering = OrderingSpec::Required(vec![crate::optimizer::property::SortKey {
        column: column.column_id,
        asc: true,
        nulls_first: false,
    }]);
    let mut arena = ScalarArena::new();
    let keys = ordering_spec_to_sort_keys(
        &mut arena,
        &ordering,
        std::slice::from_ref(&column),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    assert_eq!(arena.value_type(keys[0].expr), &column.value_type);
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let mut arena = ScalarArena::new();
        let control = RefusePositive(error.clone(), Default::default());
        let failure = ordering_spec_to_sort_keys(
            &mut arena,
            &ordering,
            std::slice::from_ref(&column),
            &control,
        )
        .unwrap_err();
        assert_eq!(failure, SqlCompileError::from(error));
        assert!(
            control
                .1
                .lock()
                .unwrap()
                .last()
                .is_some_and(|units| *units > 0)
        );
        let keys = ordering_spec_to_sort_keys(
            &mut arena,
            &ordering,
            std::slice::from_ref(&column),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let expected = ScalarArena::new().intern(
            ScalarNode::ColumnRef(column.column_id),
            column.value_type.clone(),
        );
        assert_eq!(keys[0].expr, expected);
    }
}

#[test]
fn extraction_binds_one_or_both_partition_keys_from_child_outputs() {
    for actual in [[11, 20], [10, 21], [11, 21]] {
        let (mut memo, root, mut winners, required) =
            make_hash_join_winner_with_shuffle_child_props_for_test();
        let root_key = (root, required.clone());
        let children = memo.groups[root].physical_exprs[0].children.clone();
        for (side, id) in actual.into_iter().enumerate() {
            let mut delivered = winners[&root_key].child_props[side].clone();
            let request = delivered.clone();
            delivered.distribution = DistributionSpec::shuffle_join([ColumnId(id)]);
            winners.get_mut(&(children[side], request)).unwrap().output = delivered.clone();
            winners.get_mut(&root_key).unwrap().child_outputs[side] = delivered;
        }
        winners.get_mut(&root_key).unwrap().output = winners[&root_key].child_outputs[0].clone();
        let Operator::PhysicalHashJoin(join) = &memo.groups[root].physical_exprs[0].op else {
            unreachable!()
        };
        choose_partition_keys(
            &memo.scalars,
            join.condition.keys(),
            winners.get_mut(&root_key).unwrap(),
        )
        .unwrap();
        let plan = extract_best(
            &mut memo,
            root,
            &required,
            &winners,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let Operator::PhysicalHashJoin(join) = &plan.op else {
            unreachable!()
        };
        let key = &join.condition.keys()[0];
        for (operand, id) in [key.left, key.right].into_iter().zip(actual) {
            assert_eq!(
                crate::optimizer::derive::scalar_expr_to_column_id(&memo.scalars, operand),
                Some(ColumnId(id))
            );
            assert_eq!(
                memo.scalars.value_type(operand),
                &output_column_for_test(id, "", id % 10 == 1).value_type
            );
        }
        let Operator::PhysicalHashJoin(original) = &memo.groups[root].physical_exprs[0].op else {
            unreachable!()
        };
        let key = &original.condition.keys()[0];
        assert_eq!(
            [key.left, key.right]
                .map(|op| crate::optimizer::derive::scalar_expr_to_column_id(&memo.scalars, op)),
            [Some(ColumnId(10)), Some(ColumnId(20))]
        );
    }
}

#[test]
fn partition_keys_keep_comparison_facts_repeated_occurrences_and_private_columns() {
    use crate::optimizer::property::HashSource;
    use novarocks_scalar_types::JoinKeyMatch;
    let (mut memo, root, mut winners, required) =
        make_hash_join_winner_with_shuffle_child_props_for_test();
    let winner = winners.get_mut(&(root, required)).unwrap();
    let Operator::PhysicalHashJoin(join) = &memo.groups[root].physical_exprs[0].op else {
        unreachable!()
    };
    let first = join.condition.keys()[0].clone();
    let control = crate::optimizer::test_optimizer_control();
    let mut second = first.clone();
    second.left = intern_typed(&mut memo.scalars, &test_col(11), control).unwrap();
    second.right = intern_typed(&mut memo.scalars, &test_col(21), control).unwrap();
    second.null_safe = true;
    second.facts.runtime_filter_eligible = false;
    second.match_relation = JoinKeyMatch::IeeeFloat;
    let layout = |ids: [u32; 2]| PhysicalPropertySet {
        distribution: DistributionSpec::HashPartitioned {
            cols: ids.map(ColumnId).to_vec(),
            source: HashSource::ShuffleJoin,
        },
        ordering: OrderingSpec::Any,
    };
    let inputs = [[10, 11], [20, 21]].map(|ids| {
        physical_node_with_outputs(
            ids.into_iter()
                .map(|id| output_column_for_test(id, "", false))
                .collect(),
        )
    });
    for (left, right, private) in [
        ([11, 10], [21, 20], false),
        ([10, 11], [20, 20], false),
        ([10, 11], [20, 21], true),
    ] {
        let mut keys = [first.clone(), second.clone()];
        if right[0] == right[1] {
            keys[1].right = first.right;
        }
        if private {
            keys[1].facts.private_left = Some(ColumnId(11));
        }
        winner.child_props = vec![layout(left), layout(right)];
        winner.child_outputs = winner.child_props.clone();
        choose_partition_keys(&memo.scalars, &keys, winner).unwrap();
        bind_partitioned_keys(&mut memo.scalars, &mut keys, winner, &inputs, control).unwrap();
        for (i, key) in keys.iter().enumerate() {
            let is_second = left[i] == 11;
            assert_eq!(
                crate::optimizer::derive::scalar_expr_to_column_id(&memo.scalars, key.left),
                Some(ColumnId(left[i]))
            );
            assert_eq!(
                crate::optimizer::derive::scalar_expr_to_column_id(&memo.scalars, key.right),
                Some(ColumnId(right[i]))
            );
            assert_eq!(key.null_safe, is_second);
            assert_eq!(key.facts.runtime_filter_eligible, !is_second);
            assert_eq!(
                key.facts.private_left,
                (is_second && private).then_some(ColumnId(11))
            );
            assert_eq!(
                key.match_relation,
                if is_second {
                    second.match_relation
                } else {
                    first.match_relation
                }
            );
        }
    }
}

#[test]
fn extraction_reports_unmatched_comparisons_and_missing_replacements_at_the_key_position() {
    let (mut memo, root, mut winners, required) =
        make_hash_join_winner_with_shuffle_child_props_for_test();
    let winner = winners.get_mut(&(root, required)).unwrap();
    let Operator::PhysicalHashJoin(join) = &memo.groups[root].physical_exprs[0].op else {
        unreachable!()
    };
    let mut keys = join.condition.keys().to_vec();
    let inputs = [
        physical_node_with_outputs(vec![output_column_for_test(10, "a", false)]),
        physical_node_with_outputs(vec![output_column_for_test(20, "b", false)]),
    ];
    winner.child_outputs[0].distribution = DistributionSpec::shuffle_join([ColumnId(12)]);
    choose_partition_keys(&memo.scalars, &keys, winner).unwrap();
    let control = crate::optimizer::test_optimizer_control();
    let err =
        bind_partitioned_keys(&mut memo.scalars, &mut keys, winner, &inputs, control).unwrap_err();
    assert!(err.to_string().contains("Partition key 0 column"));
    winner.child_props[0] = winner.child_outputs[0].clone();
    let err = choose_partition_keys(&memo.scalars, &keys, winner).unwrap_err();
    assert!(err.to_string().contains("comparison for partition key 0"));
}

#[test]
fn explicit_ordering_sorts_the_full_prefix_after_the_exchange() {
    let (mut memo, root, mut winners, gather, original) = make_enforced_limit_winner_for_test();
    let mut winner = winners.remove(&(root, gather)).unwrap();
    let exchanged = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
        ordering: OrderingSpec::Any,
    };
    let required = PhysicalPropertySet {
        ordering: OrderingSpec::Required(
            [9, 10, 11]
                .map(|id| crate::optimizer::property::SortKey {
                    column: ColumnId(id),
                    asc: true,
                    nulls_first: id != 11,
                })
                .to_vec(),
        ),
        distribution: exchanged.distribution.clone(),
    };
    for group in &mut memo.groups {
        group.logical_props = Some(crate::optimizer::memo::LogicalProperties::new(
            [9, 10, 11]
                .map(|id| output_column_for_test(id, "key", true))
                .to_vec(),
            1.0,
        ));
    }
    winner.enforcers[0].kind = EnforcerKind::Distribution(exchanged.distribution.clone());
    winner.enforcers[0].cost_estimate.network_cost = 19.;
    winner.enforcers.push(EnforcerInfo {
        child_props: exchanged.clone(),
        kind: EnforcerKind::Sort(required.ordering.clone()),
        cost_estimate: crate::optimizer::statistics::CostEstimate {
            cpu_cost: 7.,
            ..Default::default()
        },
    });
    winner.output = required.clone();
    winners.insert((root, required.clone()), winner);
    let sort = extract_best(
        &mut memo,
        root,
        &required,
        &winners,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let Operator::PhysicalSort(op) = &sort.op else {
        panic!("expected sort")
    };
    assert_eq!(op.items.len(), 3);
    assert!(op.analytic_partition_exprs.is_empty());
    assert_eq!(sort.execution_props.output_property, required);
    assert_eq!(
        sort.execution_props.child_output_properties,
        std::slice::from_ref(&exchanged)
    );
    assert_eq!(
        sort.explain_stats.cost_estimate.as_ref().unwrap().cpu_cost,
        7.
    );
    let exchange = &sort.children[0];
    assert!(matches!(exchange.op, Operator::PhysicalDistribution(_)));
    assert_eq!(exchange.execution_props.output_property, exchanged);
    assert_eq!(exchange.execution_props.child_output_properties, [original]);
    assert_eq!(
        exchange
            .explain_stats
            .cost_estimate
            .as_ref()
            .unwrap()
            .network_cost,
        19.
    );
}

#[test]
fn extraction_preserves_order_policy_before_and_after_an_enforcer() {
    for (split, convert) in [(true, false), (false, true)] {
        let (mut memo, root, winners, required, _) = make_enforced_limit_winner_for_test();
        memo.order_policy.split = split;
        memo.order_policy.convert = convert;
        let node = extract_best(
            &mut memo,
            root,
            &required,
            &winners,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        for stage in [&node, &node.children[0]] {
            let policy = stage.execution_props.order_policy;
            assert_eq!(policy.split, split);
            assert_eq!(policy.can_convert(Some(1), None), convert);
        }
    }
}
