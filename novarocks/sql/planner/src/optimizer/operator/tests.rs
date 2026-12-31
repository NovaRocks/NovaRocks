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

//! Inspect the representation of aggregate stages on optimizer operators.

use super::*;
use crate::analysis::{OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::ScalarArena;

use crate::planner::optimizer_bridge::scalar::intern_typed;

#[test]
fn hash_join_build_side_is_a_closed_planner_decision() {
    for kind in [
        JoinKind::RightOuter,
        JoinKind::RightSemi,
        JoinKind::RightAnti,
    ] {
        assert_eq!(
            default_hash_join_build_side(kind),
            Some(HashJoinBuildSide::Left)
        );
    }
    for kind in [
        JoinKind::Inner,
        JoinKind::LeftOuter,
        JoinKind::FullOuter,
        JoinKind::LeftSemi,
        JoinKind::LeftAnti,
        JoinKind::NullAwareLeftAnti,
    ] {
        assert_eq!(
            default_hash_join_build_side(kind),
            Some(HashJoinBuildSide::Right)
        );
    }
    assert_eq!(default_hash_join_build_side(JoinKind::Cross), None);
}

#[test]
fn only_joins_with_one_preserved_side_offer_it_as_the_build() {
    use HashJoinBuildSide::{Left, Right};
    for (kind, preserved) in [
        (JoinKind::LeftOuter, Some(Left)),
        (JoinKind::LeftSemi, Some(Left)),
        (JoinKind::LeftAnti, Some(Left)),
        (JoinKind::RightOuter, Some(Right)),
        (JoinKind::RightSemi, Some(Right)),
        (JoinKind::RightAnti, Some(Right)),
        (JoinKind::Inner, None),
        (JoinKind::FullOuter, None),
        (JoinKind::NullAwareLeftAnti, None),
        (
            JoinKind::LeftMark {
                nullable: true,
                mark: ColumnId::new_for_test(1),
            },
            None,
        ),
        (
            JoinKind::LeftMark {
                nullable: false,
                mark: ColumnId::new_for_test(1),
            },
            None,
        ),
        (JoinKind::Cross, None),
    ] {
        assert_eq!(preserved_hash_join_build_side(kind), preserved, "{kind:?}");
    }
}

fn output_column(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),

        is_internal: false,
    }
}

fn col_ref(id: u32, name: &str) -> TypedExpr {
    TypedExpr {
        kind: crate::analysis::ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id),
            qualifier: Some("t".to_string()),
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    }
}

fn scalar_col_ref(arena: &mut ScalarArena, id: u32, name: &str) -> ScalarId {
    intern_typed(
        arena,
        &col_ref(id, name),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

fn count_call(arena: &mut ScalarArena) -> ScalarAggregateSpec {
    ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(3),
        name: "count".to_string(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![scalar_col_ref(arena, 2, "v")],
            vec![],
            crate::functions::test_resolved_aggregate(
                "count",
                &[arrow::datatypes::DataType::Int64],
                false,
            ),
        ),
    }
}

fn aggregate_spec(id: u32, name: &str) -> ScalarAggregateSpec {
    ScalarAggregateSpec {
        output_column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![],
            vec![],
            crate::functions::test_resolved_aggregate(
                name,
                if name == "count" {
                    &[]
                } else {
                    &[arrow::datatypes::DataType::Int64]
                },
                false,
            ),
        ),
    }
}

#[test]
fn single_constructor_sets_unsplit_single_metadata() {
    let mut arena = ScalarArena::new();
    let group_by = vec![scalar_col_ref(&mut arena, 1, "k")];
    let aggregates = vec![count_call(&mut arena)];
    let output_columns = vec![output_column(1, "k"), output_column(3, "count(v)")];
    let output_layout = AggregateOutputLayout::new(
        output_columns
            .iter()
            .take(group_by.len())
            .cloned()
            .collect(),
        output_columns
            .iter()
            .skip(group_by.len())
            .cloned()
            .collect(),
    );
    let op = LogicalAggregateOp::single(group_by, aggregates, output_layout, output_columns);
    assert_eq!(op.stage, AggStage::Single);
    assert_eq!(op.stage.to_physical_mode(), AggMode::Single);
    assert_eq!(op.state_inputs, vec![None]);
    assert!(!op.is_split);
}

#[test]
fn staged_constructor_preserves_state_inputs_and_split_marker() {
    assert_eq!(AggStage::Local.to_physical_mode(), AggMode::Local);

    let mut arena = ScalarArena::new();
    let group_by = vec![scalar_col_ref(&mut arena, 1, "k")];
    let aggregates = vec![count_call(&mut arena)];
    let output_columns = vec![output_column(1, "k"), output_column(3, "count(v)")];
    let output_layout = AggregateOutputLayout::new(
        output_columns
            .iter()
            .take(group_by.len())
            .cloned()
            .collect(),
        output_columns
            .iter()
            .skip(group_by.len())
            .cloned()
            .collect(),
    );
    let op = LogicalAggregateOp::staged(
        AggStage::Global,
        group_by,
        aggregates,
        output_layout,
        output_columns,
        vec![Some(ColumnId(3))],
        true,
    );
    assert_eq!(op.stage, AggStage::Global);
    assert_eq!(op.stage.to_physical_mode(), AggMode::Global);
    assert_eq!(op.state_inputs, vec![Some(ColumnId(3))]);
    assert!(op.is_split);
}

#[test]
fn aggregate_output_layout_rejects_duplicate_spec_output_id() {
    let layout = AggregateOutputLayout::new(
        vec![],
        vec![output_column(11, "sum_a"), output_column(12, "count_b")],
    );

    let err = layout
        .validate_aggregate_calls(&[aggregate_spec(11, "sum"), aggregate_spec(11, "count")], 2)
        .unwrap_err();

    assert_eq!(err, "duplicate ScalarAggregateSpec output_column_id 11");
}

#[test]
fn aggregate_output_layout_rejects_unset_layout_output_id() {
    let mut output = output_column(11, "sum_a");
    output.column_id = ColumnId::UNSET;
    let layout = AggregateOutputLayout::new(vec![], vec![output]);

    let err = layout
        .validate_aggregate_calls(&[aggregate_spec(11, "sum")], 1)
        .unwrap_err();

    assert_eq!(
        err,
        "AggregateOutputLayout.aggregate_columns[0] must carry column_id"
    );
}

#[test]
fn aggregate_output_layout_rejects_duplicate_layout_output_id() {
    let layout = AggregateOutputLayout::new(
        vec![],
        vec![
            output_column(11, "sum_a"),
            output_column(11, "sum_a_duplicate"),
        ],
    );

    let err = layout
        .validate_aggregate_calls(&[aggregate_spec(11, "sum"), aggregate_spec(12, "count")], 2)
        .unwrap_err();

    assert_eq!(err, "duplicate aggregate output column id 11");
}

#[test]
fn aggregate_output_layout_rejects_positional_mismatch() {
    let layout = AggregateOutputLayout::new(
        vec![],
        vec![output_column(12, "count_b"), output_column(11, "sum_a")],
    );

    let err = layout
        .validate_aggregate_calls(&[aggregate_spec(11, "sum"), aggregate_spec(12, "count")], 2)
        .unwrap_err();

    assert_eq!(
        err,
        "aggregate output layout mismatch at index 0: spec id 11 != layout id 12"
    );
}
