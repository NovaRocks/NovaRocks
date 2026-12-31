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
use super::fixtures::{column_ref, finish_for_test, hash_join, literal_bool, redistribute};
use crate::analysis::ProjectItem;
use crate::planner::payload::PlanProjectNode;
use novarocks_physical_plan::{NodeKind, ValueOrigin};

#[test]
fn semi_and_anti_hash_joins_preserve_either_partitioned_build_side() {
    use crate::common::JoinKind;
    for (kind, build_side) in [
        JoinKind::LeftSemi,
        JoinKind::LeftAnti,
        JoinKind::RightSemi,
        JoinKind::RightAnti,
    ]
    .into_iter()
    .flat_map(|kind| {
        [
            PhysicalHashJoinBuildSide::Left,
            PhysicalHashJoinBuildSide::Right,
        ]
        .map(|side| (kind, side))
    }) {
        let left = column(1, "left_key", DataType::Int64, false);
        let right = column(2, "right_key", DataType::Int64, false);
        let visible = match kind {
            JoinKind::LeftSemi | JoinKind::LeftAnti => left.clone(),
            _ => right.clone(),
        };
        let hash_join = hash_join(
            kind,
            build_side,
            SqlJoinDistribution::Shuffle,
            Some(JoinExecutionMode::Partitioned),
            redistribute(
                values(vec![left.clone()], vec![vec![literal_int(1)]]),
                RedistributeMode::Hash {
                    cols: vec![left.column_id],
                    source: crate::planner::physical::HashSource::ShuffleJoin,
                },
            ),
            redistribute(
                values(vec![right.clone()], vec![vec![literal_int(1)]]),
                RedistributeMode::Hash {
                    cols: vec![right.column_id],
                    source: crate::planner::physical::HashSource::ShuffleJoin,
                },
            ),
            vec![visible],
        );
        let final_plan = finish_for_test(&hash_join).unwrap();
        let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
        let root = fragment.nodes().get(&fragment.root()).unwrap();
        let NodeKind::HashJoin {
            kind: lowered,
            build_side: lowered_side,
            null_extended,
            ..
        } = &root.kind
        else {
            panic!("expected hash join")
        };
        assert_eq!(*lowered, kind.physical());
        assert_eq!(*lowered_side, build_side.physical(), "{kind:?}");
        assert!(null_extended.is_empty());
        assert_eq!(root.output.columns.len(), 1);
    }
}

#[test]
fn right_outer_join_null_extends_the_target_for_either_build() {
    for side in [
        PhysicalHashJoinBuildSide::Left,
        PhysicalHashJoinBuildSide::Right,
    ] {
        assert_right_outer_join_null_extends_the_target(side);
    }
}

fn assert_right_outer_join_null_extends_the_target(side: PhysicalHashJoinBuildSide) {
    let target = column(1, "target_key", DataType::Int64, false);
    let source = column(2, "source_key", DataType::Int64, false);
    let nullable_target = column(1, "target_key", DataType::Int64, true);
    let joined = hash_join(
        crate::common::JoinKind::RightOuter,
        side,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        values(vec![target], Vec::new()),
        values(
            vec![source.clone()],
            vec![vec![literal_int(7)], vec![literal_int(7)]],
        ),
        vec![nullable_target, source],
    );
    let plan = finish_for_test(&joined).unwrap();
    let fragment = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::HashJoin {
        kind,
        build_side,
        null_extended,
        ..
    } = &root.kind
    else {
        panic!("expected hash join")
    };
    assert_eq!(*kind, ContractJoinKind::RightOuter);
    assert_eq!(*build_side, side.physical());
    assert_eq!(null_extended.len(), 1);
    assert_eq!(root.output.columns.len(), 2);
    assert_eq!(root.output.columns[0], null_extended[0]);
    assert!(fragment.values()[&root.output.columns[0]].ty.nullable());
    assert!(!fragment.values()[&root.output.columns[1]].ty.nullable());
    assert!(
        matches!(fragment.values()[&null_extended[0]].origin, ValueOrigin::NullExtended { node, .. } if node == root.id)
    );
    assert!(plan.runtime_filters().is_empty());
}

#[test]
fn left_outer_hash_join_defines_a_new_nullable_right_value() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let nullable_right = column(2, "right_key", DataType::Int64, true);
    let hash_join = hash_join(
        crate::common::JoinKind::LeftOuter,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        redistribute(
            values(vec![right], vec![vec![literal_int(1)]]),
            RedistributeMode::Broadcast,
        ),
        vec![left, nullable_right],
    );
    let final_plan = finish_for_test(&hash_join).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::HashJoin { null_extended, .. } = &root.kind else {
        panic!("expected hash join")
    };
    assert_eq!(null_extended.len(), 1);
    let definition = fragment.values().get(&null_extended[0]).unwrap();
    assert!(definition.ty.nullable());
    assert!(matches!(
        definition.origin,
        ValueOrigin::NullExtended { node, .. } if node == root.id
    ));
}

#[test]
fn late_case_and_cast_preserve_outer_join_source_nullability() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let nullable_right = column(2, "right_key", DataType::Int64, true);
    let joined = hash_join(
        crate::common::JoinKind::LeftOuter,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Broadcast,
        Some(JoinExecutionMode::Broadcast),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        redistribute(
            values(vec![right.clone()], vec![vec![literal_int(2)]]),
            RedistributeMode::Broadcast,
        ),
        vec![left, nullable_right],
    );
    for kind in [
        ExprKind::Case {
            ieee_float_equality: false,
            operand: None,
            when_then: (vec![(literal_bool(true), column_ref(&right))]).into(),
            else_expr: Some(novarocks_sql_parser::ast::AstBox::new(literal_int(0))),
        },
        ExprKind::Cast {
            cast_mode: None,
            expr: novarocks_sql_parser::ast::AstBox::new(column_ref(&right)),
            target: DataType::Int64,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
    ] {
        // This authored expression predates physical null extension.
        let output = column(3, "answer", DataType::Int64, false);
        let project = PhysicalPlanNode {
            kind: PhysicalPlanKind::Project(PlanProjectNode {
                items: vec![ProjectItem {
                    expr: TypedExpr {
                        kind,
                        value_type: output.value_type.clone(),
                    },
                    output_name: output.name.clone(),
                    output_column_id: output.column_id,
                }],
                output_qualifier: None,
            }),
            children: vec![joined.clone()],
            output_columns: vec![output],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        };
        let final_plan = finish_for_test(&project).unwrap();
        let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
        let root = fragment.nodes().get(&fragment.root()).unwrap();
        let actual = fragment.values().get(&root.output.columns[0]).unwrap();
        assert_eq!(actual.ty.data_type().clone(), DataType::Int64);
        assert!(actual.ty.nullable());
        assert!(final_plan.result_port().unwrap().fields[0].ty.nullable());
        novarocks_physical_plan::validate_plan(&final_plan).unwrap();
    }
}
