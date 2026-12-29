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

//! Check pattern matching against internal operator kinds.

use super::{OpKind, Pattern, op_kind, pattern_root_matches};
use std::collections::HashSet;

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::{ApplyKind, ImvVersionRef, JoinKind, LiteralValue, OutputColumn};
use crate::optimizer::operator::{
    AggregateOutputLayout, ApplyOp, AssertOneRowOp, CTEAnchorOp, CTEConsumeOp, CTEProduceOp,
    ExceptOp, FilterOp, GenerateSeriesOp, ImvDeltaOp, ImvVersionOp, IntersectOp, LimitOp,
    LogicalAggregateOp, LogicalJoinOp, Operator, ProjectOp, RepeatOp, ScanOp, SortOp,
    TableFunctionOp, TopNOp, TopNPhase, UnionOp, ValuesOp, WindowOp,
};
use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarId, ScalarNode};
use crate::planner::table::TableDef;

fn bool_literal_scalar(arena: &mut ScalarArena) -> ScalarId {
    arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Bool(true))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    )
}

fn output_column(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn scan_op() -> ScanOp {
    ScanOp {
        database: "db".into(),
        table: TableDef {
            name: "t".into(),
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
    }
}

#[test]
fn op_kind_covers_rbo_logical_variants() {
    let mut arena = ScalarArena::new();
    let scalar = bool_literal_scalar(&mut arena);
    let cases = vec![
        (
            Operator::LogicalFilter(FilterOp { predicate: scalar }),
            OpKind::Filter,
        ),
        (
            Operator::LogicalAggregate(LogicalAggregateOp::single(
                vec![],
                vec![],
                AggregateOutputLayout::new(vec![], vec![]),
                vec![],
            )),
            OpKind::Aggregate,
        ),
        (
            Operator::LogicalWindow(WindowOp {
                planning: Default::default(),
                owns_sort: false,
                window_exprs: vec![],
                output_columns: vec![],
            }),
            OpKind::Window,
        ),
        (
            Operator::LogicalIntersect(IntersectOp {
                all: false,
                output_columns: vec![],
                child_output_columns: vec![],
            }),
            OpKind::Intersect,
        ),
        (
            Operator::LogicalExcept(ExceptOp {
                all: false,
                output_columns: vec![],
                child_output_columns: vec![],
            }),
            OpKind::Except,
        ),
        (
            Operator::LogicalValues(ValuesOp {
                rows: vec![],
                columns: vec![],
            }),
            OpKind::Values,
        ),
        (
            Operator::LogicalGenerateSeries(GenerateSeriesOp {
                start: 1,
                end: 3,
                step: 1,
                column_name: "x".to_string(),
                alias: None,
                output_column_id: ColumnId::new_for_test(1),
            }),
            OpKind::GenerateSeries,
        ),
        (
            Operator::LogicalTableFunction(TableFunctionOp {
                function_name: "unnest".to_string(),
                args: vec![],
                binding: crate::optimizer::scalar::test_table_binding(
                    &ScalarArena::new(),
                    "unnest",
                    &[],
                    &[],
                ),
                output_columns: vec![],
                alias: None,
                ordinality: None,
                is_left_join: false,
            }),
            OpKind::TableFunction,
        ),
        (
            Operator::LogicalRepeat(RepeatOp {
                repeat_column_ref_list: vec![],
                repeat_column_ref_ids: vec![],
                all_rollup_columns: vec![],
                all_rollup_column_ids: vec![],
                grouping_key_aliases: vec![],
                grouping_fn_args: vec![],
                grouping_fn_arg_ids: vec![],
                grouping_fn_ids: vec![],
            }),
            OpKind::Repeat,
        ),
        (
            Operator::LogicalCTEAnchor(CTEAnchorOp { cte_id: 1 }),
            OpKind::CTEAnchor,
        ),
        (
            Operator::LogicalCTEProduce(CTEProduceOp {
                cte_id: 1,
                output_columns: vec![],
            }),
            OpKind::CTEProduce,
        ),
        (
            Operator::LogicalCTEConsume(CTEConsumeOp {
                cte_id: 1,
                alias: "c".to_string(),
                output_columns: vec![],
                producer_column_ids: vec![],
            }),
            OpKind::CTEConsume,
        ),
        (
            Operator::LogicalAssertOneRow(AssertOneRowOp(
                crate::planner::payload::PlanAssertOneRowNode::global_at_most_one("select 1"),
            )),
            OpKind::AssertOneRow,
        ),
        (
            Operator::LogicalApply(ApplyOp {
                kind: ApplyKind::Scalar,
                subquery_expr: scalar,
                output_column: output_column(2, "subquery"),
                inner_output_column_id: ColumnId::new_for_test(3),
                correlation_column_ids: vec![],
                correlation_conjuncts: vec![],
                residual_predicate: None,
                need_check_max_rows: false,
                use_semi_anti: false,
                uncorrelated_outer_predicate_columns: HashSet::new(),
            }),
            OpKind::Apply,
        ),
    ];

    for (op, expected) in cases {
        assert_eq!(op_kind(&op), Some(expected));
    }
}

#[test]
fn maps_initial_a2_logical_operator_kinds() {
    let cases = vec![
        (
            Operator::LogicalJoin(LogicalJoinOp {
                output_columns: None,
                naa_author: None,
                join_type: JoinKind::Inner,
                condition: None,
            }),
            OpKind::Join,
        ),
        (
            Operator::LogicalLimit(LimitOp {
                requires_order: false,
                limit: Some(10),
                offset: None,
                with_ties: false,
            }),
            OpKind::Limit,
        ),
        (
            Operator::LogicalSort(SortOp {
                items: vec![],
                analytic_partition_exprs: vec![],
                partition_limit: None,
                topn_type: None,
            }),
            OpKind::Sort,
        ),
        (
            Operator::LogicalTopN(TopNOp {
                items: vec![],
                limit: Some(10),
                offset: None,
                phase: TopNPhase::Final,
                is_split: false,
                with_ties: false,
            }),
            OpKind::TopN,
        ),
        (
            Operator::LogicalProject(ProjectOp {
                items: vec![],
                output_qualifier: None,
            }),
            OpKind::Project,
        ),
        (Operator::LogicalScan(scan_op()), OpKind::Scan),
        (
            Operator::LogicalUnion(UnionOp {
                all: true,
                output_columns: vec![],
                child_output_columns: vec![],
            }),
            OpKind::Union,
        ),
    ];

    for (op, expected) in cases {
        assert_eq!(op_kind(&op), Some(expected));
    }
}

#[test]
fn pattern_root_matches_kind_only_not_fields() {
    let left = Operator::LogicalJoin(LogicalJoinOp {
        output_columns: None,
        naa_author: None,
        join_type: JoinKind::LeftOuter,
        condition: None,
    });
    let pattern = Pattern::Op {
        kind: OpKind::Join,
        children: vec![Pattern::Leaf, Pattern::Leaf],
    };
    assert!(pattern_root_matches(&pattern, &left));
}

#[test]
fn unhandled_operator_kinds_return_none() {
    assert_eq!(op_kind(&Operator::PhysicalScan(scan_op())), None);
    assert_eq!(
        op_kind(&Operator::LogicalImvDelta(ImvDeltaOp {
            is_root: false,
            action_column: None,
            branch_scope: None,
        })),
        None
    );
    assert_eq!(
        op_kind(&Operator::LogicalImvVersion(ImvVersionOp {
            version_ref: ImvVersionRef::default(),
        })),
        None
    );
}
