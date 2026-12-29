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

//! Inspect the rule's Sort and Limit pattern and the resulting TopN.

use super::*;
use crate::optimizer::memo::Memo;
use crate::optimizer::operator::{LimitOp, ScanOp, SortOp};
use crate::planner::optimizer_bridge::scalar::intern_typed;

fn mk_scan_mexpr(memo: &mut Memo) -> MExpr {
    MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalScan(ScanOp {
            database: "db".into(),
            table: crate::planner::table::TableDef {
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
        }),
        children: vec![],
    }
}

#[test]
fn fires_when_limit_has_sort_child() {
    let mut memo = Memo::new();
    let scan_mexpr = mk_scan_mexpr(&mut memo);
    let scan_group = memo.new_group(scan_mexpr);

    let sort_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalSort(SortOp {
            items: vec![],
            analytic_partition_exprs: Vec::new(),
            partition_limit: None,
            topn_type: None,
        }),
        children: vec![scan_group],
    };
    let sort_group = memo.new_group(sort_mexpr);

    let limit_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalLimit(LimitOp {
            requires_order: false,
            limit: Some(100),
            offset: None,
            with_ties: false,
        }),
        children: vec![sort_group],
    };

    let rule = SortLimitToTopN;
    let out = rule
        .apply(
            &limit_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1, "expected one TopN alternative");
    match &out[0].op {
        Operator::LogicalTopN(t) => {
            assert_eq!(t.limit, Some(100));
            assert_eq!(t.offset, None);
        }
        other => panic!("expected LogicalTopN, got {:?}", other),
    }
    // Children must point to the scan group, skipping the sort.
    assert_eq!(out[0].children, vec![scan_group]);
}

#[test]
fn does_not_fire_when_limit_has_non_sort_child() {
    let mut memo = Memo::new();
    let scan_mexpr = mk_scan_mexpr(&mut memo);
    let scan_group = memo.new_group(scan_mexpr);

    let limit_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalLimit(LimitOp {
            requires_order: false,
            limit: Some(10),
            offset: None,
            with_ties: false,
        }),
        children: vec![scan_group],
    };

    let rule = SortLimitToTopN;
    let out = rule
        .apply(
            &limit_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert!(
        out.is_empty(),
        "expected no alternatives without a Sort child"
    );
}

#[test]
fn does_not_fire_when_limit_is_none() {
    // Edge case: LIMIT clause can be absent (OFFSET-only). Don't rewrite
    // because a TopN without a limit is just a Sort.
    let mut memo = Memo::new();
    let scan_mexpr = mk_scan_mexpr(&mut memo);
    let scan_group = memo.new_group(scan_mexpr);

    let sort_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalSort(SortOp {
            items: vec![],
            analytic_partition_exprs: Vec::new(),
            partition_limit: None,
            topn_type: None,
        }),
        children: vec![scan_group],
    };
    let sort_group = memo.new_group(sort_mexpr);

    let limit_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalLimit(LimitOp {
            requires_order: false,
            limit: None,
            offset: Some(5),
            with_ties: false,
        }),
        children: vec![sort_group],
    };

    let rule = SortLimitToTopN;
    let out = rule
        .apply(
            &limit_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert!(out.is_empty(), "expected no rewrite when limit is None");
}

#[test]
fn does_not_fire_when_sort_has_partition_limit() {
    // Regression: a Sort with partition_limit.is_some() is a partition-topn
    // Sort placed by RankingWindowPredicatePushdown.  Converting it to a plain
    // LogicalTopN would silently discard the per-partition truncation semantics.
    // The rule must skip such a Sort and return no alternatives.
    let mut memo = Memo::new();
    let scan_mexpr = mk_scan_mexpr(&mut memo);
    let scan_group = memo.new_group(scan_mexpr);
    let partition_expr = crate::analysis::TypedExpr {
        kind: crate::analysis::ExprKind::ColumnRef {
            column_id: crate::column_id::ColumnId(1),
            qualifier: None,
            column: "p".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            true,
        ),
    };
    let partition_expr = intern_typed(
        &mut memo.scalars,
        &partition_expr,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();

    let sort_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalSort(SortOp {
            items: vec![],
            // non-empty: partition-topn Sort always carries these
            analytic_partition_exprs: vec![partition_expr],
            partition_limit: Some(2),
            topn_type: Some(crate::common::SqlTopNType::Rank),
        }),
        children: vec![scan_group],
    };
    let sort_group = memo.new_group(sort_mexpr);

    let limit_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalLimit(LimitOp {
            requires_order: false,
            limit: Some(10),
            offset: None,
            with_ties: false,
        }),
        children: vec![sort_group],
    };

    let rule = SortLimitToTopN;
    let out = rule
        .apply(
            &limit_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert!(
        out.is_empty(),
        "SortLimitToTopN must not rewrite a partition-topn Sort (partition_limit.is_some())"
    );
}
