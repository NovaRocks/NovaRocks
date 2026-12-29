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

use super::super::*;
use crate::optimizer::memo::{MExpr, Memo};
use crate::optimizer::operator::{GenerateSeriesOp, TopNOp, TopNPhase};

#[test]
fn top_n_to_physical_produces_physical_top_n() {
    let mut memo = Memo::new();
    let values_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    };
    let dummy_child = memo.new_group(values_mexpr);

    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalTopN(TopNOp {
            items: vec![],
            limit: Some(50),
            offset: Some(10),
            phase: TopNPhase::Final,
            is_split: false,
            with_ties: false,
        }),
        children: vec![dummy_child],
    };
    let rule = TopNToPhysical;
    let out = rule
        .apply(
            &expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    match &out[0].op {
        Operator::PhysicalTopN(p) => {
            assert_eq!(p.limit, Some(50));
            assert_eq!(p.offset, Some(10));
        }
        other => panic!("expected PhysicalTopN, got {:?}", other),
    }
    assert_eq!(out[0].children, vec![dummy_child]);
}

#[test]
fn generate_series_to_physical_preserves_output_column_id() {
    let mut memo = Memo::new();
    let output_column_id = ColumnId::new_for_test(8101);
    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalGenerateSeries(GenerateSeriesOp {
            start: 1,
            end: 10,
            step: 2,
            column_name: "x".to_string(),
            alias: Some("gs".to_string()),
            output_column_id,
        }),
        children: vec![],
    };

    let out = GenerateSeriesToPhysical
        .apply(
            &expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let Operator::PhysicalGenerateSeries(p) = &out[0].op else {
        panic!("expected PhysicalGenerateSeries");
    };
    assert_eq!(p.output_column_id, output_column_id);
    assert_eq!(p.column_name, "x");
    assert_eq!(p.alias.as_deref(), Some("gs"));
}
