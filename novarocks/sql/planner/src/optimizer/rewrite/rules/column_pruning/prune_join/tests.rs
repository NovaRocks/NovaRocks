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

//! Check the logical result before memo insertion.

use super::*;
use crate::analysis::JoinKind;
use crate::optimizer::operator::{LogicalJoinOp, Operator, ValuesOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};

fn ctx() -> RewriteContext<'static> {
    let mut ctx = RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    );
    ctx.set_scalar_arena(std::rc::Rc::new(std::cell::RefCell::new(
        crate::optimizer::scalar::ScalarArena::new(),
    )));
    ctx
}

fn input(ids: &[u32]) -> OptExpr {
    OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: ids
            .iter()
            .map(|&id| crate::common::OutputColumn {
                column_id: crate::column_id::ColumnId::new_for_test(id),
                name: format!("v{id}"),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),
                is_internal: false,
            })
            .collect(),
    }))
}

#[test]
fn join_pruning_keeps_legal_occurrences_in_order() {
    use crate::column_id::ColumnId;
    let id = ColumnId::new_for_test;
    for (kind, requested, expected) in [
        (JoinKind::Inner, vec![3, 2, 1], vec![1, 2, 2, 3]),
        (JoinKind::Inner, vec![2], vec![2, 2]),
        (JoinKind::Inner, vec![], vec![]),
        (JoinKind::LeftOuter, vec![3], vec![3]),
        (JoinKind::LeftSemi, vec![1, 3], vec![1]),
        (JoinKind::RightAnti, vec![1, 3], vec![3]),
        (
            JoinKind::LeftMark {
                nullable: true,
                mark: id(4),
            },
            vec![4],
            vec![1, 2, 2, 4],
        ),
    ] {
        let mut expr = OptExpr::new(
            Operator::LogicalJoin(LogicalJoinOp {
                output_columns: None,
                naa_author: None,
                join_type: kind,
                condition: None,
            }),
            vec![input(&[1, 2, 2]), input(&[3])],
        );
        let mut ctx = ctx();
        assert!(matches!(
            PruneJoinColumns.apply(expr.clone(), &mut ctx).unwrap(),
            RewriteResult::Unchanged
        ));
        expr.required_output_columns = Some(requested.into_iter().map(id).collect());
        let RewriteResult::Changed(pruned) = PruneJoinColumns.apply(expr, &mut ctx).unwrap() else {
            panic!("missing join selection")
        };
        let Operator::LogicalJoin(join) = &pruned.op else {
            unreachable!()
        };
        let columns = join.output_columns.as_ref().unwrap();
        assert_eq!(
            columns.iter().map(|c| c.column_id).collect::<Vec<_>>(),
            expected.into_iter().map(id).collect::<Vec<_>>()
        );
        if kind == JoinKind::LeftOuter || matches!(kind, JoinKind::LeftMark { .. }) {
            assert!(columns.last().unwrap().value_type.nullable());
        }
        assert!(matches!(
            PruneJoinColumns.apply(pruned, &mut ctx).unwrap(),
            RewriteResult::Unchanged
        ));
    }
}

#[test]
fn filter_only_columns_stop_above_the_predicate() {
    use crate::column_id::ColumnId;
    use crate::optimizer::operator::FilterOp;
    let ctx = ctx();
    let key = ColumnId::new_for_test(1);
    let filter_column = ColumnId::new_for_test(2);
    let predicate = ctx
        .scalar_arena()
        .borrow_mut()
        .intern_observed(
            ScalarNode::ColumnRef(filter_column),
            novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Boolean,
                false,
            ),
            &ctx.control_view(),
        )
        .unwrap();
    let mut values = input(&[1, 2]);
    let Operator::LogicalValues(rows) = &mut values.op else {
        unreachable!()
    };
    rows.columns[1].value_type =
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Boolean, false);
    let mut filter = OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate }),
        vec![values],
    );
    filter.required_output_columns = Some([key].into());
    narrow_filtered_input(&mut filter, &ctx).unwrap();
    narrow_filtered_input(&mut filter, &ctx).unwrap();
    let Operator::LogicalProject(project) = &filter.op else {
        panic!("missing projection")
    };
    assert_eq!(project.items.len(), 1);
    assert_eq!(project.items[0].output_column_id, key);
    assert!(matches!(
        filter.unary_input().op,
        Operator::LogicalFilter(_)
    ));
    assert_eq!(
        opt_output_columns(filter.unary_input(), &ctx.scalar_arena().borrow())
            .unwrap()
            .len(),
        2
    );
}
