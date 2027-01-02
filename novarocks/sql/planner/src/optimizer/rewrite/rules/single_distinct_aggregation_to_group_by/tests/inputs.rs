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

//! Check value sharing on a single input row without changing when it is read.

use super::*;
use crate::optimizer::operator::ProjectOp;

fn projection(input: &OptExpr) -> &ProjectOp {
    let Operator::LogicalProject(project) = &input.op else {
        panic!("expected an input projection");
    };
    project
}

#[test]
fn projected_keys_are_complete_values_in_global_and_grouped_queries() {
    for expr in ["lower(name)", "ROW(x,y)", "(x,y)", "1"] {
        for grouping in ["", " GROUP BY region"] {
            let sql = format!("SELECT count(DISTINCT {expr}) AS n FROM t{grouping}");
            let (plan, ctx) = rewrite(&sql, true);
            let (upper, lower, child) = grouped(&plan);
            let arena = ctx.scalar_arena();
            let arena = arena.borrow();
            let hidden = usize::from(!grouping.is_empty());
            assert_eq!(upper.group_by.len(), hidden);
            assert_eq!(lower.group_by.len(), hidden + 1);
            assert_eq!(upper.group_by, lower.group_by[..hidden]);
            let value = upper.aggregates[0].source.arguments()[0];
            assert_eq!(value, lower.group_by[hidden]);
            let items = &projection(child).items;
            assert_eq!(items.len(), hidden + 1);
            assert!(
                matches!(arena.node(value),ScalarNode::ColumnRef(id) if *id == items[hidden].output_column_id)
            );
            assert_eq!(
                arena.value_type(value),
                arena.value_type(items[hidden].expr)
            );
            let (original, _) = rewrite(&sql, false);
            assert_eq!(upper.output_columns, aggregate(&original).0.output_columns);
        }
    }
}

#[test]
fn a_required_division_is_evaluated_once_above_the_filter() {
    let sql = "SELECT count(DISTINCT 10 / x), sum(DISTINCT 10 / x) FROM t WHERE x <> 0";
    let (original, _) = rewrite(sql, false);
    assert!(aggregate(&original).0.aggregates.iter().all(|c| c.distinct));
    let (plan, ctx) = rewrite(sql, true);
    let (upper, lower, child) = grouped(&plan);
    let items = &projection(child).items;
    assert_eq!(items.len(), 1);
    assert!(
        ctx.scalar_arena()
            .borrow()
            .effects(items[0].expr)
            .may_raise_data()
    );
    assert!(matches!(
        child.unary_input().op,
        Operator::LogicalFilter(_) | Operator::LogicalScan(_)
    ));
    assert_eq!(lower.group_by.len(), 1);
    assert_eq!(upper.aggregates.len(), 2);
    for call in &upper.aggregates {
        assert_eq!(call.source.arguments(), lower.group_by);
    }
}

#[test]
fn groups_and_arguments_share_only_the_same_bound_value() {
    let (plan, _) = rewrite(
        "SELECT lower(name) AS label, count(DISTINCT lower(name)) FROM t GROUP BY lower(name)",
        true,
    );
    let (upper, lower, _) = grouped(&plan);
    assert_eq!(upper.group_by, lower.group_by);
    assert_eq!(upper.aggregates[0].source.arguments(), lower.group_by);
    for sql in [
        "SELECT count(DISTINCT x),sum(DISTINCT CAST(x AS DOUBLE)) FROM t",
        "SELECT count(DISTINCT random()),sum(DISTINCT random()) FROM t",
    ] {
        let (plan, _) = rewrite(sql, true);
        let (agg, _) = aggregate(&plan);
        assert_eq!(agg.aggregates.len(), 2);
        assert!(agg.aggregates.iter().all(|c| c.distinct), "{sql}");
    }
}

#[test]
fn repeated_volatile_occurrences_are_separate_inputs() {
    let (plan, _) = rewrite(
        "SELECT regr_slope(DISTINCT random(), random()) FROM t",
        true,
    );
    let (upper, lower, child) = grouped(&plan);
    assert_eq!(projection(child).items.len(), 2);
    assert_eq!(lower.group_by.len(), 2);
    assert_ne!(lower.group_by[0], lower.group_by[1]);
    assert_eq!(upper.aggregates[0].source.arguments(), lower.group_by);
}
