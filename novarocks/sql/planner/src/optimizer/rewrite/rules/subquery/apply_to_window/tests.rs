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

use super::*;
use crate::optimizer::rewrite::registry::query_rewrite_pipeline;
use crate::planner::optimizer_bridge::logical::to_optimizer_expr;

fn optimized(sql: &str, disabled: bool) -> OptExpr {
    let functions = installed![Value, Aggregate, Numeric, Window, Text, Conversion, System];
    let (query, registry, mut factory) =
        crate::planner::logical::build::tests::parse_analyze_query(functions.metadata(), sql)
            .unwrap();
    let plan = crate::planner::plan_query(
        query,
        registry,
        &Default::default(),
        &mut factory,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let mut arena = ScalarArena::new();
    let plan = to_optimizer_expr(&plan, &mut arena);
    let mut ctx = RewriteContext::for_query(if disabled {
        vec!["ApplyToWindow".into()]
    } else {
        vec![]
    });
    ctx.set_column_ref_factory(std::rc::Rc::new(std::cell::RefCell::new(factory)));
    ctx.set_scalar_arena(std::rc::Rc::new(std::cell::RefCell::new(arena)));
    ctx.set_function_catalog(crate::compiler::SqlFunctionCatalog::snapshot(
        functions.metadata(),
    ));
    ctx.set_sealed_functions(functions);
    ctx.set_query_stats_input(
        crate::optimizer::stats_input::OptimizerStatsInput::from_test_table_statistics(
            &HashMap::new(),
        ),
    );
    query_rewrite_pipeline().rewrite(plan, &mut ctx).unwrap()
}

fn has(plan: &OptExpr, check: fn(&Operator) -> bool) -> bool {
    check(&plan.op) || plan.children.iter().any(|child| has(child, check))
}

#[test]
fn keyed_scalar_aggregate_uses_the_same_table_and_partition() {
    let sql = "SELECT a.k2 FROM t1 a,t2 b WHERE b.k1=a.k1 AND a.k2 < (SELECT 2*avg(c.k2) FROM t1 c WHERE c.k1=b.k1)";
    for disabled in [false, true] {
        let plan = optimized(sql, disabled);
        assert_eq!(
            has(
                &plan,
                |op| matches!(op,Operator::LogicalWindow(w) if w.window_exprs[0].partition_by.len()==1)
            ),
            !disabled
        );
        assert_eq!(
            has(
                &plan,
                |op| matches!(op,Operator::LogicalJoin(j) if j.join_type==JoinKind::LeftOuter)
            ),
            disabled
        );
    }
}

#[test]
fn limit_one_preserves_the_only_global_aggregate_row() {
    let sql = "SELECT a.k2 FROM t1 a,t2 b WHERE b.k1=a.k1 AND a.k2 < (SELECT avg(c.k2) FROM t1 c WHERE c.k1=b.k1 LIMIT 1)";
    for disabled in [false, true] {
        assert_eq!(
            has(&optimized(sql, disabled), |op| matches!(
                op,
                Operator::LogicalWindow(window) if window.window_exprs[0].name == "avg"
            )),
            !disabled
        );
    }
}

#[test]
fn incompatible_partitions_keep_the_join() {
    for inner in [
        "sum(c.k2) FROM t1 c WHERE c.k1=b.k1",
        "avg(DISTINCT c.k2) FROM t1 c WHERE c.k1=b.k1",
        "avg(c.k2) FROM t1 c WHERE c.k1=b.k1 AND c.k2>0",
        "avg(c.k2) FROM t1 c WHERE c.k2=b.k1",
        "avg(c.k2) FROM t1 c WHERE c.k1=b.k1 LIMIT 0",
    ] {
        let sql = format!("SELECT a.k2 FROM t1 a,t2 b WHERE b.k1=a.k1 AND a.k2 < (SELECT {inner})");
        assert!(
            !has(&optimized(&sql, false), |op| matches!(
                op,
                Operator::LogicalWindow(_)
            )),
            "{sql}"
        );
    }
}
