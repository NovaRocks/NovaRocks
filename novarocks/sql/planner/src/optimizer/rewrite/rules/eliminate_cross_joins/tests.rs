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
//! Products that keep connected inputs apart, and the plans that must not change.

use super::*;
use crate::common::BinOp;
use crate::optimizer::join_graph::fixtures::{join, *};
use crate::optimizer::options::SessionOptimizerSettings;
use crate::optimizer::rewrite::context::unbounded_rewrite_test_control;
use crate::optimizer::rewrite::rules::utils::collect_output_ids_opt;
use std::cell::RefCell;
use std::rc::Rc;

fn run_with(
    arena: &mut ScalarArena,
    plan: OptExpr,
    strategy: JoinReorderingStrategy,
) -> (OptExpr, bool) {
    let shared = Rc::new(RefCell::new(std::mem::replace(arena, ScalarArena::new())));
    let mut ctx = RewriteContext::for_query_with_settings(
        SessionOptimizerSettings {
            join_reordering_strategy: Some(strategy),
            ..Default::default()
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        unbounded_rewrite_test_control(),
    );
    ctx.set_scalar_arena(Rc::clone(&shared));
    ctx.set_function_catalog(catalog());
    let result =
        crate::optimizer::rewrite::tree::rewrite_with_rule(plan, &EliminateCrossJoins, &mut ctx)
            .unwrap();
    drop(ctx);
    *arena = Rc::into_inner(shared).unwrap().into_inner();
    result
}

/// Rewrite, then check that the output columns stay and a second run is idle.
fn rewritten(arena: &mut ScalarArena, plan: OptExpr) -> OptExpr {
    let columns = collect_output_ids_opt(&plan);
    let (plan, changed) = run_with(arena, plan, JoinReorderingStrategy::EliminateCrossJoins);
    assert!(changed);
    assert_eq!(collect_output_ids_opt(&plan), columns);
    let before = format!("{plan:?}");
    let (plan, changed) = run_with(arena, plan, JoinReorderingStrategy::Automatic);
    assert!(!changed);
    assert_eq!(format!("{plan:?}"), before);
    plan
}

fn assert_unchanged(arena: &mut ScalarArena, plan: OptExpr) {
    let before = format!("{plan:?}");
    let (plan, changed) = run_with(arena, plan, JoinReorderingStrategy::Automatic);
    assert!(!changed);
    assert_eq!(format!("{plan:?}"), before);
}

/// `(a(1) x b(2)) JOIN c(3) ON a = c`.
fn separated(arena: &mut ScalarArena) -> OptExpr {
    let product = join(arena, scan(&[1]), scan(&[2]), &[]);
    let key = equal(arena, 1, 3);
    join(arena, product, scan(&[3]), &[key])
}

#[test]
fn connected_inputs_join_before_the_product() {
    let mut arena = ScalarArena::new();
    let plan = separated(&mut arena);
    let plan = rewritten(&mut arena, plan);
    assert_eq!(shape(&plan), "((1 3) x 2)");
}

#[test]
fn the_strategy_none_keeps_the_written_product() {
    let mut arena = ScalarArena::new();
    let plan = separated(&mut arena);
    let (plan, changed) = run_with(&mut arena, plan, JoinReorderingStrategy::None);
    assert!(!changed);
    assert_eq!(shape(&plan), "((1 x 2) 3)");
}

#[test]
fn necessary_products_and_two_inputs_stay() {
    let mut arena = ScalarArena::new();
    let two = join(&mut arena, scan(&[1]), scan(&[2]), &[]);
    assert_unchanged(&mut arena, two);
    let key = equal(&mut arena, 1, 2);
    let pair = join(&mut arena, scan(&[1]), scan(&[2]), &[key]);
    let plan = join(&mut arena, pair, scan(&[3]), &[]);
    assert_unchanged(&mut arena, plan);
}

/// The product is `a CROSS JOIN x`, and both keys of `a` meet the same column.
/// Only this rule runs, so it must itself make them equal.
#[test]
fn an_input_makes_its_own_equal_columns_equal() {
    let mut arena = ScalarArena::new();
    let tables = Tables::default()
        .with([1, 2], &[[Some(1), Some(2)]])
        .with([3], &[[Some(7)]])
        .with([4], &[[Some(1)], [Some(2)]]);
    let product = join(&mut arena, scan(&[1, 2]), scan(&[3]), &[]);
    let keys = [equal(&mut arena, 1, 4), equal(&mut arena, 2, 4)];
    let plan = join(&mut arena, product.clone(), scan(&[4]), &keys);
    assert!(tables.run(&arena, &plan).is_empty());
    let plan = rewritten(&mut arena, plan);
    assert_eq!(shape(&plan), "(([1] 4) x 3)");
    assert!(tables.run(&arena, &plan).is_empty());

    let own = equal(&mut arena, 2, 1);
    let filtered = filter(&mut arena, &[own], scan(&[1, 2]));
    let product = join(&mut arena, filtered, scan(&[3]), &[]);
    let plan = join(&mut arena, product, scan(&[4]), &keys);
    let plan = rewritten(&mut arena, plan);
    assert_eq!(shape(&plan), "(([1] 4) x 3)", "the filter is not repeated");
}

#[test]
fn interleaved_components_finish_before_they_meet() {
    let mut arena = ScalarArena::new();
    let tables = Tables::default()
        .with(
            [1, 11],
            &[[Some(1), Some(5)], [Some(2), Some(9)], [None, Some(1)]],
        )
        .with([2, 12], &[[Some(1), Some(6)], [Some(3), Some(7)]])
        .with([3], &[[Some(1)], [Some(1)], [Some(2)]])
        .with([4], &[[Some(1)], [Some(3)]]);
    // a(1) and c(3) belong together, so do b(2) and d(4).
    let less = compared(&mut arena, 11, BinOp::Lt, 12);
    let ab = join(&mut arena, scan(&[1, 11]), scan(&[2, 12]), &[less]);
    let ac = equal(&mut arena, 1, 3);
    let abc = join(&mut arena, ab, scan(&[3]), &[ac]);
    let bd = equal(&mut arena, 2, 4);
    let plan = join(&mut arena, abc, scan(&[4]), &[bd]);
    let expected = tables.run(&arena, &plan);
    assert_eq!(expected.len(), 4);
    let plan = rewritten(&mut arena, plan);
    assert_eq!(shape(&plan), "((1 3) (2 4))");
    assert_eq!(tables.run(&arena, &plan), expected);
}

#[test]
fn a_filter_above_the_run_supplies_edges_and_keeps_its_fallible_terms() {
    let mut arena = ScalarArena::new();
    let ab = join(&mut arena, scan(&[1]), scan(&[2]), &[]);
    let abc = join(&mut arena, ab, scan(&[3]), &[]);
    let (key, fallible) = (equal(&mut arena, 1, 3), shifted(&mut arena, 1, 2, 52));
    let plan = filter(&mut arena, &[key, fallible], abc);
    let plan = rewritten(&mut arena, plan);
    assert_eq!(shape(&plan), "[((1 3) x 2)]");
    assert!(matches!(&plan.op, Operator::LogicalFilter(top) if top.predicate == fallible));
}

#[test]
fn a_join_on_a_fallible_equality_is_one_input() {
    let mut arena = ScalarArena::new();
    // Inside, the fallible key drives the hash join of two separate runs.
    let left = separated(&mut arena);
    let fallible = shifted(&mut arena, 2, 5, 52);
    let plan = join(&mut arena, left, scan(&[5]), &[fallible]);
    let plan = rewritten(&mut arena, plan);
    assert_eq!(shape(&plan), "(((1 3) x 2) 5)");
}

#[test]
fn outer_joins_and_random_terms_bound_the_run() {
    let mut arena = ScalarArena::new();
    let key = equal(&mut arena, 1, 3);
    let product = join(&mut arena, scan(&[1]), scan(&[2]), &[]);
    let mut outer = join(&mut arena, product.clone(), scan(&[3]), &[key]);
    if let Operator::LogicalJoin(join) = &mut outer.op {
        join.join_type = JoinKind::LeftOuter;
    }
    assert_unchanged(&mut arena, outer);
    let random = random_below_one(&mut arena);
    let pinned = join(&mut arena, product, scan(&[3]), &[random, key]);
    assert_unchanged(&mut arena, pinned);
}

/// One word could not hold these inputs. The only key connects the first
/// and the last of them.
#[test]
fn sixty_five_inputs_still_find_the_only_key() {
    let mut arena = ScalarArena::new();
    let mut plan = scan(&[1]);
    for input in 2..=64 {
        plan = join(&mut arena, plan, scan(&[input]), &[]);
    }
    let key = equal(&mut arena, 1, 65);
    let plan = join(&mut arena, plan, scan(&[65]), &[key]);
    let plan = rewritten(&mut arena, plan);
    let products: String = (2..=64).map(|input| format!(" x {input})")).collect();
    assert_eq!(shape(&plan), format!("{}(1 65){products}", "(".repeat(63)));
}
