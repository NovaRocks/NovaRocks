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

//! Predicate pushdown query rewrite rules. Each sub-module is a small bottom-up
//! rewrite matching a specific `LogicalFilter(X)` shape (or, for the
//! SEMI/ANTI case, a `LogicalJoin(...)` with an inner condition that can
//! be partly pushed into the right child).
//!
//! Unlike `PruneColumns` (documented exception — top-down, recurses
//! internally), these rules follow the convention: `apply` performs one
//! shape rewrite at this node only; the rewrite pipeline's bottom-up + fixed-point
//! walker handles traversal and repeated firing.
//!
//! Replaces the legacy `src/sql/optimizer/predicate_pushdown.rs` single
//! recursive function. The semantic target: every conjunct of every Filter
//! lands as close to the Scan as safely possible, respecting
//! SEMI/ANTI/OUTER null-preservation constraints.

pub(crate) mod classifier;
pub(crate) mod deriver;
pub(crate) mod move_around;
pub(crate) mod predicate_group;
pub(crate) mod push_through_project;
pub(crate) mod push_to_aggregate;
pub(crate) mod push_to_join;
pub(crate) mod push_to_scan;
pub(crate) mod row_guarantee;
pub(crate) mod semi_anti_condition;

use crate::optimizer::rewrite::rule::LogicalRewriteRule;

/// Safe terms can pass a retained guard. A fallible term needs every
/// preceding guard at its new location, even if the last term moved.
fn can_move_filter(effects: crate::analysis::scalar_effects::ScalarEffects, blocked: bool) -> bool {
    effects.is_deterministic()
        && !effects.has_internal_assertion
        && (!blocked || !effects.may_fail())
}

/// Every predicate-pushdown rule in canonical application order.
pub(crate) fn predicate_pushdown_rules() -> Vec<Box<dyn LogicalRewriteRule>> {
    vec![
        Box::new(push_to_scan::PushDownPredicateScan),
        Box::new(push_through_project::PushDownPredicateProject),
        Box::new(push_to_aggregate::PushDownPredicateAggregate),
        Box::new(push_to_join::PushDownPredicateJoin),
        Box::new(semi_anti_condition::PushSemiAntiRightOnlyCondition),
    ]
}

pub(crate) fn predicate_move_around_rules() -> Vec<Box<dyn LogicalRewriteRule>> {
    vec![Box::new(move_around::JoinPredicateMoveAround)]
}
