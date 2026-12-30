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

//! SubqueryRewrite stage rules.
//!
//! M0 ships only the ApplyException terminal guard. The decorrelation rules
//! (push-down normalization, ApplyToWindow, *ApplyToJoin) land with M1+; see
//! docs/design/specs/2026-06-10-apply-correlated-subquery-framework-design.md §6.

mod apply_exception;
mod apply_to_window;
#[cfg(test)]
mod bridge;
mod decorrelate_util;
mod existential_apply_to_join;
mod predicate_apply_util;
mod push_down_apply_agg_filter;
mod push_down_apply_filter;
mod quantified_apply_to_join;
mod scalar_apply_to_join;
mod scalar_utils;
mod win_magic_util;

pub(crate) use apply_exception::ApplyException;
pub(crate) use apply_to_window::ApplyToWindow;
#[allow(unused_imports)]
pub(crate) use existential_apply_to_join::ExistentialApplyToJoin;
pub(crate) use push_down_apply_agg_filter::PushDownApplyAggFilter;
pub(crate) use push_down_apply_filter::PushDownApplyFilter;
#[allow(unused_imports)]
pub(crate) use quantified_apply_to_join::QuantifiedApplyToJoin;
pub(crate) use scalar_apply_to_join::ScalarApplyToJoin;
#[cfg(test)]
pub(crate) use scalar_utils::assert_scalar_subquery;
pub(crate) use scalar_utils::{
    opt_output_columns, project_item_for_column, rewrite_scalar_children,
};

use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;

pub(crate) fn join_rule(kind: &crate::common::ApplyKind) -> &'static str {
    use crate::common::ApplyKind;
    match kind {
        ApplyKind::Scalar => ScalarApplyToJoin.name(),
        ApplyKind::Exists { .. } => ExistentialApplyToJoin.name(),
        ApplyKind::In { .. } => QuantifiedApplyToJoin.name(),
    }
}

pub(crate) fn subquery_rewrite_rules() -> Vec<Box<dyn LogicalRewriteRule>> {
    vec![
        Box::new(PushDownApplyAggFilter),
        Box::new(PushDownApplyFilter),
        Box::new(ApplyToWindow), // to-window BEFORE to-join (StarRocks ordering)
        Box::new(ScalarApplyToJoin),
        Box::new(ExistentialApplyToJoin), // EXISTS / NOT EXISTS -> LeftSemi / LeftAnti
        Box::new(QuantifiedApplyToJoin),  // IN / NOT IN -> LeftSemi / NullAwareLeftAnti|LeftAnti
        Box::new(ApplyException),         // must stay LAST
    ]
}

/// Non-disableable backstop used by `optimize()`: returns the ApplyException
/// error if any Apply survived the rewrite pipeline (possible when the user
/// disabled the ApplyException rule via `disable_optimizer_rules`); a leaked
/// Apply must surface as a user-readable error, never as the memo-conversion
/// panic.
pub(crate) fn find_residual_apply(expr: &OptExpr) -> Option<String> {
    match &expr.op {
        Operator::LogicalApply(op) => Some(apply_exception::apply_exception_message(op)),
        _ => expr.children.iter().find_map(find_residual_apply),
    }
}

#[cfg(test)]
mod tests;
