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

//! Phase 2 per-operator column pruning rules. Each reads its node's
//! `required_output_columns` (set by the Phase-1 TagRequiredColumns pass)
//! and prunes that node's own output metadata. None ⇒ no-op (keep all).

pub(crate) mod prune_aggregate;
pub(crate) mod prune_cte_anchor;
pub(crate) mod prune_cte_consume;
pub(crate) mod prune_cte_produce;
pub(crate) mod prune_except;
pub(crate) mod prune_filter;
pub(crate) mod prune_intersect;
pub(crate) mod prune_join;
pub(crate) mod prune_limit;
pub(crate) mod prune_project;
pub(crate) mod prune_repeat;
pub(crate) mod prune_row_pattern;
pub(crate) mod prune_scan;
pub(crate) mod prune_sort;
pub(crate) mod prune_system_table;
pub(crate) mod prune_table_function;
pub(crate) mod prune_union;
pub(crate) mod prune_values;
pub(crate) mod prune_window;

use std::collections::HashSet;

use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;

/// Returns all per-operator Phase-2 column pruning rules.
///
/// These rules consume the `required_output_columns` tags written by the
/// Phase-1 `TagRequiredColumns` pass and prune each operator's output columns
/// accordingly.
pub(crate) fn all_rules() -> Vec<Box<dyn LogicalRewriteRule>> {
    vec![
        Box::new(prune_scan::PruneScanColumns),
        Box::new(prune_values::PruneValuesColumns),
        Box::new(prune_system_table::PruneSystemTableColumns),
        Box::new(prune_project::PruneProjectColumns),
        Box::new(prune_filter::PruneFilterColumns),
        Box::new(prune_aggregate::PruneAggregateColumns),
        Box::new(prune_join::PruneJoinColumns),
        Box::new(prune_sort::PruneSortColumns),
        Box::new(prune_limit::PruneLimitColumns),
        Box::new(prune_window::PruneWindowColumns),
        Box::new(prune_row_pattern::PruneRowPatternColumns),
        Box::new(prune_union::PruneUnionColumns),
        Box::new(prune_intersect::PruneIntersectColumns),
        Box::new(prune_except::PruneExceptColumns),
        Box::new(prune_cte_anchor::PruneCTEAnchorColumns),
        Box::new(prune_cte_consume::PruneCTEConsumeColumns),
        Box::new(prune_cte_produce::PruneCTEProduceColumns),
        Box::new(prune_repeat::PruneRepeatColumns),
        Box::new(prune_table_function::PruneTableFunctionColumns),
    ]
}

/// When pruning would leave a Project with zero items, mint a placeholder
/// constant column so the operator still has a valid output. Mirrors
/// StarRocks' `Utils.findSmallestColumnRef` / `ConstantOperator.createTinyInt`
/// auto-fill behavior.
///
/// Returns `None` when no factory is available in context (rules that do
/// not have a factory set will fall back to "keep first original column"
/// instead of minting).
pub(crate) fn auto_fill_column_id(ctx: &mut RewriteContext) -> Option<ColumnId> {
    let factory = ctx.column_ref_factory()?;
    // We need a mutable borrow of the factory to call create().
    // Use RefCell::try_borrow_mut which won't panic in the common case.
    let id = factory
        .try_borrow_mut()
        .ok()
        .map(|mut f: std::cell::RefMut<ColumnRefFactory>| {
            f.create(
                None,
                "auto_fill".to_string(),
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int8,
                    false,
                ),
            )
        })?;
    Some(id)
}

/// Keep at least one column from `output_columns` by returning the
/// first column's id when the filtered set would be empty.
///
/// For nodes that use `output_columns: Vec<OutputColumn>` (not Project items),
/// "keep first original" is simpler and safer than minting a fresh id.
pub(crate) fn keep_at_least_one(
    filtered: HashSet<ColumnId>,
    fallback_id: ColumnId,
) -> HashSet<ColumnId> {
    if filtered.is_empty() {
        let mut s = HashSet::new();
        s.insert(fallback_id);
        s
    } else {
        filtered
    }
}

#[cfg(test)]
mod tests;
