// SPDX-License-Identifier: Apache-2.0

//! Follow bound ROW ordinals down the final physical plan. The expressions
//! above the scan still evaluate the actual dereferences, including parent
//! nulls. A whole-value use covers every path below it.
use super::*;
use crate::analysis::{
    ExprKind, LiteralValue, TypedExpr,
    walk::{Visit, try_walk_expression},
};
use crate::column_id::ColumnId;
use crate::planner::physical::PhysicalPlanKind as Plan;
use novarocks_scalar_types::CompileCheckpoints;
use std::collections::BTreeSet;

type Paths = BTreeSet<Vec<usize>>;

#[derive(Default)]
pub(super) struct Demand(BTreeMap<ColumnId, Paths>);

impl Demand {
    pub(super) fn paths(&self, column: ColumnId) -> Vec<Vec<usize>> {
        let Some(paths) = self.0.get(&column) else {
            return Vec::new();
        };
        let mut result: Vec<Vec<usize>> = Vec::new();
        // Lexicographic order places each parent before all descendants.
        for path in paths {
            if path.is_empty() {
                return Vec::new();
            }
            if !result.last().is_some_and(|p| path.starts_with(p)) {
                result.push(path.clone());
            }
        }
        result
    }

    fn observe(
        &mut self,
        expr: &TypedExpr,
        suffix: Option<&Paths>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), SqlCompileError> {
        try_walk_expression(expr, &mut |node| -> Result<_, SqlCompileError> {
            work.step()?;
            let mut current = node;
            let mut path = Vec::new();
            while let ExprKind::FunctionCall { binding, args, .. } = &current.kind
                && binding.resolved().function_id.as_str() == "builtin.scalar/__row_field/v1"
            {
                work.step()?;
                let [base, ordinal] = args.as_slice() else {
                    return Err(SqlCompileError::Compilation(
                        "Invalid ROW field arguments".into(),
                    ));
                };
                // SQL analysis uses integer literals. Compiled expressions
                // such as MV state components already carry typed constants.
                let index = match &ordinal.kind {
                    ExprKind::Literal(LiteralValue::Int(index)) => Some(*index),
                    ExprKind::Constant(value) => value.try_i64()?,
                    _ => None,
                }
                .ok_or_else(|| SqlCompileError::Compilation("Missing bound ROW ordinal".into()))?;
                path.push(
                    usize::try_from(index)
                        .map_err(|_| SqlCompileError::Compilation("Invalid ROW ordinal".into()))?,
                );
                current = base;
            }
            let ExprKind::ColumnRef { column_id, .. } = &current.kind else {
                return Ok(Visit::Continue);
            };
            if !matches!(
                current.value_type.data_type(),
                arrow::datatypes::DataType::Struct(_)
            ) {
                return Ok(Visit::SkipChildren);
            }
            path.reverse();
            let input = self.0.entry(*column_id).or_default();
            // Only a direct alias or a pure field chain can forward a
            // consumer's narrower demand. Other expressions own their inputs.
            if std::ptr::eq(expr, node)
                && let Some(paths) = suffix
            {
                for child in paths {
                    work.step()?;
                    input.insert(path.iter().chain(child).copied().collect());
                }
            } else {
                input.insert(path);
            }
            Ok(Visit::SkipChildren)
        })?;
        Ok(())
    }
}

/// None requests whole values. Only operators whose inputs are accounted
/// for here can pass a narrower request to their child.
pub(super) fn inputs(
    plan: &PhysicalPlanNode,
    mut demand: Option<Demand>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Demand>, SqlCompileError> {
    if let Some(parent) = &mut demand {
        for probe in &plan.probe_runtime_filters {
            parent.observe(&probe.probe_expr, None, work)?;
        }
    }
    let has_rows = || {
        plan.children.first().is_some_and(|child| {
            child.output_columns.iter().any(|c| {
                matches!(
                    c.value_type.data_type(),
                    arrow::datatypes::DataType::Struct(_)
                )
            })
        })
    };
    match &plan.kind {
        Plan::Project(project) if has_rows() => {
            let mut child = Demand::default();
            for item in &project.items {
                let paths = demand
                    .as_ref()
                    .and_then(|d| d.0.get(&item.output_column_id));
                child.observe(&item.expr, paths, work)?;
            }
            Ok(Some(child))
        }
        Plan::HashAggregate(aggregate)
            if has_rows() && aggregate.state_inputs.iter().all(Option::is_none) =>
        {
            let mut child = Demand::default();
            for expr in &aggregate.group_by {
                child.observe(expr, None, work)?;
            }
            for call in &aggregate.aggregates {
                for expr in call
                    .source
                    .arguments()
                    .iter()
                    .chain(call.source.filter())
                    .chain(call.source.order_by().iter().map(|item| &item.expr))
                {
                    child.observe(expr, None, work)?;
                }
            }
            Ok(Some(child))
        }
        _ => {
            let Some(mut input) = demand else {
                return Ok(None);
            };
            match &plan.kind {
                Plan::Filter(filter) => input.observe(&filter.predicate, None, work)?,
                Plan::Scan(scan) => {
                    for expr in &scan.predicates {
                        input.observe(expr, None, work)?;
                    }
                }
                Plan::Limit(_) => {}
                Plan::Sort(sort) => {
                    for expr in sort
                        .items
                        .iter()
                        .map(|item| &item.expr)
                        .chain(&sort.analytic_partition_by)
                    {
                        input.observe(expr, None, work)?;
                    }
                }
                Plan::TopN(top) => {
                    for item in &top.items {
                        input.observe(&item.expr, None, work)?;
                    }
                }
                _ => return Ok(None),
            }
            Ok(Some(input))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn siblings_share_one_parent_and_whole_value_wins() {
        let root = ColumnId(7);
        let mut demand = Demand::default();
        demand.0.insert(
            root,
            Paths::from([vec![2, 1], vec![2], vec![2, 3], vec![4, 0], vec![4, 1]]),
        );
        assert_eq!(demand.paths(root), [vec![2], vec![4, 0], vec![4, 1]]);
        demand.0.get_mut(&root).unwrap().insert(vec![]);
        assert!(demand.paths(root).is_empty());
    }
}
