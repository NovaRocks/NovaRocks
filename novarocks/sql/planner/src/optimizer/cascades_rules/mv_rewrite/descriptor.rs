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

//! SPJG (select-project-join-group-by, single-table subset) decomposition.
//!
//! Both sides of MV rewrite matching are normalized into this shape:
//! the MV defining plan (built at candidate-prep time from the planner
//! LogicalPlanNode) and the query subtree (rebuilt from memo MExprs by the rule).

use std::collections::{HashMap, HashSet};

use crate::analysis::BinOp;
use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::common::expr::JoinKind;
use crate::optimizer::memo::{MExpr, Memo};
use crate::optimizer::operator::{
    AggStage, LogicalAggregateOp, Operator, ProjectOp, ScalarAggregateSpec, ScanOp,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode, SortKey};
use crate::optimizer::scalar_expr;
use crate::planner::table::TableDef;

/// What the alternative must reproduce at the matched group's top.
///
/// Carries the original operator shape so the rule can reuse the matched
/// group's output `ColumnId`s when constructing the rewritten alternative
/// (memo-group equivalence requires equivalent expressions to share their
/// output columns).
#[derive(Clone, Debug)]
pub(crate) enum MatchedShape {
    /// Top is the scan itself or `Filter(Scan)`: outputs are scan columns.
    Spj,
    /// Top is `LogicalAggregate`: the original op is cloned so the rule can
    /// reuse its `output_columns` ids.
    Spjg { original_agg: LogicalAggregateOp },
}

/// One visible output of the SPJG subtree, in output order.
#[derive(Clone, Debug)]
pub(crate) struct SpjgOutput {
    pub name: String,
    /// The ColumnId this output is addressed by at the subtree top.
    pub column_id: ColumnId,
    pub expr: SpjgOutputExpr,
}

#[derive(Clone, Debug)]
pub(crate) enum SpjgOutputExpr {
    /// Expression over base-table columns (projection item or group key).
    Dimension(ScalarId),
    /// Aggregate call over base-table columns.
    Aggregate(ScalarAggregateSpec),
}

#[derive(Clone, Debug)]
pub(crate) struct SpjgAggregate {
    /// Group keys, composed down to base-table column expressions.
    /// Rollup matching only needs the group-by set; aggregate calls are matched
    /// through the descriptor's `outputs` (the `Aggregate` variant), so they are
    /// not duplicated here.
    pub group_by: Vec<ScalarId>,
}

/// One additional (non-driving) base input of an inner-join SPJG shape.
/// The driving (left-deep first) scan stays in the descriptor's own
/// `table`/`scan_columns`; every other inner-join input lands here.
#[derive(Clone, Debug)]
pub(crate) struct JoinInput {
    #[allow(dead_code)]
    pub table: TableDef,
    /// Scan output columns of this input: ColumnId -> base column binding.
    pub scan_columns: Vec<OutputColumn>,
}

/// Equi-join key `left_column = right_column`, addressed by the ColumnIds
/// visible at the two joined inputs. Non-equi join conjuncts are folded into
/// the descriptor's flat `predicates` list, not here.
#[derive(Clone, Debug)]
pub(crate) struct EquiEdge {
    pub left: ColumnId,
    pub right: ColumnId,
}

/// Inner-join shape attached to an `SpjgDescriptor`. `inputs` are every base
/// table joined onto the driving scan (left-deep order); `equi_edges` are the
/// equi-join keys. `None` on the descriptor means single-table (the original,
/// unchanged shape).
#[derive(Clone, Debug)]
pub(crate) struct JoinShape {
    pub inputs: Vec<JoinInput>,
    pub equi_edges: Vec<EquiEdge>,
}

#[derive(Clone, Debug)]
pub(crate) struct SpjgDescriptor {
    pub table: TableDef,
    /// Scan output columns: ColumnId -> base column binding.
    pub scan_columns: Vec<OutputColumn>,
    /// Predicates below the aggregate. A single-table shape retains scan
    /// predicates first, then each Filter's conjuncts in execution order.
    pub predicates: Vec<ScalarId>,
    pub aggregate: Option<SpjgAggregate>,
    /// Visible outputs in order (the subtree's output schema).
    pub outputs: Vec<SpjgOutput>,
    /// Inner-join shape, or `None` for a single-table SPJG. Populated by the
    /// descriptor builders when a left-deep inner-equi-join sits below the
    /// filter chain. The rewrite rule does not yet act on multi-table
    /// descriptors (see `rule::try_rewrite` guard) - extraction only.
    pub joins: Option<JoinShape>,
}

macro_rules! miss {
    ($value:expr) => {
        match $value {
            Some(value) => value,
            None => return Ok(None),
        }
    };
}

impl SpjgDescriptor {
    /// Map from scan ColumnId to base column name (for cross-side matching:
    /// the two sides see the same physical table through different ids).
    pub(crate) fn base_name_of(&self) -> HashMap<ColumnId, String> {
        let mut map: HashMap<ColumnId, String> = self
            .scan_columns
            .iter()
            .map(|c| (c.column_id, c.name.clone()))
            .collect();
        if let Some(joins) = &self.joins {
            for input in &joins.inputs {
                for c in &input.scan_columns {
                    map.insert(c.column_id, c.name.clone());
                }
            }
        }
        map
    }

    pub(crate) fn from_opt_expr(
        expr: &OptExpr,
        arena: &mut ScalarArena,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<SpjgDescriptor, crate::compiler::SqlCompileError> {
        // Accepted normal form, peeled top-down:
        //   [Project] -> [Aggregate] -> [Project] -> [Filter]* -> Scan
        // Anything else (Join/Sort/Limit/Window/Union/CTE/...) is rejected.
        let mut node = expr;

        // Optional top project (rebinding of aggregate/scan outputs).
        let top_project = match &node.op {
            Operator::LogicalProject(p) => {
                node = node
                    .children
                    .first()
                    .ok_or_else(|| "project without child in MV rewrite shape".to_string())?;
                Some(p)
            }
            _ => None,
        };

        let aggregate = match &node.op {
            Operator::LogicalAggregate(a) => {
                if a.stage != AggStage::Single || a.is_split || has_unhandled_aggregate_channels(a)
                {
                    return Err("unsupported aggregate shape for MV rewrite"
                        .to_string()
                        .into());
                }
                node = node
                    .children
                    .first()
                    .ok_or_else(|| "aggregate without child in MV rewrite shape".to_string())?;
                Some(a)
            }
            _ => None,
        };

        // Optional pre-aggregate project (planner may compute group-key /
        // agg-arg expressions in a project below the aggregate).
        let mid_project = match &node.op {
            Operator::LogicalProject(p) => {
                node = node
                    .children
                    .first()
                    .ok_or_else(|| "project without child in MV rewrite shape".to_string())?;
                Some(p)
            }
            _ => None,
        };

        let mut predicates: Vec<ScalarId> = Vec::new();
        let (scan, joins) = peel_join_spine_opt(node, arena, &mut predicates)?;

        // Composition map: ColumnId -> defining expr over scan columns
        // (from the mid project). Identity for scan columns themselves.
        let mut defs: HashMap<ColumnId, ScalarId> = HashMap::new();
        if let Some(p) = mid_project {
            for item in &p.items {
                let composed = substitute_scalar(arena, item.expr, &defs, control)?;
                defs.insert(item.output_column_id, composed);
            }
        }

        let (agg, outputs) = match aggregate {
            Some(a) => {
                let group_by: Vec<ScalarId> = a
                    .group_by
                    .iter()
                    .map(|expr| substitute_scalar(arena, *expr, &defs, control))
                    .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;
                let aggregates: Vec<ScalarAggregateSpec> = a
                    .aggregates
                    .iter()
                    .map(|c| substitute_aggregate(arena, c, &defs, control))
                    .map(Result::transpose)
                    .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                    .transpose()?
                    .ok_or_else(|| "unsupported aggregate order_by in MV rewrite".to_string())?;
                if a.output_layout.group_key_columns.len() != a.group_by.len()
                    || a.output_layout.aggregate_columns.len() != a.aggregates.len()
                {
                    return Err(format!(
                        "aggregate output layout mismatch: group_keys {} != group_by {}, aggregate_columns {} != aggs {}",
                        a.output_layout.group_key_columns.len(),
                        a.group_by.len(),
                        a.output_layout.aggregate_columns.len(),
                        a.aggregates.len()
                    ).into());
                }
                // Binding map at the aggregate's outputs.
                let mut agg_outputs: Vec<SpjgOutput> = Vec::new();
                for (idx, oc) in a.output_layout.group_key_columns.iter().enumerate() {
                    agg_outputs.push(SpjgOutput {
                        name: oc.name.clone(),
                        column_id: oc.column_id,
                        expr: SpjgOutputExpr::Dimension(group_by[idx]),
                    });
                }
                for (idx, oc) in a.output_layout.aggregate_columns.iter().enumerate() {
                    agg_outputs.push(SpjgOutput {
                        name: oc.name.clone(),
                        column_id: oc.column_id,
                        expr: SpjgOutputExpr::Aggregate(aggregates[idx].clone()),
                    });
                }
                let outputs = apply_top_project(arena, top_project, agg_outputs, control)?;
                (Some(SpjgAggregate { group_by }), outputs)
            }
            None => {
                let scan_outputs: Vec<SpjgOutput> = scan
                    .columns
                    .iter()
                    .map(|c| {
                        Ok(SpjgOutput {
                            name: c.name.clone(),
                            column_id: c.column_id,
                            expr: SpjgOutputExpr::Dimension(column_ref(arena, c, control)?),
                        })
                    })
                    .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;
                // mid_project without aggregate is just "the" project.
                let scan_outputs = match mid_project {
                    Some(p) => p
                        .items
                        .iter()
                        .map(|item| {
                            Ok(SpjgOutput {
                                name: item.output_name.clone(),
                                column_id: item.output_column_id,
                                expr: SpjgOutputExpr::Dimension(substitute_scalar(
                                    arena, item.expr, &defs, control,
                                )?),
                            })
                        })
                        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
                    None => scan_outputs,
                };
                let outputs = apply_top_project(arena, top_project, scan_outputs, control)?;
                (None, outputs)
            }
        };

        Ok(SpjgDescriptor {
            table: scan.table.clone(),
            scan_columns: scan.columns.clone(),
            predicates,
            aggregate: agg,
            outputs,
            joins,
        })
    }

    /// Rebuild the SPJG view of the subtree rooted at `expr`, walking the
    /// memo by following the FIRST logical expression of each child group.
    ///
    /// The first logical expr of a group is always its original (unsplit)
    /// shape — `memo_copy` seeds each group with the planner node, and
    /// transformation rules only ever append alternatives. MvRewrite runs in
    /// the same explore round as `SplitAggregateRule`, so an aggregate group
    /// may already carry a split Local/Global alternative; the first expr is
    /// still the original Single aggregate, which is the only form this
    /// accepts.
    ///
    /// Mirrors [`SpjgDescriptor::from_opt_expr`] arm-by-arm but over
    /// `Operator` variants. Returns `None` for any non-SPJG operator in the
    /// chain (the same fail-closed contract). Unlike `from_opt_expr` there
    /// is no top-project arm: the rule only matches on Aggregate/Filter/Scan,
    /// so the matched node is the subtree top.
    pub(crate) fn from_memo(
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Option<(SpjgDescriptor, MatchedShape)>, crate::compiler::SqlCompileError> {
        // Peel an optional top aggregate.
        let (aggregate, mut node) = match &expr.op {
            Operator::LogicalAggregate(a) => {
                // Only the original, unsplit Single aggregate is accepted.
                if a.stage != AggStage::Single || a.is_split || has_unhandled_aggregate_channels(a)
                {
                    return Ok(None);
                }
                let child = miss!(first_logical_expr(memo, *miss!(expr.children.first())));
                (Some(a.clone()), child)
            }
            _ => (None, expr.clone()),
        };

        // Optional pre-aggregate (or sole) project below the current node.
        let mid_project = match &node.op {
            Operator::LogicalProject(p) => {
                let child = miss!(first_logical_expr(memo, *miss!(node.children.first())));
                let saved = p.clone();
                node = child;
                Some(saved)
            }
            _ => None,
        };

        let mut predicates: Vec<ScalarId> = Vec::new();
        let (scan, joins) = miss!(peel_join_spine_memo(&node, memo, &mut predicates));
        // Reject scans already injected by a prior MV rewrite (MV-on-MV).
        if scan.mv_rewritten_from.is_some() {
            return Ok(None);
        }
        // Composition map from the mid project (ColumnId -> expr over scan cols).
        let mut defs: HashMap<ColumnId, ScalarId> = HashMap::new();
        if let Some(p) = &mid_project {
            for item in &p.items {
                let composed = substitute_scalar(&mut memo.scalars, item.expr, &defs, control)?;
                defs.insert(item.output_column_id, composed);
            }
        }

        let (agg, outputs, shape) = match aggregate {
            Some(a) => {
                let group_by: Vec<ScalarId> = a
                    .group_by
                    .iter()
                    .map(|expr| substitute_scalar(&mut memo.scalars, *expr, &defs, control))
                    .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;
                let aggregates: Vec<ScalarAggregateSpec> = miss!(
                    a.aggregates
                        .iter()
                        .map(|c| substitute_aggregate(&mut memo.scalars, c, &defs, control))
                        .map(Result::transpose)
                        .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                        .transpose()?
                );
                if a.output_layout.group_key_columns.len() != a.group_by.len()
                    || a.output_layout.aggregate_columns.len() != a.aggregates.len()
                {
                    return Ok(None);
                }
                let mut agg_outputs: Vec<SpjgOutput> = Vec::new();
                for (idx, oc) in a.output_layout.group_key_columns.iter().enumerate() {
                    agg_outputs.push(SpjgOutput {
                        name: oc.name.clone(),
                        column_id: oc.column_id,
                        expr: SpjgOutputExpr::Dimension(group_by[idx]),
                    });
                }
                for (idx, oc) in a.output_layout.aggregate_columns.iter().enumerate() {
                    agg_outputs.push(SpjgOutput {
                        name: oc.name.clone(),
                        column_id: oc.column_id,
                        expr: SpjgOutputExpr::Aggregate(aggregates[idx].clone()),
                    });
                }
                (
                    Some(SpjgAggregate { group_by }),
                    agg_outputs,
                    MatchedShape::Spjg {
                        original_agg: a.clone(),
                    },
                )
            }
            None => {
                let outputs: Vec<SpjgOutput> = match mid_project {
                    Some(p) => p
                        .items
                        .iter()
                        .map(|item| {
                            Ok(SpjgOutput {
                                name: item.output_name.clone(),
                                column_id: item.output_column_id,
                                expr: SpjgOutputExpr::Dimension(substitute_scalar(
                                    &mut memo.scalars,
                                    item.expr,
                                    &defs,
                                    control,
                                )?),
                            })
                        })
                        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
                    // No surviving Project: the scan's output IS the subtree
                    // output. Honor the scan's pruned `required_columns` when
                    // present so the descriptor reflects the columns the plan
                    // actually produces. Without this, columns the optimizer
                    // prunes away — the row-lineage metadata columns (`_file`,
                    // `_pos`, `_row_id`, `_last_updated_sequence_number`) that
                    // are mandatory on format-v3 row-lineage Iceberg base
                    // tables, plus any unreferenced data column — leak into the
                    // SPJ output set and never map onto the MV's narrower
                    // output list, so every SPJ rewrite is rejected. The
                    // physical scan is pruned to exactly `required_columns`, so
                    // matching on that set is sound. `None` keeps the full
                    // column list (the planner did not record a pruned set).
                    None => {
                        let pruned = scan.required_columns.as_ref();
                        scan.columns
                            .iter()
                            .filter(|c| pruned.is_none_or(|req| req.contains(&c.column_id)))
                            .map(|c| {
                                Ok(SpjgOutput {
                                    name: c.name.clone(),
                                    column_id: c.column_id,
                                    expr: SpjgOutputExpr::Dimension(column_ref(
                                        &mut memo.scalars,
                                        c,
                                        control,
                                    )?),
                                })
                            })
                            .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?
                    }
                };
                (None, outputs, MatchedShape::Spj)
            }
        };

        Ok(Some((
            SpjgDescriptor {
                table: scan.table.clone(),
                scan_columns: scan.columns.clone(),
                predicates,
                aggregate: agg,
                outputs,
                joins,
            },
            shape,
        )))
    }
}

/// Rebind outputs through an optional top project. MVP: top project items
/// must be bare ColumnRefs into the inputs (renames only); complex exprs
/// over aggregate results reject the shape.
fn apply_top_project(
    arena: &mut ScalarArena,
    project: Option<&ProjectOp>,
    inputs: Vec<SpjgOutput>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<SpjgOutput>, crate::compiler::SqlCompileError> {
    let Some(p) = project else {
        return Ok(inputs);
    };
    let by_id: HashMap<ColumnId, &SpjgOutput> = inputs.iter().map(|o| (o.column_id, o)).collect();
    p.items
        .iter()
        .map(|item| match arena.node(item.expr) {
            ScalarNode::ColumnRef(column_id) => by_id
                .get(column_id)
                .map(|o| SpjgOutput {
                    name: item.output_name.clone(),
                    column_id: item.output_column_id,
                    expr: o.expr.clone(),
                })
                .ok_or_else(|| {
                    crate::compiler::SqlCompileError::Compilation(
                        "top project references unknown column".to_string(),
                    )
                }),
            // A computed top-project item over a pure-dimension input can be
            // composed; over aggregate outputs it is rejected (MVP).
            _ => {
                let mut defs: HashMap<ColumnId, ScalarId> = HashMap::new();
                for o in &inputs {
                    match &o.expr {
                        SpjgOutputExpr::Dimension(e) => {
                            defs.insert(o.column_id, *e);
                        }
                        SpjgOutputExpr::Aggregate(_) => {}
                    }
                }
                let composed = substitute_scalar(arena, item.expr, &defs, control)?;
                if references_any(arena, composed, &inputs_agg_ids(&inputs)) {
                    Err("computed top-project over aggregate output (unsupported)"
                        .to_string()
                        .into())
                } else {
                    Ok(SpjgOutput {
                        name: item.output_name.clone(),
                        column_id: item.output_column_id,
                        expr: SpjgOutputExpr::Dimension(composed),
                    })
                }
            }
        })
        .collect()
}

fn first_logical_expr(memo: &Memo, gid: usize) -> Option<MExpr> {
    memo.groups[gid].logical_exprs.first().cloned()
}

fn inputs_agg_ids(inputs: &[SpjgOutput]) -> Vec<ColumnId> {
    inputs
        .iter()
        .filter(|o| matches!(o.expr, SpjgOutputExpr::Aggregate(_)))
        .map(|o| o.column_id)
        .collect()
}

fn references_any(arena: &ScalarArena, expr: ScalarId, ids: &[ColumnId]) -> bool {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => ids.contains(column_id),
        node => scalar_children(node)
            .into_iter()
            .any(|child| references_any(arena, child, ids)),
    }
}

fn has_unhandled_aggregate_channels(agg: &LogicalAggregateOp) -> bool {
    agg.aggregates
        .iter()
        .any(|call| !call.source.order_by().is_empty() || call.source.has_projected_inputs())
}

fn substitute_aggregate(
    arena: &mut ScalarArena,
    call: &ScalarAggregateSpec,
    defs: &HashMap<ColumnId, ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarAggregateSpec>, crate::compiler::SqlCompileError> {
    if !call.source.order_by().is_empty() {
        return Ok(None);
    }
    Ok(Some(ScalarAggregateSpec {
        output_column_id: call.output_column_id,
        name: call.name.clone(),
        distinct: call.distinct,
        source: call.source.try_rewrite_parts(
            |arguments| {
                arguments
                    .iter()
                    .map(|arg| substitute_scalar(arena, *arg, defs, control))
                    .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()
            },
            |_| Ok::<_, crate::compiler::SqlCompileError>(vec![]),
        )?,
    }))
}

fn substitute_sort_key(
    arena: &mut ScalarArena,
    key: &SortKey,
    defs: &HashMap<ColumnId, ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<SortKey, crate::compiler::SqlCompileError> {
    Ok(SortKey {
        expr: substitute_scalar(arena, key.expr, defs, control)?,
        asc: key.asc,
        nulls_first: key.nulls_first,
        display: key.display.clone(),
    })
}

fn peel_join_spine_memo(
    node: &MExpr,
    memo: &Memo,
    predicates: &mut Vec<ScalarId>,
) -> Option<(ScanOp, Option<JoinShape>)> {
    let mut n = node.clone();
    let mut filters = Vec::new();
    while let Operator::LogicalFilter(f) = &n.op {
        filters.push(f.predicate);
        n = first_logical_expr(memo, *n.children.first()?)?;
    }
    let shape = match &n.op {
        Operator::LogicalScan(scan) => {
            predicates.extend(scan.predicates.iter().copied());
            Some((scan.clone(), None))
        }
        Operator::LogicalJoin(join) => {
            if join.join_type != JoinKind::Inner {
                return None;
            }
            let left = first_logical_expr(memo, *n.children.first()?)?;
            let right = first_logical_expr(memo, *n.children.get(1)?)?;

            let (driving, left_joins) = peel_join_spine_memo(&left, memo, predicates)?;
            let right_input = peel_filter_scan_memo(&right, memo, predicates)?;

            let left_columns = join_left_column_ids(&driving.columns, left_joins.as_ref());
            let right_columns = column_id_set(&right_input.scan_columns);
            let (edges, residuals) =
                split_join_condition(&memo.scalars, join.condition, &left_columns, &right_columns);
            if edges.is_empty() {
                return None;
            }
            predicates.extend(residuals);

            let mut shape = left_joins.unwrap_or(JoinShape {
                inputs: Vec::new(),
                equi_edges: Vec::new(),
            });
            shape.inputs.push(right_input);
            shape.equi_edges.extend(edges);
            Some((driving, Some(shape)))
        }
        _ => None,
    }?;
    append_filter_conjuncts(&memo.scalars, filters, predicates);
    Some(shape)
}

fn peel_filter_scan_memo(
    node: &MExpr,
    memo: &Memo,
    predicates: &mut Vec<ScalarId>,
) -> Option<JoinInput> {
    let mut n = node.clone();
    let mut filters = Vec::new();
    while let Operator::LogicalFilter(f) = &n.op {
        filters.push(f.predicate);
        n = first_logical_expr(memo, *n.children.first()?)?;
    }
    let Operator::LogicalScan(scan) = &n.op else {
        return None;
    };
    if scan.mv_rewritten_from.is_some() {
        return None;
    }
    predicates.extend(scan.predicates.iter().copied());
    append_filter_conjuncts(&memo.scalars, filters, predicates);
    Some(JoinInput {
        table: scan.table.clone(),
        scan_columns: scan.columns.clone(),
    })
}

/// Peel a left-deep inner-join spine (or a bare scan) at the bottom of the
/// SPJG shape, including its enclosing filter chain. Returns the driving scan
/// and the optional join shape. Predicates pushed
/// onto join inputs and residual (non-equi) join conjuncts are appended to
/// `predicates` (the descriptor keeps a single flat predicate list). Rejects
/// any non-`Inner` join kind, a right child that is not `Filter*->Scan`, and
/// any non-scan/non-join leaf.
fn peel_join_spine_opt<'a>(
    node: &'a OptExpr,
    arena: &ScalarArena,
    predicates: &mut Vec<ScalarId>,
) -> Result<(&'a ScanOp, Option<JoinShape>), String> {
    let mut n = node;
    let mut filters = Vec::new();
    while let Operator::LogicalFilter(f) = &n.op {
        filters.push(f.predicate);
        n = n
            .children
            .first()
            .ok_or_else(|| "filter without child in MV rewrite join spine".to_string())?;
    }
    match &n.op {
        Operator::LogicalScan(scan) => {
            predicates.extend(scan.predicates.iter().copied());
            append_filter_conjuncts(arena, filters, predicates);
            Ok((scan, None))
        }
        Operator::LogicalJoin(join) => {
            if join.join_type != JoinKind::Inner {
                return Err(format!(
                    "unsupported join kind for MV rewrite: {:?}",
                    join.join_type
                ));
            }
            let left = n
                .children
                .first()
                .ok_or_else(|| "inner join without left child in MV rewrite shape".to_string())?;
            let right = n
                .children
                .get(1)
                .ok_or_else(|| "inner join without right child in MV rewrite shape".to_string())?;

            // Left-deep: recurse the left spine; the right child must reduce to
            // Filter*->Scan (one base input). A right-side join is rejected.
            let (driving, left_joins) = peel_join_spine_opt(left, arena, predicates)?;
            let right_input = peel_filter_scan_opt(right, arena, predicates)?;

            let left_columns = join_left_column_ids(&driving.columns, left_joins.as_ref());
            let right_columns = column_id_set(&right_input.scan_columns);
            let (edges, residuals) =
                split_join_condition(arena, join.condition, &left_columns, &right_columns);
            if edges.is_empty() {
                return Err("inner join without equi edge in MV rewrite shape".to_string());
            }
            predicates.extend(residuals);

            let mut shape = left_joins.unwrap_or(JoinShape {
                inputs: Vec::new(),
                equi_edges: Vec::new(),
            });
            shape.inputs.push(right_input);
            shape.equi_edges.extend(edges);
            append_filter_conjuncts(arena, filters, predicates);
            Ok((driving, Some(shape)))
        }
        _ => Err(format!(
            "not an SPJG base shape: unexpected node {:?}",
            std::mem::discriminant(&n.op)
        )),
    }
}

/// Peel one join input's `Filter*->Scan`, pushing its predicates into
/// `predicates`. Rejects a nested join (right-deep/bushy) or any non-scan leaf.
fn peel_filter_scan_opt(
    node: &OptExpr,
    arena: &ScalarArena,
    predicates: &mut Vec<ScalarId>,
) -> Result<JoinInput, String> {
    let mut n = node;
    let mut filters = Vec::new();
    while let Operator::LogicalFilter(f) = &n.op {
        filters.push(f.predicate);
        n = n
            .children
            .first()
            .ok_or_else(|| "filter without child in MV rewrite join input".to_string())?;
    }
    let Operator::LogicalScan(scan) = &n.op else {
        return Err(format!(
            "unsupported join input shape (only Filter*->Scan): {:?}",
            std::mem::discriminant(&n.op)
        ));
    };
    predicates.extend(scan.predicates.iter().copied());
    append_filter_conjuncts(arena, filters, predicates);
    Ok(JoinInput {
        table: scan.table.clone(),
        scan_columns: scan.columns.clone(),
    })
}

fn append_filter_conjuncts(
    arena: &ScalarArena,
    filters: Vec<ScalarId>,
    predicates: &mut Vec<ScalarId>,
) {
    for root in filters.into_iter().rev() {
        scalar_expr::split_conjuncts(arena, root, predicates);
    }
}

/// Split a join `ON` condition into equi-join edges (`col = col`) and residual
/// conjuncts (everything else). A `None` condition (e.g. a cross join, which we
/// reject earlier anyway) yields two empty vectors.
fn split_join_condition(
    arena: &ScalarArena,
    condition: Option<ScalarId>,
    left_columns: &HashSet<ColumnId>,
    right_columns: &HashSet<ColumnId>,
) -> (Vec<EquiEdge>, Vec<ScalarId>) {
    let Some(cond) = condition else {
        return (Vec::new(), Vec::new());
    };
    let mut conjuncts: Vec<ScalarId> = Vec::new();
    scalar_expr::split_conjuncts(arena, cond, &mut conjuncts);

    let mut edges = Vec::new();
    let mut residuals = Vec::new();
    for c in conjuncts {
        let edge = match crate::common::binary_operator::scalar_comparison(arena, c) {
            Some((BinOp::Eq, [left, right]))
                if [left, right].into_iter().all(|operand| {
                    crate::common::binary_operator::permits_equality_substitution(
                        arena.value_type(operand),
                    )
                }) =>
            {
                match (arena.node(left), arena.node(right)) {
                    (ScalarNode::ColumnRef(l), ScalarNode::ColumnRef(r)) => {
                        normalize_equi_edge(*l, *r, left_columns, right_columns)
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        match edge {
            Some(e) => edges.push(e),
            None => residuals.push(c),
        }
    }
    debug_assert!(
        edges
            .iter()
            .all(|edge| left_columns.contains(&edge.left) && right_columns.contains(&edge.right))
    );
    (edges, residuals)
}

fn normalize_equi_edge(
    left_expr: ColumnId,
    right_expr: ColumnId,
    left_columns: &HashSet<ColumnId>,
    right_columns: &HashSet<ColumnId>,
) -> Option<EquiEdge> {
    match (
        join_side(left_expr, left_columns, right_columns),
        join_side(right_expr, left_columns, right_columns),
    ) {
        (Some(JoinSide::Left), Some(JoinSide::Right)) => Some(EquiEdge {
            left: left_expr,
            right: right_expr,
        }),
        (Some(JoinSide::Right), Some(JoinSide::Left)) => Some(EquiEdge {
            left: right_expr,
            right: left_expr,
        }),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum JoinSide {
    Left,
    Right,
}

fn join_side(
    column: ColumnId,
    left_columns: &HashSet<ColumnId>,
    right_columns: &HashSet<ColumnId>,
) -> Option<JoinSide> {
    match (
        left_columns.contains(&column),
        right_columns.contains(&column),
    ) {
        (true, false) => Some(JoinSide::Left),
        (false, true) => Some(JoinSide::Right),
        _ => None,
    }
}

fn join_left_column_ids(
    driving_columns: &[OutputColumn],
    joins: Option<&JoinShape>,
) -> HashSet<ColumnId> {
    let mut columns = column_id_set(driving_columns);
    if let Some(joins) = joins {
        for input in &joins.inputs {
            columns.extend(input.scan_columns.iter().map(|c| c.column_id));
        }
    }
    columns
}

fn column_id_set(columns: &[OutputColumn]) -> HashSet<ColumnId> {
    columns.iter().map(|c| c.column_id).collect()
}

pub(crate) fn substitute_scalar(
    arena: &mut ScalarArena,
    expr: ScalarId,
    defs: &HashMap<ColumnId, ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    if let ScalarNode::ColumnRef(column_id) = arena.node(expr)
        && let Some(replacement) = defs.get(column_id)
    {
        return Ok(*replacement);
    }
    let original = arena.node(expr).clone();
    let rewritten = match original {
        ScalarNode::Let {
            binding,
            initializer,
            body,
        } => ScalarNode::Let {
            binding,
            initializer: substitute_scalar(arena, initializer, defs, control)?,
            body: substitute_scalar(arena, body, defs, control)?,
        },
        ScalarNode::ColumnRef(_)
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => {
            return Ok(expr);
        }
        ScalarNode::BooleanConnective { op, left, right } => ScalarNode::BooleanConnective {
            op,
            left: substitute_scalar(arena, left, defs, control)?,
            right: substitute_scalar(arena, right, defs, control)?,
        },
        ScalarNode::FunctionCall {
            name,
            args,
            distinct,
            binding,
            volatility,
        } => ScalarNode::FunctionCall {
            name,
            args: args
                .into_iter()
                .map(|arg| substitute_scalar(arena, arg, defs, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            distinct,
            binding,
            volatility,
        },
        ScalarNode::AggregateCall {
            occurrence,
            filter,
            name,
            args,
            distinct,
            order_by,
            resolved,
        } => ScalarNode::AggregateCall {
            occurrence,
            filter: filter
                .map(|id| substitute_scalar(arena, id, defs, control))
                .transpose()?,
            name,
            args: args
                .into_iter()
                .map(|arg| substitute_scalar(arena, arg, defs, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            distinct,
            order_by: order_by
                .iter()
                .map(|key| substitute_sort_key(arena, key, defs, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            resolved,
        },
        ScalarNode::Cast {
            cast_mode,
            child,
            target,
            decimal_overflow_policy,
        } => ScalarNode::Cast {
            cast_mode,
            child: substitute_scalar(arena, child, defs, control)?,
            target,
            decimal_overflow_policy,
        },
        ScalarNode::IsNull { child, negated } => ScalarNode::IsNull {
            child: substitute_scalar(arena, child, defs, control)?,
            negated,
        },
        ScalarNode::Case {
            ieee_float_equality,
            operand,
            when_then,
            else_expr,
        } => ScalarNode::Case {
            ieee_float_equality,
            operand: operand
                .map(|item| substitute_scalar(arena, item, defs, control))
                .transpose()?,
            when_then: when_then
                .into_iter()
                .map(|(when, then)| {
                    Ok((
                        substitute_scalar(arena, when, defs, control)?,
                        substitute_scalar(arena, then, defs, control)?,
                    ))
                })
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            else_expr: else_expr
                .map(|item| substitute_scalar(arena, item, defs, control))
                .transpose()?,
        },
        ScalarNode::Nested(inner) => {
            ScalarNode::Nested(substitute_scalar(arena, inner, defs, control)?)
        }
        ScalarNode::WindowCall {
            name,
            args,
            distinct,
            binding,
            function_order_by,
            aggregate_binding,
            partition_by,
            order_by,
            window_frame,
            ignore_nulls,
        } => ScalarNode::WindowCall {
            name,
            args: args
                .into_iter()
                .map(|arg| substitute_scalar(arena, arg, defs, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            distinct,
            binding,
            function_order_by: function_order_by
                .iter()
                .map(|key| substitute_sort_key(arena, key, defs, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            aggregate_binding,
            partition_by: partition_by
                .into_iter()
                .map(|item| substitute_scalar(arena, item, defs, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            order_by: order_by
                .iter()
                .map(|key| substitute_sort_key(arena, key, defs, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            window_frame,
            ignore_nulls,
        },
        ScalarNode::LambdaFunction { params, body } => ScalarNode::LambdaFunction {
            params,
            body: substitute_scalar(arena, body, defs, control)?,
        },
        ScalarNode::Lambda { params, body } => ScalarNode::Lambda {
            params,
            body: substitute_scalar(arena, body, defs, control)?,
        },
    };
    arena.intern_observed(rewritten, arena.value_type(expr).clone(), control)
}

fn scalar_children(node: &ScalarNode) -> Vec<ScalarId> {
    match node {
        ScalarNode::ColumnRef(_)
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => {
            vec![]
        }
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => vec![*left, *right],
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child) => vec![*child],
        ScalarNode::FunctionCall { args, .. } | ScalarNode::AggregateCall { args, .. } => {
            args.clone()
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => vec![*body],
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            let mut out = Vec::with_capacity(operand.iter().count() + when_then.len() * 2 + 1);
            out.extend(operand.iter().copied());
            for (when, then) in when_then {
                out.push(*when);
                out.push(*then);
            }
            out.extend(else_expr.iter().copied());
            out
        }
        ScalarNode::WindowCall {
            args, partition_by, ..
        } => {
            let mut out = Vec::with_capacity(args.len() + partition_by.len());
            out.extend(args.iter().copied());
            out.extend(partition_by.iter().copied());
            out
        }
    }
}

pub(crate) fn column_ref(
    arena: &mut ScalarArena,
    c: &OutputColumn,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    arena.remember_project_output_display(c.column_id, None, c.name.clone());
    arena.intern_observed(
        ScalarNode::ColumnRef(c.column_id),
        c.value_type.clone(),
        control,
    )
}

#[cfg(test)]
mod tests;
