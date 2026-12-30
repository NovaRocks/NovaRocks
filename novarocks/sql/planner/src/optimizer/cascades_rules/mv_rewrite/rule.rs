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

//! The MvRewrite Cascades transformation rule.
//!
//! Given a set of prepared `MvRewriteCandidate`s, this rule extracts the SPJG
//! view of each matched memo subtree (`SpjgDescriptor::from_memo`), checks each
//! candidate for table identity + predicate containment + aggregate rollup
//! compatibility, and — when all checks pass — injects an alternative
//! expression that reads the MV's materialized target table instead of the base
//! table. The alternative is added to the SAME memo group, so the cost-based
//! search later picks whichever is cheaper.
//!
//! StarRocks counterparts: MaterializedViewRewriter /
//! AggregatedMaterializedViewRewriter.

use crate::column_value_type::ColumnValueType;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use crate::column_id::ColumnId;
use crate::common::{LiteralValue, OutputColumn};
use crate::optimizer::memo::{GroupId, MExpr, MExprId, Memo};
use crate::optimizer::operator::{
    AggregateOutputLayout, FilterOp, LogicalAggregateOp, Operator, ProjectOp, ScalarAggregateSpec,
    ScalarProjectItem, ScanOp,
};
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::scalar::{
    ColumnDisplay, HashableLiteral, ScalarArena, ScalarId, ScalarNode, SortKey,
};
use crate::optimizer::scalar_expr;
use crate::planner::payload::MvRewriteSelection;

use super::aggregate_rollup::{RollupKind, can_compensate_groups, plan_rollup};
use super::column_mapping::{MvColumnMap, NormExpr, normalize};
use super::descriptor::{MatchedShape, SpjgDescriptor, SpjgOutputExpr};
use super::predicate_split::check_ordered_containment;
use super::{MvRewriteCandidate, RULE_NAME};

pub(crate) struct MvRewriteRule {
    candidates: Vec<MvRewriteCandidate>,
    /// (matched MExpr id, candidate index) pairs already attempted. The
    /// explore loop re-visits expressions every round; without this guard
    /// each round would mint fresh child groups forever.
    applied: Mutex<HashSet<(MExprId, usize)>>,
}

impl MvRewriteRule {
    pub(crate) fn new(candidates: Vec<MvRewriteCandidate>) -> Self {
        Self {
            candidates: candidates
                .into_iter()
                .filter(|candidate| candidate.selection.is_some())
                .collect(),
            applied: Mutex::new(HashSet::new()),
        }
    }
}

impl Rule for MvRewriteRule {
    fn name(&self) -> &str {
        RULE_NAME
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(
            op,
            Operator::LogicalAggregate(_) | Operator::LogicalFilter(_) | Operator::LogicalScan(_)
        )
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Some((query, shape)) = SpjgDescriptor::from_memo(expr, memo, control)? else {
            return Ok(vec![]);
        };
        let mut out = Vec::new();
        for (idx, cand) in self.candidates.iter().enumerate() {
            {
                let mut applied = self.applied.lock().expect("mv rewrite applied set");
                if !applied.insert((expr.id, idx)) {
                    continue;
                }
            }
            if let Some(alt) = try_rewrite(&query, &shape, cand, memo, control)? {
                out.push(alt);
            }
        }
        Ok(out)
    }
}

enum AggregateOutputPosition {
    GroupKey(usize),
    Aggregate(usize),
}

fn aggregate_output_position(
    layout: &AggregateOutputLayout,
    column_id: ColumnId,
) -> Option<AggregateOutputPosition> {
    if let Some((idx, _)) = layout
        .group_key_columns
        .iter()
        .enumerate()
        .find(|(_, column)| column.column_id == column_id)
    {
        return Some(AggregateOutputPosition::GroupKey(idx));
    }
    layout
        .aggregate_columns
        .iter()
        .enumerate()
        .find(|(_, column)| column.column_id == column_id)
        .map(|(idx, _)| AggregateOutputPosition::Aggregate(idx))
}

fn remap_visible_outputs_to_layout(
    visible_outputs: &[OutputColumn],
    original_layout: &AggregateOutputLayout,
    rewritten_layout: &AggregateOutputLayout,
) -> Option<Vec<OutputColumn>> {
    visible_outputs
        .iter()
        .map(|visible| {
            let mut output = visible.clone();
            output.column_id = match aggregate_output_position(original_layout, visible.column_id)?
            {
                AggregateOutputPosition::GroupKey(idx) => {
                    rewritten_layout.group_key_columns[idx].column_id
                }
                AggregateOutputPosition::Aggregate(idx) => {
                    rewritten_layout.aggregate_columns[idx].column_id
                }
            };
            Some(output)
        })
        .collect()
}

macro_rules! candidate {
    ($value:expr) => {
        match $value {
            Some(value) => value,
            None => return Ok(None),
        }
    };
}

fn try_rewrite(
    query: &SpjgDescriptor,
    shape: &MatchedShape,
    cand: &MvRewriteCandidate,
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<NewExpr>, crate::compiler::SqlCompileError> {
    use crate::compiler::SqlCompileError;
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = try_rewrite_candidate(query, shape, cand, memo, control);
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.step()?;
    work.finish()?;
    result
}

fn try_rewrite_candidate(
    query: &SpjgDescriptor,
    shape: &MatchedShape,
    cand: &MvRewriteCandidate,
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<NewExpr>, crate::compiler::SqlCompileError> {
    macro_rules! binding_candidate {
        ($value:expr) => {
            match $value {
                Ok(value) => value,
                Err(
                    error @ (crate::compiler::SqlCompileError::Cancelled
                    | crate::compiler::SqlCompileError::DeadlineExceeded
                    | crate::compiler::SqlCompileError::ResourceExhausted),
                ) => return Err(error),
                Err(_) => return Ok(None),
            }
        };
    }

    if query.joins.is_some()
        || !accepts_shape(
            &query.table,
            matches!(shape, MatchedShape::Spjg { .. }),
            &cand.mv,
        )
    {
        return Ok(None);
    }
    let q_names = query.base_name_of();
    let m_names = cand.mv.base_name_of();

    // 2. Predicate containment + compensation (still over base columns).
    let containment = candidate!(check_ordered_containment(
        &query.predicates,
        &memo.scalars,
        &cand.mv.predicates,
        &cand.mv_scalars,
        &q_names,
        &m_names,
        control,
    )?);
    if let Some(aggregate) = &cand.mv.aggregate
        && !can_compensate_groups(
            &containment.compensation,
            &memo.scalars,
            &q_names,
            aggregate,
            &cand.mv_scalars,
            &m_names,
            control,
        )?
    {
        return Ok(None);
    }

    // 3. Consume the candidate's frozen output-to-target binding.
    if cand.output_targets.len() != cand.mv.outputs.len() {
        return Ok(None);
    }
    let mut scan_columns: Vec<OutputColumn> = Vec::new();
    let mut dims: Vec<(NormExpr, OutputColumn)> = Vec::new();
    let mut agg_cols: Vec<Option<OutputColumn>> = vec![None; cand.mv.outputs.len()];
    for (i, mv_out) in cand.mv.outputs.iter().enumerate() {
        let col_def = candidate!(cand.target_table.columns.get(cand.output_targets[i]));
        let storage_type = candidate!(col_def.declared_value_type().ok());
        let source_type = match &mv_out.expr {
            SpjgOutputExpr::Dimension(expr) => cand.mv_scalars.value_type(*expr),
            SpjgOutputExpr::Aggregate(call) => match &call.source.binding().selected.result_type {
                novarocks_functions::FunctionResultType::Scalar(ty) => ty,
                novarocks_functions::FunctionResultType::Relation(_) => return Ok(None),
            },
        };
        let mut type_work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::LowerProgram,
        )?;
        // ADR-0420 permits wider root nullability in storage. Keep the
        // connector's exact declaration on every scan and aggregate input.
        let compatible = (!source_type.nullable() || storage_type.nullable())
            && source_type
                .same_physical_binding_ignoring_root_nullability_observed(&storage_type, || {
                    type_work.step()
                })?;
        type_work.finish()?;
        if !compatible {
            return Ok(None);
        }
        let value_type = storage_type;
        let id = memo.factory.create(
            Some(cand.target_table.name.clone()),
            col_def.name.clone(),
            value_type.clone(),
        );
        let oc = OutputColumn {
            column_id: id,
            name: col_def.name.clone(),
            value_type,

            is_internal: false,
        };
        scan_columns.push(oc.clone());
        match &mv_out.expr {
            SpjgOutputExpr::Dimension(e) => {
                // Never substitute a nullable slot for a required operand.
                // Other outputs can still answer the query independently.
                if oc.value_type.nullable() != source_type.nullable() {
                    continue;
                }
                dims.push((
                    candidate!(normalize(&cand.mv_scalars, *e, &m_names, control)?),
                    oc,
                ));
            }
            SpjgOutputExpr::Aggregate(_) => agg_cols[i] = Some(oc),
        }
    }
    let col_map = candidate!(MvColumnMap::try_new(dims, control)?);

    // 4. Compensation predicates rewritten onto MV columns. For SPJG MVs
    //    they may only land on group-key columns (spec §6.3): aggregate
    //    columns are not row-filterable. MvColumnMap only contains
    //    Dimension outputs, so any compensation touching an aggregate
    //    column simply fails to rewrite -> candidate dropped.
    let compensation: Vec<ScalarId> = candidate!(
        containment
            .compensation
            .iter()
            .map(|p| col_map.rewrite_compensation(
                &mut memo.scalars,
                *p,
                &q_names,
                cand.mv.aggregate.is_some(),
                control
            ))
            .map(Result::transpose)
            .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
            .transpose()?
    );
    let mut compensation_required_columns = HashSet::new();
    for predicate in &compensation {
        collect_required_columns(
            &memo.scalars,
            *predicate,
            &mut compensation_required_columns,
        );
    }

    // 5. Build the operator chain bottom-up.
    let rewrite_selection = candidate!(selected_candidate_marker(
        &cand.mv_name,
        query,
        cand.selection
            .as_ref()
            .expect("MV rewrite rule retains only publication-proven candidates"),
    ));
    let scan_group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalScan(ScanOp {
            database: cand.target_database.clone(),
            table: cand.target_table.clone(),
            alias: None,
            stats_ref: Some(cand.target_stats_ref),
            columns: scan_columns.clone(),
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: Some(rewrite_selection),
        }),
        children: vec![],
    });
    let mut child_group = scan_group;
    if !compensation.is_empty() {
        let predicate = candidate!(scalar_expr::combine_conjuncts(
            &mut memo.scalars,
            compensation,
            control
        )?);
        child_group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalFilter(FilterOp { predicate }),
            children: vec![scan_group],
        });
    }

    // 6. Top operator: reproduce the matched group's output ColumnIds.
    Ok(match (shape, &cand.mv.aggregate) {
        // SPJ query on SPJ MV: Project binding original output ids.
        (MatchedShape::Spj, None) => {
            let items = candidate!(
                query
                    .outputs
                    .iter()
                    .map(|o| {
                        let SpjgOutputExpr::Dimension(e) = &o.expr else {
                            return Ok(None);
                        };
                        let expr = candidate!(col_map.rewrite(
                            &mut memo.scalars,
                            *e,
                            &q_names,
                            control
                        )?);
                        Ok(Some(project_item(
                            &mut memo.scalars,
                            expr,
                            o.name.clone(),
                            o.column_id,
                        )))
                    })
                    .map(Result::transpose)
                    .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                    .transpose()?
            );
            let mut required_columns = compensation_required_columns.clone();
            collect_project_required_columns(&memo.scalars, &items, &mut required_columns);
            set_mv_scan_required_columns(memo, scan_group, &scan_columns, &required_columns);
            Some(NewExpr {
                op: Operator::LogicalProject(ProjectOp {
                    items,
                    output_qualifier: None,
                }),
                children: vec![child_group],
            })
        }
        // SPJ query cannot read an aggregated MV (detail rows are gone).
        (MatchedShape::Spj, Some(_)) => None,
        // SPJG query on SPJ MV: keep the query aggregate, args rewritten.
        (MatchedShape::Spjg { original_agg }, None) => {
            let group_by = candidate!(
                original_agg
                    .group_by
                    .iter()
                    .map(|expr| col_map.rewrite(&mut memo.scalars, *expr, &q_names, control))
                    .map(Result::transpose)
                    .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                    .transpose()?
            );
            let aggregates = candidate!(
                original_agg
                    .aggregates
                    .iter()
                    .map(|c| rewrite_aggregate_to_mv(
                        &mut memo.scalars,
                        c,
                        &col_map,
                        &q_names,
                        control
                    ))
                    .map(Result::transpose)
                    .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                    .transpose()?
            );
            let mut required_columns = compensation_required_columns.clone();
            for expr in &group_by {
                collect_required_columns(&memo.scalars, *expr, &mut required_columns);
            }
            for aggregate in &aggregates {
                collect_aggregate_required_columns(&memo.scalars, aggregate, &mut required_columns);
            }
            set_mv_scan_required_columns(memo, scan_group, &scan_columns, &required_columns);
            // DISTINCT over an SPJ MV is sound (detail rows preserved); args
            // were rewritten like any other above, so no special handling.
            Some(NewExpr {
                op: Operator::LogicalAggregate(LogicalAggregateOp::single(
                    group_by,
                    aggregates,
                    original_agg.output_layout.clone(),
                    original_agg.output_columns.clone(),
                )),
                children: vec![child_group],
            })
        }
        // SPJG query on SPJG MV: direct mapping or rollup.
        (MatchedShape::Spjg { original_agg }, Some(mv_agg)) => {
            let plan = candidate!(plan_rollup(
                &original_agg.group_by,
                &original_agg.aggregates,
                &memo.scalars,
                &q_names,
                mv_agg,
                &cand.mv.outputs,
                &cand.mv_scalars,
                &m_names,
                control,
            )?);
            match plan.kind {
                RollupKind::Direct => {
                    // One row per group already: Project binding the original
                    // visible output ids.
                    let mut items: Vec<ScalarProjectItem> = Vec::new();
                    for oc in &original_agg.output_columns {
                        let expr = match candidate!(aggregate_output_position(
                            &original_agg.output_layout,
                            oc.column_id,
                        )) {
                            AggregateOutputPosition::GroupKey(idx) => candidate!(col_map.rewrite(
                                &mut memo.scalars,
                                original_agg.group_by[idx],
                                &q_names,
                                control
                            )?),
                            AggregateOutputPosition::Aggregate(idx) => {
                                let item = &plan.items[idx];
                                let mv_col = candidate!(agg_cols[item.mv_output_index].clone());
                                let value = column_ref(&mut memo.scalars, &mv_col, control)?;
                                let call = &original_agg.aggregates[idx];
                                // Restore COUNT's non-null result using the same typed
                                // projection as a count rollup. A cast preserves NULL.
                                if call.name.eq_ignore_ascii_case("count")
                                    && mv_col.value_type.nullable()
                                    && !oc.value_type.nullable()
                                {
                                    binding_candidate!(coalesce_zero(
                                        memo.function_catalog().snapshot().as_ref(),
                                        &mut memo.scalars,
                                        value,
                                        oc,
                                        call.source.binding().decimal_overflow_policy(),
                                        control,
                                    ))
                                } else {
                                    value
                                }
                            }
                        };
                        let mut type_work = novarocks_scalar_types::CompileCheckpoints::try_new(
                            control,
                            novarocks_scalar_types::CompilePhase::LowerProgram,
                        )?;
                        let same_type = memo
                            .scalars
                            .value_type(expr)
                            .exactly_equals_observed::<novarocks_functions::ConstantError>(
                            &oc.value_type,
                            || type_work.step().map_err(Into::into),
                        )?;
                        type_work.finish()?;
                        if !same_type {
                            return Ok(None);
                        }
                        items.push(project_item(
                            &mut memo.scalars,
                            expr,
                            oc.name.clone(),
                            oc.column_id,
                        ));
                    }
                    let mut required_columns = compensation_required_columns.clone();
                    collect_project_required_columns(&memo.scalars, &items, &mut required_columns);
                    set_mv_scan_required_columns(
                        memo,
                        scan_group,
                        &scan_columns,
                        &required_columns,
                    );
                    Some(NewExpr {
                        op: Operator::LogicalProject(ProjectOp {
                            items,
                            output_qualifier: None,
                        }),
                        children: vec![child_group],
                    })
                }
                RollupKind::Rollup => {
                    let group_by = candidate!(
                        original_agg
                            .group_by
                            .iter()
                            .map(|expr| col_map.rewrite(
                                &mut memo.scalars,
                                *expr,
                                &q_names,
                                control
                            ))
                            .map(Result::transpose)
                            .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                            .transpose()?
                    );
                    let needs_coalesce = plan.items.iter().any(|i| i.needs_coalesce);
                    // The visible query layout must already describe its
                    // exact expression/binding sources. A rollup cannot repair
                    // a foreign published type by retaining its column id.
                    for (expr, output) in group_by
                        .iter()
                        .zip(&original_agg.output_layout.group_key_columns)
                    {
                        if !same_output_type(
                            memo.scalars.value_type(*expr),
                            &output.value_type,
                            control,
                        )? {
                            return Ok(None);
                        }
                    }
                    let mut aggregate_columns = Vec::new();
                    let mut aggregates = Vec::new();
                    for (idx, item) in plan.items.iter().enumerate() {
                        let original_column = &original_agg.output_layout.aggregate_columns[idx];
                        let original_result = match &original_agg.aggregates[idx]
                            .source
                            .binding()
                            .selected
                            .result_type
                        {
                            novarocks_functions::FunctionResultType::Scalar(ty) => ty,
                            novarocks_functions::FunctionResultType::Relation(_) => {
                                return Ok(None);
                            }
                        };
                        if !same_output_type(original_result, &original_column.value_type, control)?
                        {
                            return Ok(None);
                        }
                        let mv_col = candidate!(agg_cols[item.mv_output_index].clone());
                        let arg = column_ref(&mut memo.scalars, &mv_col, control)?;
                        let resolved = binding_candidate!(
                            crate::optimizer::scalar::resolve_aggregate_binding(
                                memo.function_catalog(),
                                &memo.scalars,
                                item.rollup_fn,
                                &[arg],
                                &[],
                                true,
                                original_agg.aggregates[idx]
                                    .source
                                    .binding()
                                    .decimal_overflow_policy(),
                                control,
                            )
                        );
                        let result_type = match &resolved.selected.result_type {
                            novarocks_functions::FunctionResultType::Scalar(ty) => ty,
                            novarocks_functions::FunctionResultType::Relation(_) => {
                                return Ok(None);
                            }
                        };
                        // SUM used for COUNT may produce successful
                        // NULL before COALESCE. Only its selected owner can
                        // author that temporary column's complete value type.
                        if !item.needs_coalesce
                            && !same_output_type(result_type, &original_column.value_type, control)?
                        {
                            return Ok(None);
                        }
                        let mut column = original_column.clone();
                        column.value_type = result_type.clone();
                        if needs_coalesce {
                            column.column_id = memo.factory.create(
                                None,
                                column.name.clone(),
                                column.value_type.clone(),
                            );
                        }
                        aggregates.push(ScalarAggregateSpec {
                            output_column_id: column.column_id,
                            name: item.rollup_fn.to_string(),
                            distinct: false,
                            source: crate::binding::AggregateArgumentSource::logical_update(
                                vec![arg],
                                vec![],
                                resolved,
                            ),
                        });
                        aggregate_columns.push(column);
                    }
                    let output_layout = AggregateOutputLayout::new(
                        original_agg.output_layout.group_key_columns.clone(),
                        aggregate_columns,
                    );
                    let mut required_columns = compensation_required_columns.clone();
                    for expr in &group_by {
                        collect_required_columns(&memo.scalars, *expr, &mut required_columns);
                    }
                    for aggregate in &aggregates {
                        collect_aggregate_required_columns(
                            &memo.scalars,
                            aggregate,
                            &mut required_columns,
                        );
                    }
                    set_mv_scan_required_columns(
                        memo,
                        scan_group,
                        &scan_columns,
                        &required_columns,
                    );
                    let mut aggregate_visible_outputs =
                        candidate!(remap_visible_outputs_to_layout(
                            &original_agg.output_columns,
                            &original_agg.output_layout,
                            &output_layout,
                        ));
                    for (output, original) in aggregate_visible_outputs
                        .iter_mut()
                        .zip(&original_agg.output_columns)
                    {
                        let (source, target) = match candidate!(aggregate_output_position(
                            &original_agg.output_layout,
                            original.column_id,
                        )) {
                            AggregateOutputPosition::GroupKey(idx) => (
                                &original_agg.output_layout.group_key_columns[idx],
                                &output_layout.group_key_columns[idx],
                            ),
                            AggregateOutputPosition::Aggregate(idx) => (
                                &original_agg.output_layout.aggregate_columns[idx],
                                &output_layout.aggregate_columns[idx],
                            ),
                        };
                        if !same_output_type(&original.value_type, &source.value_type, control)? {
                            return Ok(None);
                        }
                        output.value_type = target.value_type.clone();
                    }
                    let agg_op = Operator::LogicalAggregate(LogicalAggregateOp::single(
                        group_by,
                        aggregates,
                        output_layout.clone(),
                        aggregate_visible_outputs,
                    ));
                    if !needs_coalesce {
                        return Ok(Some(NewExpr {
                            op: agg_op,
                            children: vec![child_group],
                        }));
                    }
                    // COUNT rollup: restore its exact visible type with COALESCE.
                    let agg_group = memo.new_group(MExpr {
                        id: memo.next_expr_id(),
                        op: agg_op,
                        children: vec![child_group],
                    });
                    let function_catalog = memo.function_catalog().snapshot();
                    let items: Vec<ScalarProjectItem> =
                        candidate!(
                        original_agg
                            .output_columns
                            .iter()
                            .map(|oc| {
                                let expr = match candidate!(aggregate_output_position(
                                    &original_agg.output_layout,
                                    oc.column_id,
                                )) {
                                    AggregateOutputPosition::GroupKey(idx) => column_ref(
                                        &mut memo.scalars,
                                        &output_layout.group_key_columns[idx],
                                        control,
                                    )?,
                                    AggregateOutputPosition::Aggregate(idx) => {
                                        let inner = column_ref(
                                            &mut memo.scalars,
                                            &output_layout.aggregate_columns[idx],
                                            control,
                                        )?;
                                        if plan.items[idx].needs_coalesce {
                                            binding_candidate!(coalesce_zero(
                                                function_catalog.as_ref(),
                                                &mut memo.scalars,
                                                inner,
                                                oc,
                                                original_agg.aggregates[idx].source.binding()
                                                    .decimal_overflow_policy(),
                                                control,
                                            ))
                                        } else {
                                            inner
                                        }
                                    }
                                };
                                if !same_output_type(
                                    memo.scalars.value_type(expr),
                                    &oc.value_type,
                                    control,
                                )? {
                                    return Ok(None);
                                }
                                Ok(Some(project_item(
                                    &mut memo.scalars,
                                    expr,
                                    oc.name.clone(),
                                    oc.column_id,
                                )))
                            })
                            .map(Result::transpose)
                            .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
                    )?;
                    Some(NewExpr {
                        op: Operator::LogicalProject(ProjectOp {
                            items,
                            output_qualifier: None,
                        }),
                        children: vec![agg_group],
                    })
                }
            }
        }
    })
}

/// Necessary before either collecting candidate statistics or matching a
/// Memo expression. A detail scan cannot recover rows from a grouped target.
pub(crate) fn accepts_shape(
    table: &crate::planner::table::TableDef,
    may_aggregate: bool,
    mv: &SpjgDescriptor,
) -> bool {
    mv.joins.is_none()
        && (may_aggregate || mv.aggregate.is_none())
        && same_iceberg_table(table, &mv.table)
}

pub(crate) fn accepts_selection(
    source: &crate::planner::table::SqlScanSource,
    selection: &crate::compiler::SqlMvRewriteSelectionFacts,
) -> bool {
    use crate::planner::table::SqlMvReadSelection;
    let [input] = selection.publication_inputs() else {
        return false;
    };
    source.mv_read_selection() == SqlMvReadSelection::Current
        && input.matches_original_binding(source.binding)
        && input.relation().table_fqn()
            == format!(
                "{}.{}.{}",
                source.table.catalog, source.table.namespace, source.table.table
            )
}

fn selected_candidate_marker(
    mv_name: &str,
    query: &SpjgDescriptor,
    selection: &crate::compiler::SqlMvRewriteSelectionFacts,
) -> Option<MvRewriteSelection> {
    let crate::planner::table::ScanSource::Sql(source) = &query.table.source;
    if !accepts_selection(source, selection) {
        return None;
    }
    let occurrence =
        crate::planner::payload::SqlScanOccurrence::from_scan(source.binding, &query.scan_columns)?;
    Some(MvRewriteSelection::selected(
        mv_name.to_string(),
        selection.publication_id(),
        selection.definition_fingerprint(),
        selection.definition_revision(),
        selection.interpretation_revision(),
        Arc::from(selection.publication_provenance()),
        vec![(
            occurrence,
            selection.publication_inputs()[0].occurrence_id(),
        )],
        selection.publication_inputs().to_vec(),
        selection.publication_target().clone(),
    ))
}

fn column_ref(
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

fn project_item(
    arena: &mut ScalarArena,
    expr: ScalarId,
    output_name: String,
    output_column_id: crate::column_id::ColumnId,
) -> ScalarProjectItem {
    let expr_display = column_display(arena, expr);
    arena.remember_project_output_display(output_column_id, None, output_name.clone());
    ScalarProjectItem {
        expr,
        output_name,
        output_column_id,
        expr_display,
    }
}

fn column_display(arena: &ScalarArena, expr: ScalarId) -> Option<ColumnDisplay> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => arena.column_display(*column_id).cloned(),
        _ => None,
    }
}

fn collect_required_columns(arena: &ScalarArena, expr: ScalarId, out: &mut HashSet<ColumnId>) {
    out.extend(crate::optimizer::topn_proof::collect_column_ids(arena, expr).iter());
}

fn collect_project_required_columns(
    arena: &ScalarArena,
    items: &[ScalarProjectItem],
    out: &mut HashSet<ColumnId>,
) {
    for item in items {
        collect_required_columns(arena, item.expr, out);
    }
}

fn collect_aggregate_required_columns(
    arena: &ScalarArena,
    aggregate: &ScalarAggregateSpec,
    out: &mut HashSet<ColumnId>,
) {
    for arg in aggregate.source.arguments() {
        collect_required_columns(arena, *arg, out);
    }
    for key in aggregate.source.order_by() {
        collect_required_columns(arena, key.expr, out);
    }
}

fn set_mv_scan_required_columns(
    memo: &mut Memo,
    scan_group: GroupId,
    scan_columns: &[OutputColumn],
    required_column_ids: &HashSet<ColumnId>,
) {
    let required_columns = scan_columns
        .iter()
        .filter(|column| required_column_ids.contains(&column.column_id))
        .map(|column| column.column_id)
        .collect::<Vec<_>>();
    let Some(expr) = memo.groups[scan_group].logical_exprs.first_mut() else {
        return;
    };
    let Operator::LogicalScan(scan) = &mut expr.op else {
        return;
    };
    scan.required_columns = Some(required_columns);
}

fn rewrite_aggregate_to_mv(
    arena: &mut ScalarArena,
    call: &ScalarAggregateSpec,
    col_map: &MvColumnMap,
    query_base_names: &std::collections::HashMap<crate::column_id::ColumnId, String>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarAggregateSpec>, crate::compiler::SqlCompileError> {
    let arguments = candidate!(
        call.source
            .arguments()
            .iter()
            .map(|arg| col_map.rewrite(arena, *arg, query_base_names, control))
            .map(Result::transpose)
            .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
            .transpose()?
    );
    let order_by = candidate!(
        call.source
            .order_by()
            .iter()
            .map(|key| rewrite_sort_key(arena, key, col_map, query_base_names, control))
            .map(Result::transpose)
            .collect::<Option<Result<Vec<_>, crate::compiler::SqlCompileError>>>()
            .transpose()?
    );
    Ok(Some(ScalarAggregateSpec {
        output_column_id: call.output_column_id,
        name: call.name.clone(),
        distinct: call.distinct,
        source: call.source.try_rewrite_parts(
            |_| Ok::<_, crate::compiler::SqlCompileError>(arguments),
            |_| Ok::<_, crate::compiler::SqlCompileError>(order_by),
        )?,
    }))
}

fn rewrite_sort_key(
    arena: &mut ScalarArena,
    key: &SortKey,
    col_map: &MvColumnMap,
    query_base_names: &std::collections::HashMap<crate::column_id::ColumnId, String>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<SortKey>, crate::compiler::SqlCompileError> {
    Ok(Some(SortKey {
        expr: candidate!(col_map.rewrite(arena, key.expr, query_base_names, control)?),
        asc: key.asc,
        nulls_first: key.nulls_first,
        display: key.display.clone(),
    }))
}

fn same_output_type(
    source: &novarocks_scalar_types::FunctionValueType,
    output: &novarocks_scalar_types::FunctionValueType,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, crate::compiler::SqlCompileError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::LowerProgram,
    )?;
    let result = source
        .exactly_equals_observed::<novarocks_functions::ConstantError>(output, || {
            work.step().map_err(Into::into)
        })
        .map_err(crate::compiler::SqlCompileError::from);
    if matches!(
        &result,
        Err(crate::compiler::SqlCompileError::Cancelled
            | crate::compiler::SqlCompileError::DeadlineExceeded
            | crate::compiler::SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

fn coalesce_zero(
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    arena: &mut ScalarArena,
    value: ScalarId,
    output: &OutputColumn,
    policy: novarocks_scalar_types::DecimalOverflowPolicy,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    let zero = arena.intern_observed(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(0))),
        (output.value_type.clone())
            .with_nullable(false)
            .expect("valid value root nullability transform"),
        control,
    )?;
    let args = vec![value, zero];
    let binding = crate::optimizer::scalar::resolve_function_binding(
        function_catalog,
        arena,
        "coalesce",
        &args,
        policy,
        control,
    )?;
    let result_type = match &binding.selected.result_type {
        novarocks_functions::FunctionResultType::Scalar(ty) => ty.clone(),
        novarocks_functions::FunctionResultType::Relation(_) => {
            return Err(crate::compiler::SqlCompileError::InvalidRequest(
                "COUNT rollup COALESCE selected a relational result".into(),
            ));
        }
    };
    arena.intern_observed(
        ScalarNode::FunctionCall {
            volatility: crate::functions::FunctionVolatility::Immutable,
            name: "coalesce".to_string(),
            args,
            distinct: false,
            binding,
        },
        result_type,
        control,
    )
}

/// Identity match on `(catalog, namespace, table)` only. `table_uuid` and the
/// snapshot binding are deliberately ignored at this layer: this rule cannot
/// validate MV freshness. Freshness/uuid safety (so a stale MV or a
/// drop+recreate of the base table cannot match) is the responsibility of the
/// engine-side candidate preparation, which only hands the optimizer
/// candidates whose base snapshots match the MV's refresh pins.
fn same_iceberg_table(
    a: &crate::planner::table::TableDef,
    b: &crate::planner::table::TableDef,
) -> bool {
    use crate::planner::table::{ScanSource, SqlScanKind};
    let (ScanSource::Sql(ta), ScanSource::Sql(tb)) = (&a.source, &b.source);
    !matches!(ta.kind, SqlScanKind::TableFunction | SqlScanKind::TableChanges { .. })
        && !matches!(tb.kind, SqlScanKind::TableFunction | SqlScanKind::TableChanges { .. })
        // A stored result covers every row, a sampled read does not.
        && ta.system_samples().is_empty()
        && tb.system_samples().is_empty()
        && ta.table.catalog == tb.table.catalog
        && ta.table.namespace == tb.table.namespace
        && ta.table.table == tb.table.table
}

#[cfg(test)]
mod tests;
