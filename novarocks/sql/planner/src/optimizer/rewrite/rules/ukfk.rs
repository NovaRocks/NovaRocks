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

//! UK/FK-based logical rewrites over frozen SQL table facts.

use crate::compiler::SqlCompileError;
use std::collections::{HashMap, HashSet};

use arrow::datatypes::DataType;
use novarocks_functions::FunctionResultType;
use novarocks_scalar_types::{
    FunctionArgumentType, FunctionValueType, FunctionVolatility, OperatorFunction, ValueLogicalType,
};

use crate::column_id::ColumnId;
use crate::common::{JoinKind, binary_operator};
use crate::optimizer::operator::{
    FilterOp, LogicalJoinOp, Operator, ProjectOp, RowPatternOp, ScalarAggregateSpec,
    ScalarProjectItem, ScanOp, WindowOp,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::collect_output_ids_opt;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;
use crate::planner::table::{ScanSource, SqlUkFkTableFacts};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

pub(crate) struct PruneUkFkJoin;

impl LogicalRewriteRule for PruneUkFkJoin {
    fn name(&self) -> &'static str {
        "PruneUkFkJoin"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Project,
            children: vec![Pattern::Op {
                kind: OpKind::Join,
                children: vec![Pattern::MultiLeaf],
            }],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let settings = ctx.session_settings();
        let table_prune_enabled = settings.enable_query_rewrite_table_prune
            || settings.enable_cbo_table_prune
            || settings.enable_table_prune_on_update;
        if !table_prune_enabled && !settings.enable_ukfk_opt {
            return Ok(RewriteResult::Unchanged);
        }

        let OptExpr {
            op,
            mut children,
            required_output_columns,
        } = expr;
        let Operator::LogicalProject(project) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if children.len() != 1 {
            return Ok(RewriteResult::Unchanged);
        }
        let join_expr = children.remove(0);
        let OptExpr {
            op: join_op,
            children: mut join_children,
            required_output_columns: _,
        } = join_expr;
        let Operator::LogicalJoin(join) = join_op else {
            return Ok(RewriteResult::Unchanged);
        };
        if join_children.len() != 2 {
            return Ok(RewriteResult::Unchanged);
        }
        let right = join_children.remove(1);
        let left = join_children.remove(0);

        let arena_rc = ctx.scalar_arena();

        let retained_side =
            match project_referenced_side(&project.items, &left, &right, &arena_rc.borrow())
                .map_err(SqlCompileError::Compilation)?
            {
                Some(s) => s,
                None => return Ok(RewriteResult::Unchanged),
            };
        let eq_pairs = join_equality_pairs(&join, &left, &right, &arena_rc.borrow())
            .map_err(SqlCompileError::Compilation)?;
        if eq_pairs.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        let left_cols: Vec<String> = eq_pairs.iter().map(|(left, _)| left.clone()).collect();
        let right_cols: Vec<String> = eq_pairs.iter().map(|(_, right)| right.clone()).collect();
        let left_scan = root_scan(&left);
        let right_scan = root_scan(&right);
        let (Some(left_scan), Some(right_scan)) = (left_scan, right_scan) else {
            return Ok(RewriteResult::Unchanged);
        };

        let retained = match (join.join_type, retained_side) {
            (JoinKind::LeftOuter, Side::Left)
                if table_prune_enabled && table_has_unique_key(right_scan, &right_cols) =>
            {
                Some(left.clone())
            }
            (JoinKind::RightOuter, Side::Right)
                if table_prune_enabled && table_has_unique_key(left_scan, &left_cols) =>
            {
                Some(right.clone())
            }
            (JoinKind::Inner, Side::Left)
                if settings.enable_ukfk_opt
                    && foreign_key_matches(left_scan, right_scan, &left_cols, &right_cols) =>
            {
                Some(add_not_null_filter(
                    left.clone(),
                    left_scan,
                    &left_cols,
                    &mut arena_rc.borrow_mut(),
                    &ctx.control_view(),
                )?)
            }
            (JoinKind::Inner, Side::Right)
                if settings.enable_ukfk_opt
                    && foreign_key_matches(right_scan, left_scan, &right_cols, &left_cols) =>
            {
                Some(add_not_null_filter(
                    right.clone(),
                    right_scan,
                    &right_cols,
                    &mut arena_rc.borrow_mut(),
                    &ctx.control_view(),
                )?)
            }
            _ => None,
        };
        let Some(retained) = retained else {
            return Ok(RewriteResult::Unchanged);
        };

        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalProject(project),
            children: vec![retained],
            required_output_columns,
        }))
    }
}

pub(crate) struct EliminateUniqueAggregate;

impl LogicalRewriteRule for EliminateUniqueAggregate {
    fn name(&self) -> &'static str {
        "EliminateUniqueAggregate"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Project,
            children: vec![Pattern::Op {
                kind: OpKind::Aggregate,
                children: vec![Pattern::MultiLeaf],
            }],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let settings = ctx.session_settings();
        if !settings.enable_eliminate_agg {
            return Ok(RewriteResult::Unchanged);
        }

        let OptExpr {
            op,
            mut children,
            required_output_columns,
        } = expr;
        let Operator::LogicalProject(project) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if children.len() != 1 {
            return Ok(RewriteResult::Unchanged);
        }
        let aggregate_expr = children.remove(0);
        let OptExpr {
            op: agg_op,
            children: mut agg_children,
            required_output_columns: _,
        } = aggregate_expr;
        let Operator::LogicalAggregate(aggregate) = agg_op else {
            return Ok(RewriteResult::Unchanged);
        };
        if agg_children.len() != 1 {
            return Ok(RewriteResult::Unchanged);
        }
        let aggregate_input = agg_children.remove(0);
        let scan = match root_scan(&aggregate_input) {
            Some(s) => s,
            None => return Ok(RewriteResult::Unchanged),
        };

        let arena_rc = ctx.scalar_arena();
        let group_columns = match group_by_columns(&aggregate.group_by, scan, &arena_rc.borrow()) {
            Some(cols) => cols,
            None => return Ok(RewriteResult::Unchanged),
        };
        if group_columns.is_empty() || !table_has_unique_key(scan, &group_columns) {
            return Ok(RewriteResult::Unchanged);
        }
        if aggregate.aggregates.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        let mut eliminated_count_outputs = HashMap::new();
        for aggregate in &aggregate.aggregates {
            let Some(value) =
                eliminated_count_value(aggregate, &arena_rc.borrow(), &ctx.control_view())?
            else {
                return Ok(RewriteResult::Unchanged);
            };
            if aggregate.output_column_id != ColumnId::UNSET {
                eliminated_count_outputs.insert(aggregate.output_column_id, value);
            }
        }
        let mut items = Vec::with_capacity(project.items.len());
        for item in project.items {
            let Some(item) = rewrite_eliminated_aggregate_project_item(
                item,
                &eliminated_count_outputs,
                &mut arena_rc.borrow_mut(),
                &ctx.control_view(),
            )?
            else {
                return Ok(RewriteResult::Unchanged);
            };
            items.push(item);
        }

        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalProject(ProjectOp {
                items,
                output_qualifier: project.output_qualifier,
            }),
            children: vec![aggregate_input],
            required_output_columns,
        }))
    }
}

fn root_scan(expr: &OptExpr) -> Option<&ScanOp> {
    match &expr.op {
        Operator::LogicalScan(scan) => Some(scan),
        Operator::LogicalFilter(_) => root_scan(expr.unary_input()),
        _ => None,
    }
}

fn project_referenced_side(
    items: &[ScalarProjectItem],
    left: &OptExpr,
    right: &OptExpr,
    arena: &ScalarArena,
) -> Result<Option<Side>, String> {
    let mut left_ids = collect_output_ids_opt(left);
    let mut right_ids = collect_output_ids_opt(right);
    left_ids.remove(&ColumnId::UNSET);
    right_ids.remove(&ColumnId::UNSET);
    let mut side = None;
    for item in items {
        let ids = match scalar_expr::collect_column_ids_strict(arena, item.expr) {
            Some(ids) => ids,
            None => return Ok(None),
        };
        if ids.is_empty() {
            continue;
        }
        let reference_side = match referenced_side(&ids, &left_ids, &right_ids) {
            Some(s) => s,
            None => return Ok(None),
        };
        if let Some(existing) = side {
            if existing != reference_side {
                return Ok(None);
            }
        } else {
            side = Some(reference_side);
        }
    }
    Ok(side)
}

fn join_equality_pairs(
    join: &LogicalJoinOp,
    left: &OptExpr,
    right: &OptExpr,
    arena: &ScalarArena,
) -> Result<Vec<(String, String)>, String> {
    let Some(cond_id) = join.condition else {
        return Ok(vec![]);
    };
    let mut left_ids = collect_output_ids_opt(left);
    let mut right_ids = collect_output_ids_opt(right);
    left_ids.remove(&ColumnId::UNSET);
    right_ids.remove(&ColumnId::UNSET);
    let left_names = output_column_name_map(left);
    let right_names = output_column_name_map(right);
    let mut pairs = Vec::new();
    let ok = collect_join_equality_pairs(
        arena,
        cond_id,
        &left_ids,
        &right_ids,
        &left_names,
        &right_names,
        &mut pairs,
    );
    if ok.is_some() && !pairs.is_empty() {
        Ok(pairs)
    } else {
        Ok(vec![])
    }
}

#[recursive::recursive]
fn collect_join_equality_pairs(
    arena: &ScalarArena,
    expr: ScalarId,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
    left_names: &HashMap<ColumnId, String>,
    right_names: &HashMap<ColumnId, String>,
    pairs: &mut Vec<(String, String)>,
) -> Option<()> {
    if let ScalarNode::BooleanConnective {
        left,
        op: crate::common::BooleanOp::And,
        right,
        ..
    } = arena.node(expr)
    {
        collect_join_equality_pairs(
            arena,
            *left,
            left_ids,
            right_ids,
            left_names,
            right_names,
            pairs,
        )?;
        return collect_join_equality_pairs(
            arena,
            *right,
            left_ids,
            right_ids,
            left_names,
            right_names,
            pairs,
        );
    }

    let (left, right) = selected_equality_columns(arena, expr)?;
    let left_ref = classify_column_ref(arena, left, left_ids, right_ids, left_names, right_names)?;
    let right_ref =
        classify_column_ref(arena, right, left_ids, right_ids, left_names, right_names)?;
    match (left_ref, right_ref) {
        ((Side::Left, left_col), (Side::Right, right_col))
        | ((Side::Right, right_col), (Side::Left, left_col)) => {
            pairs.push((left_col, right_col));
            Some(())
        }
        _ => None,
    }
}

fn selected_equality_columns(arena: &ScalarArena, expr: ScalarId) -> Option<(ScalarId, ScalarId)> {
    let ScalarNode::FunctionCall {
        distinct: false,
        binding,
        ..
    } = arena.node(expr)
    else {
        return None;
    };
    let (OperatorFunction::Equal, [left, right]) = binary_operator::scalar_operands(arena, expr)?
    else {
        return None;
    };
    let [
        FunctionArgumentType::Value(left_type),
        FunctionArgumentType::Value(right_type),
    ] = binding.selected.argument_types.as_slice()
    else {
        return None;
    };
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        return None;
    };
    if binding.selected_comparison() != Some(OperatorFunction::Equal)
        || binding.semantics.volatility != FunctionVolatility::Immutable
        || !arena.effects(expr).can_share()
        || left_type != arena.value_type(left)
        || right_type != arena.value_type(right)
        || left_type.data_type() != right_type.data_type()
        || left_type.logical_type() != right_type.logical_type()
        || !supports_unique_key_equality(left_type)
        || result != arena.value_type(expr)
        || result.data_type() != &DataType::Boolean
        || result.logical_type() != ValueLogicalType::Physical
        || result.nullable() != (left_type.nullable() || right_type.nullable())
    {
        return None;
    }

    Some((
        selected_equality_column_operand(arena, left)?,
        selected_equality_column_operand(arena, right)?,
    ))
}

/// Join elimination relies on equality in the installed unique-key domain.
/// An ordering relation alone cannot prove this (in particular for NaN).
fn supports_unique_key_equality(ty: &FunctionValueType) -> bool {
    match ty.logical_type() {
        ValueLogicalType::LargeInt => novarocks_scalar_types::is_largeint_data_type(ty.data_type()),
        ValueLogicalType::Physical => matches!(
            ty.data_type(),
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Utf8
                | DataType::Utf8View
                | DataType::Date32
                | DataType::Timestamp(_, _)
                | DataType::Decimal128(_, _)
        ),
        _ => false,
    }
}

/// An original key still certifies the selected comparison after an identity
/// cast or a total, injective signed widening. Other conversions can merge
/// distinct keys, change NULLs, or fail before the join.
fn selected_equality_column_operand(arena: &ScalarArena, mut expr: ScalarId) -> Option<ScalarId> {
    loop {
        let result = arena.value_type(expr);
        expr = match arena.node(expr) {
            ScalarNode::ColumnRef(_) => return Some(expr),
            ScalarNode::Nested(child) if arena.value_type(*child) == result => *child,
            ScalarNode::Cast {
                cast_mode: None | Some(novarocks_scalar_types::TrinoCastMode::Implicit),
                child,
                target,
                ..
            } if target == result.data_type()
                && (arena.value_type(*child) == result
                    || scalar_expr::lossless_signed_widening(arena.value_type(*child), result)) =>
            {
                *child
            }
            _ => return None,
        };
    }
}

fn referenced_side(
    id_refs: &HashSet<ColumnId>,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
) -> Option<Side> {
    let mut side = None;
    for id in id_refs {
        let reference_side = match (left_ids.contains(id), right_ids.contains(id)) {
            (true, false) => Side::Left,
            (false, true) => Side::Right,
            _ => return None,
        };
        if let Some(existing) = side {
            if existing != reference_side {
                return None;
            }
        } else {
            side = Some(reference_side);
        }
    }
    side
}

#[recursive::recursive]
fn classify_column_ref(
    arena: &ScalarArena,
    expr: ScalarId,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
    left_names: &HashMap<ColumnId, String>,
    right_names: &HashMap<ColumnId, String>,
) -> Option<(Side, String)> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => {
            if *column_id == ColumnId::UNSET {
                return None;
            }
            match (left_ids.contains(column_id), right_ids.contains(column_id)) {
                (true, false) => column_name_for_id(arena, *column_id, left_names)
                    .map(|column| (Side::Left, column)),
                (false, true) => column_name_for_id(arena, *column_id, right_names)
                    .map(|column| (Side::Right, column)),
                _ => None,
            }
        }
        ScalarNode::Cast {
            child,
            cast_mode: None,
            ..
        }
        | ScalarNode::Nested(child) => {
            classify_column_ref(arena, *child, left_ids, right_ids, left_names, right_names)
        }
        _ => None,
    }
}

fn output_column_name_map(expr: &OptExpr) -> HashMap<ColumnId, String> {
    match &expr.op {
        Operator::LogicalScan(scan) => scan
            .columns
            .iter()
            .filter(|column| column.column_id != ColumnId::UNSET)
            .map(|column| (column.column_id, normalize_identifier(&column.name)))
            .collect(),
        Operator::LogicalFilter(_) => output_column_name_map(expr.unary_input()),
        Operator::LogicalProject(project) => project
            .items
            .iter()
            .filter(|item| item.output_column_id != ColumnId::UNSET)
            .map(|item| {
                (
                    item.output_column_id,
                    normalize_identifier(&item.output_name),
                )
            })
            .collect(),
        Operator::LogicalAggregate(aggregate) => aggregate
            .output_columns
            .iter()
            .filter(|column| column.column_id != ColumnId::UNSET)
            .map(|column| (column.column_id, normalize_identifier(&column.name)))
            .collect(),
        Operator::LogicalWindow(WindowOp { output_columns, .. })
        | Operator::LogicalRowPattern(RowPatternOp { output_columns, .. }) => output_columns
            .iter()
            .filter(|column| column.column_id != ColumnId::UNSET)
            .map(|column| (column.column_id, normalize_identifier(&column.name)))
            .collect(),
        _ => HashMap::new(),
    }
}

fn column_name_for_id(
    arena: &ScalarArena,
    column_id: ColumnId,
    names: &HashMap<ColumnId, String>,
) -> Option<String> {
    names.get(&column_id).cloned().or_else(|| {
        arena
            .column_display(column_id)
            .map(|d| normalize_identifier(&d.column))
    })
}

fn group_by_columns(
    group_by: &[ScalarId],
    scan: &ScanOp,
    arena: &ScalarArena,
) -> Option<Vec<String>> {
    group_by
        .iter()
        .map(|id| {
            let column_id = scalar_expr::column_id(arena, *id)?;
            scan.columns
                .iter()
                .find(|column| column.column_id == column_id)
                .map(|column| normalize_identifier(&column.name))
        })
        .collect()
}

fn table_has_unique_key(scan: &ScanOp, columns: &[String]) -> bool {
    sql_ukfk_facts(scan).is_some_and(|facts| facts.has_unique_key(columns))
}

fn foreign_key_matches(
    local_scan: &ScanOp,
    referenced_scan: &ScanOp,
    local_columns: &[String],
    referenced_columns: &[String],
) -> bool {
    let (Some(local_facts), Some(referenced_facts)) =
        (sql_ukfk_facts(local_scan), sql_ukfk_facts(referenced_scan))
    else {
        return false;
    };
    referenced_facts.has_unique_key(referenced_columns)
        && local_facts.has_matching_foreign_key(
            local_columns,
            &referenced_scan.table.name,
            referenced_scan.alias.as_deref(),
            referenced_columns,
        )
}

fn sql_ukfk_facts(scan: &ScanOp) -> Option<&SqlUkFkTableFacts> {
    let ScanSource::Sql(source) = &scan.table.source;
    Some(source.ukfk_facts())
}

fn normalize_identifier(raw: &str) -> String {
    let trimmed = raw
        .trim()
        .trim_matches('`')
        .trim_matches('"')
        .trim_matches('\'');
    let leaf = trimmed.rsplit('.').next().unwrap_or(trimmed);
    leaf.trim()
        .trim_matches('`')
        .trim_matches('"')
        .trim_matches('\'')
        .to_ascii_lowercase()
}

fn add_not_null_filter(
    plan: OptExpr,
    scan: &ScanOp,
    columns: &[String],
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<OptExpr, SqlCompileError> {
    let qualifier = scan
        .alias
        .clone()
        .unwrap_or_else(|| scan.table.name.clone());
    let mut predicates = Vec::new();
    for column in columns {
        let Some(output) = scan
            .columns
            .iter()
            .find(|candidate| candidate.name.eq_ignore_ascii_case(column))
            .filter(|output| output.column_id != ColumnId::UNSET)
        else {
            continue;
        };
        arena.remember_source_column_display(
            output.column_id,
            Some(qualifier.clone()),
            output.name.clone(),
        );
        let child = arena.intern_observed(
            ScalarNode::ColumnRef(output.column_id),
            output.value_type.clone(),
            control,
        )?;
        predicates.push(arena.intern_observed(
            ScalarNode::IsNull {
                child,
                negated: true,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
            control,
        )?);
    }
    if predicates.is_empty() {
        return Ok(plan);
    }
    Ok(
        match scalar_expr::combine_conjuncts(arena, predicates, control)? {
            Some(predicate) => {
                OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![plan])
            }
            None => plan,
        },
    )
}

fn eliminated_count_value(
    aggregate: &ScalarAggregateSpec,
    arena: &ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<i64>, SqlCompileError> {
    if !aggregate.name.eq_ignore_ascii_case("count")
        || !is_builtin_count_binding(aggregate.source.binding())
        || aggregate.distinct
        || aggregate.source.has_projected_inputs()
        || !aggregate.source.order_by().is_empty()
    {
        return Ok(None);
    }
    count_arguments_value(aggregate.source.arguments(), arena, control)
}

fn is_builtin_count_binding(binding: &crate::binding::SqlFunctionBinding) -> bool {
    binding.aggregate_semantics() == Some(novarocks_functions::AggregateSemantics::Count)
}

fn count_arguments_value(
    args: &[ScalarId],
    arena: &ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<i64>, SqlCompileError> {
    match args {
        [] => Ok(Some(1)),
        [argument] => scalar_expr::literal_count_value(arena, *argument, control),
        _ => Ok(None),
    }
}

fn rewrite_eliminated_aggregate_project_item(
    item: ScalarProjectItem,
    eliminated_count_outputs: &HashMap<ColumnId, i64>,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarProjectItem>, SqlCompileError> {
    let Some(new_expr_id) =
        rewrite_eliminated_aggregate_expr(arena, item.expr, eliminated_count_outputs, control)?
    else {
        return Ok(None);
    };
    Ok(Some(ScalarProjectItem {
        expr: new_expr_id,
        output_name: item.output_name,
        output_column_id: item.output_column_id,
        expr_display: item.expr_display,
    }))
}

fn rewrite_eliminated_aggregate_expr(
    arena: &mut ScalarArena,
    expr: ScalarId,
    eliminated_count_outputs: &HashMap<ColumnId, i64>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, SqlCompileError> {
    Ok(match arena.node(expr).clone() {
        ScalarNode::ColumnRef(column_id) if eliminated_count_outputs.contains_key(&column_id) => {
            Some(scalar_expr::int_literal(
                arena,
                eliminated_count_outputs[&column_id],
                control,
            )?)
        }
        ScalarNode::AggregateCall {
            name,
            distinct,
            order_by,
            args,
            resolved,
            filter,
            ..
        } if filter.is_none()
            && name.eq_ignore_ascii_case("count")
            && is_builtin_count_binding(&resolved)
            && !distinct
            && order_by.is_empty() =>
        {
            match count_arguments_value(&args, arena, control)? {
                Some(value) => Some(scalar_expr::int_literal(arena, value, control)?),
                None => None,
            }
        }
        _ if !scalar_expr::contains_aggregate(arena, expr) => Some(expr),
        _ => None,
    })
}

#[cfg(test)]
mod tests;
