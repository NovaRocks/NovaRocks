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

//! Immutable aggregate-state vocabulary used by SQL MV refresh planning.
//!
//! This deliberately models only the SQL shape required to construct the
//! first-refresh state projection.  Physical aggregate-state codecs and merge
//! execution remain application/runtime concerns.

use super::VisibleAggregateOutput;
use crate::analyzer::function_name::lookup_name;
use novarocks_sql_parser::printer;
use novarocks_sql_parser::{ast, build};

pub(crate) const SQL_MV_ROW_ID_COLUMN: &str = "__row_id__";
pub(crate) const SQL_MV_AGG_STATE_PREFIX: &str = "__agg_state_";
pub(crate) const SQL_MV_AGG_RETRACTION_COUNT_STATE_COLUMN: &str = "__agg_state___ivm_row_count";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlAggregateGroupKey {
    pub(crate) output_name: String,
    pub(crate) expr: ast::Expr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SqlAggregateInput {
    Star,
    Expr(Box<ast::Expr>),
}

/// Only aggregates with SQL state and visible functions enter this projection.
/// Other maintenance plans use their bound aggregate contracts directly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StateCombinator {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    BoolOr,
    BoolAnd,
    CountDistinct,
}

impl TryFrom<super::AggregateFunctionKind> for StateCombinator {
    type Error = String;
    fn try_from(kind: super::AggregateFunctionKind) -> Result<Self, String> {
        use super::AggregateFunctionKind::*;
        match kind {
            Count => Ok(Self::Count),
            Sum => Ok(Self::Sum),
            Avg => Ok(Self::Avg),
            Min => Ok(Self::Min),
            Max => Ok(Self::Max),
            BoolOr => Ok(Self::BoolOr),
            BoolAnd => Ok(Self::BoolAnd),
            CountDistinct => Ok(Self::CountDistinct),
            ApproxCountDistinct => Err(aggregate_error()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlAggregateCall {
    pub(crate) output_name: String,
    pub(crate) function: StateCombinator,
    pub(crate) input: SqlAggregateInput,
}

/// The SQL-only aggregate contract for one MV SELECT.  It is immutable by
/// convention: application adapters construct it from already-frozen facts,
/// and SQL planning only reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlAggregateCalls {
    pub(crate) group_keys: Vec<SqlAggregateGroupKey>,
    pub(crate) aggregates: Vec<SqlAggregateCall>,
    pub(crate) visible_outputs: Vec<VisibleAggregateOutput>,
}

impl SqlAggregateCalls {
    pub(crate) fn extract(query: &ast::Query) -> Result<Self, String> {
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            return Err("extract_aggregate_sql_calls: expected a plain SELECT body".to_string());
        };
        let group_by_exprs = crate::analyzer::simple_group_by_expressions(&select.group_by).ok_or_else(|| "incremental aggregate MV requires an explicit non-empty GROUP BY; GROUP BY ALL is unsupported".to_string())?;
        if matches!(group_by_exprs.as_slice(), [ast::Expr::Identifier(ident)] if !ident.quoted && ident.value.eq_ignore_ascii_case("all"))
        {
            return Err("incremental aggregate MV requires an explicit non-empty GROUP BY; GROUP BY ALL is unsupported".to_string());
        }
        if group_by_exprs.is_empty() {
            return Err("incremental aggregate MV requires a non-empty GROUP BY".to_string());
        }

        let mut group_keys = group_by_exprs
            .into_iter()
            .cloned()
            .map(|expr| SqlAggregateGroupKey {
                output_name: String::new(),
                expr,
            })
            .collect::<Vec<_>>();
        let mut aggregates = Vec::new();
        let mut visible_outputs = Vec::with_capacity(select.projection.len());
        let mut projected_group_keys = vec![false; group_keys.len()];
        let group_keys_sql = group_keys
            .iter()
            .map(|key| printer::print_expression(&key.expr))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| error.to_string())?;

        for item in &select.projection {
            let (expr, output_name) = projection_expr_and_output_name(item)?;
            let expression_sql =
                printer::print_expression(expr).map_err(|error| error.to_string())?;
            if let Some(group_key_index) =
                group_keys_sql.iter().position(|key| *key == expression_sql)
            {
                if group_keys[group_key_index].output_name.is_empty() {
                    group_keys[group_key_index].output_name = output_name;
                }
                projected_group_keys[group_key_index] = true;
                visible_outputs.push(VisibleAggregateOutput::GroupKey(group_key_index));
                continue;
            }
            let aggregate_index = aggregates.len();
            aggregates.push(classify_aggregate_call(expr, output_name)?);
            visible_outputs.push(VisibleAggregateOutput::Aggregate(aggregate_index));
        }
        if projected_group_keys.iter().any(|projected| !projected) {
            return Err(
                "incremental aggregate MV projection must include every GROUP BY key".to_string(),
            );
        }
        if aggregates.is_empty() {
            return Err(
                "incremental aggregate MV requires at least one aggregate output".to_string(),
            );
        }
        Ok(Self {
            group_keys,
            aggregates,
            visible_outputs,
        })
    }

    pub(crate) fn needs_retraction_count_state(&self) -> bool {
        !self.aggregates.iter().any(|aggregate| {
            aggregate.function == StateCombinator::Count
                && matches!(aggregate.input, SqlAggregateInput::Star)
        })
    }
}

pub(crate) fn state_column_name(output_name: &str) -> String {
    format!(
        "{SQL_MV_AGG_STATE_PREFIX}{}",
        sanitize_state_column_name(output_name)
    )
}

pub(crate) fn avg_sum_state_column_name(output_name: &str) -> String {
    format!("{}_avg_sum", state_column_name(output_name))
}

pub(crate) fn avg_count_state_column_name(output_name: &str) -> String {
    format!("{}_avg_count", state_column_name(output_name))
}

pub(crate) fn sanitize_state_column_name(name: &str) -> String {
    let sanitized = name
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect::<String>();
    if sanitized.is_empty() {
        "agg".to_string()
    } else {
        sanitized
    }
}

/// Rewrite a validated aggregate SELECT into the state-shaped projection that
/// the distributed first-refresh write uses.  The SQL planner owns this text
/// shaping; runtime state codecs never enter this boundary.
pub(crate) fn rewrite_select_sql_for_state(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
) -> Result<ast::Query, String> {
    let mut query = select_query.clone();
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        return Err("rewrite_select_sql_for_state: expected SELECT body".to_string());
    };

    let mut projection = Vec::with_capacity(
        calls.visible_outputs.len()
            + calls.aggregates.len()
            + usize::from(calls.needs_retraction_count_state()),
    );
    for output in &calls.visible_outputs {
        match output {
            VisibleAggregateOutput::GroupKey(index) => {
                let key = calls.group_keys.get(*index).ok_or_else(|| {
                    format!("rewrite_select_sql_for_state: group key index {index} out of range")
                })?;
                projection.push(build::item(
                    key.expr.clone(),
                    Some(select_alias_ident(&key.output_name)),
                ));
            }
            VisibleAggregateOutput::Aggregate(index) => {
                let aggregate = calls.aggregates.get(*index).ok_or_else(|| {
                    format!("rewrite_select_sql_for_state: aggregate index {index} out of range")
                })?;
                projection.extend(state_combinator_select_items(aggregate)?);
            }
        }
    }
    if calls.needs_retraction_count_state() {
        projection.push(count_star_select_item(
            SQL_MV_AGG_RETRACTION_COUNT_STATE_COLUMN,
        ));
    }
    select.projection = projection.into();
    Ok(query)
}

fn projection_expr_and_output_name(item: &ast::SelectItem) -> Result<(&ast::Expr, String), String> {
    match item {
        ast::SelectItem::SingleColumn(column) => Ok((
            &column.expression,
            column
                .alias
                .as_ref()
                .map_or_else(
                    || printer::print_expression(&column.expression),
                    |alias| Ok(alias.value.clone()),
                )
                .map_err(|error| error.to_string())?,
        )),
        ast::SelectItem::AllColumns(_) => Err(
            "incremental aggregate MV projection can only contain expressions or aliases"
                .to_string(),
        ),
    }
}

fn classify_aggregate_call(
    expr: &ast::Expr,
    output_name: String,
) -> Result<SqlAggregateCall, String> {
    let ast::Expr::FunctionCall(function) = expr else {
        return Err(
            "incremental aggregate MV scalar projection must be a GROUP BY key or aggregate call"
                .to_string(),
        );
    };
    let Some(name) = lookup_name(&function.name) else {
        return Err(aggregate_error());
    };
    if function.null_treatment.is_some()
        || function.window.is_some()
        || function.processing_mode.is_some()
        || function
            .arguments
            .iter()
            .any(|argument| argument.name.is_some())
        || function.filter.is_some()
        || function.order_by.is_some()
    {
        return Err(aggregate_error());
    }
    let argument_values = function
        .arguments
        .iter()
        .map(|argument| &argument.value)
        .collect::<Vec<_>>();
    let args = argument_values.as_slice();
    let (function, input) = match name.as_str() {
        "count" if function.distinct => (
            StateCombinator::CountDistinct,
            single_expression_input(args, "COUNT(DISTINCT)")?,
        ),
        "count" if !function.distinct => count_input(args)?,
        "sum" if !function.distinct => {
            (StateCombinator::Sum, single_expression_input(args, "SUM")?)
        }
        "avg" if !function.distinct => {
            (StateCombinator::Avg, single_expression_input(args, "AVG")?)
        }
        "min" if !function.distinct => (
            StateCombinator::Min,
            single_expression_input(args, "MIN/MAX")?,
        ),
        "max" if !function.distinct => (
            StateCombinator::Max,
            single_expression_input(args, "MIN/MAX")?,
        ),
        "bool_or" | "boolor_agg" if !function.distinct => (
            StateCombinator::BoolOr,
            single_expression_input(args, "BOOL_OR/BOOL_AND")?,
        ),
        "bool_and" | "booland_agg" if !function.distinct => (
            StateCombinator::BoolAnd,
            single_expression_input(args, "BOOL_OR/BOOL_AND")?,
        ),
        _ => return Err(aggregate_error()),
    };
    Ok(SqlAggregateCall {
        output_name,
        function,
        input,
    })
}

fn count_input(args: &[&ast::Expr]) -> Result<(StateCombinator, SqlAggregateInput), String> {
    if args.is_empty() {
        return Ok((StateCombinator::Count, SqlAggregateInput::Star));
    }
    let [arg] = args else {
        return Err(aggregate_error());
    };
    match arg {
        ast::Expr::Identifier(ident) if ident.value == "*" => {
            Ok((StateCombinator::Count, SqlAggregateInput::Star))
        }
        expr => Ok((
            StateCombinator::Count,
            SqlAggregateInput::Expr(Box::new((**expr).clone())),
        )),
    }
}

fn single_expression_input(args: &[&ast::Expr], label: &str) -> Result<SqlAggregateInput, String> {
    let [arg] = args else {
        return Err(format!("{label} requires exactly one column expression"));
    };
    if matches!(arg, ast::Expr::Identifier(ident) if ident.value == "*") {
        return Err(format!("{label}(*) is not supported"));
    }
    Ok(SqlAggregateInput::Expr(Box::new((**arg).clone())))
}

fn aggregate_error() -> String {
    "incremental aggregate MV query must be a single-table SELECT with non-empty GROUP BY and only supported aggregate outputs".to_string()
}

fn state_combinator_select_items(
    aggregate: &SqlAggregateCall,
) -> Result<Vec<ast::SelectItem>, String> {
    let argument = match &aggregate.input {
        SqlAggregateInput::Star if aggregate.function == StateCombinator::Count => {
            build::integer(1)
        }
        SqlAggregateInput::Star => {
            return Err(format!(
                "rewrite_select_sql_for_state: {} requires an expression input",
                aggregate_label(aggregate.function)
            ));
        }
        SqlAggregateInput::Expr(expr) => expr.as_ref().clone(),
    };
    if aggregate.function == StateCombinator::Avg {
        return Ok(vec![
            aggregate_select_item(
                "sum_state",
                argument.clone(),
                &avg_sum_state_column_name(&aggregate.output_name),
            )?,
            aggregate_select_item(
                "count_state",
                argument,
                &avg_count_state_column_name(&aggregate.output_name),
            )?,
        ]);
    }
    Ok(vec![aggregate_select_item(
        state_combinator_name(aggregate.function),
        argument,
        &state_column_name(&aggregate.output_name),
    )?])
}

fn aggregate_label(kind: StateCombinator) -> &'static str {
    match kind {
        StateCombinator::Count => "COUNT",
        StateCombinator::Sum => "SUM",
        StateCombinator::Avg => "AVG",
        StateCombinator::Min => "MIN",
        StateCombinator::Max => "MAX",
        StateCombinator::BoolOr => "BOOL_OR",
        StateCombinator::BoolAnd => "BOOL_AND",
        StateCombinator::CountDistinct => "COUNT_DISTINCT",
    }
}

fn state_combinator_name(kind: StateCombinator) -> &'static str {
    match kind {
        StateCombinator::Count => "count_state",
        StateCombinator::Sum => "sum_state",
        StateCombinator::Avg => unreachable!("AVG expands to sum_state and count_state"),
        StateCombinator::Min => "min_state",
        StateCombinator::Max => "max_state",
        StateCombinator::BoolOr => "bool_or_state",
        StateCombinator::BoolAnd => "bool_and_state",
        StateCombinator::CountDistinct => "count_distinct_state",
    }
}

fn select_alias_ident(alias: &str) -> ast::Ident {
    let mut chars = alias.chars();
    let plain = chars
        .next()
        .is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
        && chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric());
    if plain {
        build::ident(alias, false)
    } else {
        build::ident(alias, true)
    }
}

fn aggregate_select_item(
    function_name: &str,
    argument: ast::Expr,
    alias: &str,
) -> Result<ast::SelectItem, String> {
    Ok(build::item(
        build::function(
            build::object_name(vec![build::ident(function_name, false)])
                .map_err(|error| error.to_string())?,
            vec![argument],
        ),
        Some(build::ident(alias, false)),
    ))
}

fn count_star_select_item(alias: &str) -> ast::SelectItem {
    build::item(build::count_star(), Some(build::ident(alias, false)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(sql: &str) -> ast::Query {
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        query.clone()
    }

    #[test]
    fn sqlx2_mv_aggregate_shape_is_sql_owned_and_rewrites_state() {
        let query = parse("SELECT k, sum(v) AS total FROM ice.db.fact GROUP BY k");
        let calls = SqlAggregateCalls::extract(&query).unwrap();
        assert_eq!(calls.aggregates.len(), 1);
        assert_eq!(state_column_name("total"), "__agg_state_total");
        let sql =
            printer::print_query(&rewrite_select_sql_for_state(&query, &calls).unwrap()).unwrap();
        assert!(sql.contains("sum_state(v) AS __agg_state_total"), "{sql}");
        assert!(
            sql.contains("COUNT(*) AS __agg_state___ivm_row_count"),
            "{sql}"
        );
    }

    #[test]
    fn sqlx2_mv_aggregate_shape_count_star_omits_retraction_count() {
        let calls = SqlAggregateCalls::extract(&parse(
            "SELECT k, count(*) AS total FROM ice.db.fact GROUP BY k",
        ))
        .unwrap();
        assert!(!calls.needs_retraction_count_state());
    }
}
