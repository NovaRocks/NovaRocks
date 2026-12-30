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

//! Optional maintenance for an already validated, unoptimized definition.

use super::{
    Query, RefreshFragmentProperty, SqlCompileError, SqlFunctionCatalog, SqlResolvedMvRefreshInput,
    StateContract, TargetIdentity, first_refresh, validate_projection_filter_exprs,
};
use crate::analysis::cte::{CTERegistry, CteDefinitionKind};
use crate::analysis::scalar_effects::ScalarEffectQuery;
use crate::analysis::{QueryBody, Relation, ResolvedQuery};
use crate::planner::table::{ScanSource, SqlScanKind};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};

/// The shape validators return diagnostics for an unimplemented algorithm.
/// Errors produced while comparing bound expressions are compiler failures,
/// including errors carried as Compilation by the expression author.
pub(super) enum ShapeError {
    Unavailable(SqlCompileError),
    Failure(SqlCompileError),
}

impl From<String> for ShapeError {
    fn from(message: String) -> Self {
        Self::Unavailable(message.into())
    }
}

impl From<crate::analyze_error::AnalyzeError> for ShapeError {
    fn from(error: crate::analyze_error::AnalyzeError) -> Self {
        if error.kind() == crate::analyze_error::AnalyzeErrorKind::UnsupportedExpression {
            Self::Unavailable(error.into())
        } else {
            Self::Failure(error.into())
        }
    }
}

impl From<SqlCompileError> for ShapeError {
    fn from(error: SqlCompileError) -> Self {
        Self::Failure(error)
    }
}

impl From<CompileControlError> for ShapeError {
    fn from(error: CompileControlError) -> Self {
        Self::Failure(error.into())
    }
}

impl From<ShapeError> for SqlCompileError {
    fn from(error: ShapeError) -> Self {
        match error {
            ShapeError::Unavailable(error) | ShapeError::Failure(error) => error,
        }
    }
}

#[derive(Default, Clone, Copy, Debug)]
pub(super) struct Capabilities {
    pub(super) simple_scan: bool,
    pub(super) full_only: bool,
    pub(super) extra_row_error: bool,
}

/// A single chain of filters and projections preserves the identity of its
/// input. Count declarations too: an unused CTE may carry a second source
/// even when the optimized plan has only one scan.
fn expanded_scan<'a>(
    mut query: &'a ResolvedQuery,
    registry: &'a CTERegistry,
) -> Option<&'a Relation> {
    let mut consumed = 0;
    loop {
        let QueryBody::Select(select) = &query.body else {
            return None;
        };
        if !query.order_by.is_empty()
            || query.limit.is_some()
            || query.offset.is_some()
            || select.has_aggregation
            || select.distinct
            || select.repeat.is_some()
            || !select.group_by.is_empty()
            || select.having.is_some()
            || !select.apply_specs.is_empty()
            || !select.predicate_apply_specs.is_empty()
            || validate_projection_filter_exprs(select).is_err()
        {
            return None;
        }
        match select.from.as_ref()? {
            relation @ Relation::Scan(scan) => {
                let ScanSource::Sql(source) = &scan.table.source;
                return (consumed == registry.entries.len()
                    && matches!(
                        source.kind,
                        SqlScanKind::Data { .. } | SqlScanKind::FrozenInputSet { .. }
                    ))
                .then_some(relation);
            }
            Relation::Subquery { query: child, .. } => query = child,
            Relation::CTEConsume { cte_id, .. } => {
                let entry = registry.get(*cte_id)?;
                if entry.kind != CteDefinitionKind::Named {
                    return None;
                }
                consumed += 1;
                query = &entry.resolved_query;
            }
            _ => return None,
        }
    }
}

pub(crate) fn expanded_simple_scan(query: &ResolvedQuery, registry: &CTERegistry) -> bool {
    expanded_scan(query, registry).is_some()
}

impl SqlResolvedMvRefreshInput {
    pub(super) fn expanded_base(&self) -> Option<&Relation> {
        expanded_scan(&self.resolved, &self.registry)
    }

    pub fn full_property(&self) -> Result<RefreshFragmentProperty, SqlCompileError> {
        let facts = self.create_persistence_facts()?;
        Ok(RefreshFragmentProperty {
            identity: TargetIdentity::FullOnly,
            state: StateContract::Stateless,
            base_refs: facts
                .relation_occurrences()
                .iter()
                .map(|source| {
                    TableIdentity::new(source.catalog(), source.namespace(), source.relation())
                })
                .collect(),
            branch_count: None,
            join_key_count: None,
            branch_shape: None,
            aggregate_input_shape: None,
        })
    }
}

pub(super) fn capabilities(
    input: &SqlResolvedMvRefreshInput,
    functions: &dyn SqlFunctionCatalog,
    syntax: &Query,
    control: &dyn PureCompileControl,
) -> Result<Capabilities, SqlCompileError> {
    if input.expanded_base().is_some() {
        return Ok(Capabilities {
            simple_scan: true,
            ..Default::default()
        });
    }
    let mut result = Capabilities {
        full_only: true,
        ..Default::default()
    };
    if !input.registry.entries.is_empty() {
        return Ok(result);
    }
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let property = match super::derive_fragment_property(
        &input.resolved,
        input.sketch_overload.as_ref(),
        &mut work,
    ) {
        Ok(property) => Ok(Some(property)),
        Err(ShapeError::Unavailable(_)) => Ok(None),
        Err(ShapeError::Failure(error)) => Err(error),
    };
    let Some(property) = super::finish_refresh_identity(property, work)? else {
        return Ok(result);
    };
    let effects = ScalarEffectQuery {
        functions: Some(functions),
        control,
    };
    result.extra_row_error = query_demand(&input.resolved, &effects)?.may_raise;
    match property.state {
        StateContract::Stateless => result.full_only = property.into_refresh_contract().is_err(),
        StateContract::AggregateState { .. } => {
            let overflow = crate::sql_mode::SqlMode::default().decimal_overflow_policy();
            let Some(layout) = input.aggregate_state_table_layout(overflow)? else {
                return Ok(result);
            };
            let availability =
                first_refresh::private_aggregate_plan_availability(functions, syntax, &layout);
            if availability.can_build_complete() {
                result.full_only = !(availability.can_apply_incremental()
                    || first_refresh::private_aggregate_join_incremental_available(
                        functions, syntax, &layout,
                    )
                    || first_refresh::private_aggregate_fan_in_incremental_available(
                        functions, syntax, &layout,
                    )
                    || first_refresh::private_aggregate_distinct_join_repair_operand(
                        functions, syntax, &layout,
                    )
                    .is_some()
                    || first_refresh::private_aggregate_distinct_repair_available(
                        functions, syntax, &layout,
                    )
                    || first_refresh::private_aggregate_scoped_bigint_average_operand_column(
                        functions, syntax, &layout,
                    )
                    .is_some()
                    || first_refresh::private_aggregate_scoped_extrema_available(
                        functions, syntax, &layout,
                    )
                    || first_refresh::private_aggregate_append_only_extrema_available(
                        functions, syntax, &layout,
                    )
                    || first_refresh::private_aggregate_append_only_sketch_available(
                        functions, syntax, &layout,
                    )
                    || (property.branch_count.is_some()
                        && first_refresh::private_aggregate_union_incremental_available(
                            functions,
                            syntax,
                            &layout,
                            input.create_persistence_facts()?.union_branches(),
                        )));
            }
        }
    }
    Ok(result)
}

/// The two signed join branches can emit the same mixed row with opposite
/// signs. Expressions below the join see only ordinary endpoint rows. Above
/// it they can run before cancellation, including the inputs of an aggregate.
#[derive(Default)]
struct Demand {
    mixed: bool,
    may_raise: bool,
}

#[recursive::recursive]
fn query_demand(
    query: &ResolvedQuery,
    effects: &ScalarEffectQuery<'_>,
) -> Result<Demand, SqlCompileError> {
    match &query.body {
        QueryBody::Values(_) => Ok(Demand::default()),
        QueryBody::SetOperation(set) => {
            let left = query_demand(&set.left, effects)?;
            let right = query_demand(&set.right, effects)?;
            Ok(Demand {
                mixed: left.mixed || right.mixed,
                may_raise: left.may_raise || right.may_raise,
            })
        }
        QueryBody::Select(select) => {
            let Some(from) = &select.from else {
                return Ok(Demand::default());
            };
            let mut demand = relation_demand(from, effects)?;
            if demand.mixed {
                for expr in select
                    .filter
                    .iter()
                    .chain(&select.group_by)
                    .chain(select.projection.iter().map(|item| &item.expr))
                {
                    demand.may_raise |= effects.typed(expr)?.may_raise_data();
                }
                demand.mixed = !select.has_aggregation;
            }
            Ok(demand)
        }
    }
}

#[recursive::recursive]
fn relation_demand(
    relation: &Relation,
    effects: &ScalarEffectQuery<'_>,
) -> Result<Demand, SqlCompileError> {
    match relation {
        Relation::Subquery { query, .. } => query_demand(query, effects),
        Relation::Sampled(sampled) => relation_demand(&sampled.input, effects),
        Relation::RowPattern(pattern) => relation_demand(&pattern.input, effects),
        Relation::Join(join) => {
            let left = relation_demand(&join.left, effects)?;
            let right = relation_demand(&join.right, effects)?;
            let predicate = if let Some(condition) = &join.condition {
                effects.typed(condition)?.may_raise_data()
            } else {
                false
            };
            Ok(Demand {
                mixed: true,
                may_raise: left.may_raise || right.may_raise || predicate,
            })
        }
        _ => Ok(Demand::default()),
    }
}
