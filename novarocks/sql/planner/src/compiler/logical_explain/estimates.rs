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

//! SHOW STATS consumes the bound SELECT's visible outputs, never a scan
//! column chosen by a result name. No physical plan or execution is needed.
use super::{SqlCompileError, SqlCompiler};
use crate::binding::SqlTableBindingId;
use crate::compiler::SqlBoundQuery;
use crate::optimizer::{
    Operator,
    opt_expr::OptExpr,
    scalar::ScalarArena,
    statistics::{ColumnWidth, Confidence, GroundedRows, Statistics},
    stats::{derive_opt_expr_statistics, estimate_output_filter, project_statistics},
    stats_input::{
        BaseColumnStatistics, BaseTableStatistics, OptimizerStatsInput, QueryStatsSnapshot,
        StatValue, StatsRef, StatsSource,
    },
};
use novarocks_connector_types::{StatisticsSummaryColumnType as Kind, TableStatisticsSummary};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use std::sync::Arc;

pub enum SqlEstimateInput {
    Stored(TableStatisticsSummary),
    Live {
        names: Vec<Arc<str>>,
        estimate: Arc<novarocks_connector_types::StatementEstimate>,
    },
}
impl SqlEstimateInput {
    fn columns(&self) -> impl Iterator<Item = (&Arc<str>, Option<Kind>)> {
        let len = match self {
            Self::Stored(s) => s.columns.len(),
            Self::Live { names, .. } => names.len(),
        };
        (0..len).map(|i| match self {
            Self::Stored(s) => (&s.columns[i].name, Some(s.columns[i].column_type)),
            Self::Live { names, .. } => (&names[i], None),
        })
    }
}
#[derive(Debug)]
pub struct SqlOutputEstimates {
    pub row_count: Option<f64>,
    pub columns: Vec<SqlColumnEstimates>,
}

#[derive(Debug)]
pub struct SqlColumnEstimates {
    pub name: Arc<str>,
    pub column_type: Option<Kind>,
    pub data_size: Option<f64>,
    pub ndv: Option<f64>,
    pub null_fraction: Option<f64>,
    pub bounds: Option<(f64, f64)>,
}

impl SqlBoundQuery {
    /// Estimate the protected SELECT * over the original, authorised table.
    /// Only that binding has summary evidence, even when a policy reads
    /// another table or another snapshot of the same table.
    pub fn output_estimates(
        self,
        binding: SqlTableBindingId,
        summary: &SqlEstimateInput,
    ) -> Result<SqlOutputEstimates, SqlCompileError> {
        let control = self.control.clone();
        let mut arena = ScalarArena::with_constant_policy(self.constant_policy);
        let logical = SqlCompiler::plan_bound(self, None, None, None)?
            .into_complete()?
            .into_logical_output()?
            .logical_plan;
        let outputs = crate::planner::plan_output_columns(&logical)?;
        let mut plan = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
            &logical, &mut arena, &control,
        )?;
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate)?;
        let stats = estimate(&mut plan, &arena, binding, summary, &mut work)?;
        let row_count = stats.as_ref().and_then(|s| s.grounded_rows.value());
        let mut columns = Vec::with_capacity(outputs.len());
        for (output, (name, column_type)) in outputs.iter().zip(summary.columns()) {
            work.step()?;
            let stat = stats
                .as_ref()
                .and_then(|s| s.column_statistics.get(&output.column_id));
            let facts = stat.map(|column| column.grounded).unwrap_or_default();
            let data_size = match (column_type, stat, row_count, facts.nulls) {
                (Some(Kind::Varchar | Kind::Varbinary), Some(column), Some(rows), Some(nulls))
                    if column.reported_width_source.is_some() =>
                {
                    match column.width {
                        ColumnWidth::Variable { non_null_average } => {
                            Some(non_null_average * rows * (1. - nulls))
                        }
                        _ => None,
                    }
                }
                _ => None,
            };
            columns.push(SqlColumnEstimates {
                name: name.clone(),
                column_type,
                data_size,
                ndv: facts.ndv.zip(row_count).map(|(n, rows)| n.min(rows)),
                null_fraction: facts.nulls,
                bounds: facts.bounds,
            });
        }
        work.finish()?;
        Ok(SqlOutputEstimates { row_count, columns })
    }
}

fn base_statistics(
    summary: &TableStatisticsSummary,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BaseTableStatistics, SqlCompileError> {
    let source = StatsSource::IcebergManifest;
    let mut stats = BaseTableStatistics {
        source,
        row_count: StatValue::known(summary.row_count, Confidence::Exact, source),
        columns: Default::default(),
    };
    for column in &summary.columns {
        work.step()?;
        let mut facts = BaseColumnStatistics::missing(&column.name);
        let measured = |n| StatValue::known(n, Confidence::Exact, source);
        if let Some(ndv) = column.ndv {
            facts.ndv = StatValue::known(
                ndv as f64,
                Confidence::Estimated,
                StatsSource::IcebergPuffin,
            );
        }
        if let Some((low, high)) = column.lower_bound.zip(column.upper_bound) {
            facts.min_value = measured(low);
            facts.max_value = measured(high);
        }
        if summary.row_count > 0 {
            let rows = summary.row_count as f64;
            if let Some(count) = column.null_count {
                facts.nulls_fraction = measured(count as f64 / rows);
            }
            if let Some(bytes) = column.column_size {
                facts.average_row_size = measured(bytes as f64 / rows);
            }
        }
        stats.columns.insert(column.name.to_string(), facts);
    }
    Ok(stats)
}

// A scalar Apply adds a value to each outer row. No distribution for the
// subquery result can be inferred from the target's summary. A filtering
// Apply likewise has no supported selectivity until it is decorrelated.
#[recursive::recursive]
fn estimate(
    plan: &mut OptExpr,
    arena: &ScalarArena,
    binding: SqlTableBindingId,
    summary: &SqlEstimateInput,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Statistics>, SqlCompileError> {
    work.step()?;
    match &mut plan.op {
        Operator::LogicalScan(scan) => {
            let crate::planner::table::ScanSource::Sql(source) = &mut scan.table.source;
            if source.binding != binding {
                return Ok(None);
            }
            let mut input = QueryStatsSnapshot::empty();
            let rows = match summary {
                SqlEstimateInput::Stored(s) => {
                    let key = StatsRef::new(0);
                    input.insert(key, &scan.database, base_statistics(s, work)?);
                    scan.stats_ref = Some(key);
                    Some(s.row_count)
                }
                SqlEstimateInput::Live { estimate, .. } => {
                    source.estimate = Some(estimate.clone());
                    estimate.rows.filter(|&n| n != 0)
                }
            };
            let predicates = std::mem::take(&mut scan.predicates);
            let mut stats = derive_opt_expr_statistics(
                plan,
                arena,
                &OptimizerStatsInput::from_query_stats(&input),
                work.control(),
            )?;
            // The scan's costing minimum of one row is not a measurement.
            stats.grounded_rows =
                rows.map_or(GroundedRows::MissingBase, |n| GroundedRows::known(n as f64));
            estimate_output_filter(arena, stats, &predicates, work)
        }
        Operator::LogicalProject(project) => {
            let input = estimate(&mut plan.children[0], arena, binding, summary, work)?;
            Ok(input.map(|input| project_statistics(arena, input, &project.items)))
        }
        Operator::LogicalFilter(filter) => {
            let Some(input) = estimate(&mut plan.children[0], arena, binding, summary, work)?
            else {
                return Ok(None);
            };
            estimate_output_filter(arena, input, &[filter.predicate], work)
        }
        Operator::LogicalApply(apply) if !apply.use_semi_anti => {
            estimate(&mut plan.children[0], arena, binding, summary, work)
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests;
