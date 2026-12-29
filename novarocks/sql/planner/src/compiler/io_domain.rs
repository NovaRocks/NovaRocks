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

//! Constraints of the selected scan, before exact connector predicates are
//! removed. This is a display projection, never an executable predicate.

mod endpoints;
mod extract;
mod ranges;
#[cfg(test)]
mod tests;

use crate::analysis::{OutputColumn, TypedExpr, scalar_effects::ScalarEffectQuery};
use crate::compiler::SqlCompileError;
use crate::explain::{sql_type, visibility};
use crate::planner::{payload::PlanScanNode, system_relation::PhysicalSystemTableNode};
use novarocks_connector_types::Bound;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use serde::Serialize;

type Result<T> = std::result::Result<T, SqlCompileError>;

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct IoConstraint {
    none: bool,
    column_constraints: Vec<ColumnConstraint>,
}

impl IoConstraint {
    pub(crate) fn columns(&self) -> Vec<String> {
        self.column_constraints
            .iter()
            .map(|c| c.column_name.clone())
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct ColumnConstraint {
    column_name: String,
    #[serde(rename = "type")]
    sql_type: String,
    domain: FormattedDomain,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct FormattedDomain {
    nulls_allowed: bool,
    ranges: Vec<FormattedRange>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct FormattedRange {
    low: Marker,
    high: Marker,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
struct Marker {
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<String>,
    bound: &'static str,
}

impl FormattedDomain {
    fn new(
        domain: &ranges::Domain,
        column: &OutputColumn,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self> {
        let marker = |end: &Bound, open: &'static str| -> Result<Marker> {
            Ok(Marker {
                value: end
                    .value()
                    .map(|v| endpoints::render(v, &column.value_type))
                    .transpose()?,
                bound: if matches!(end, Bound::Inclusive(_)) {
                    "EXACTLY"
                } else {
                    open
                },
            })
        };
        let orderable =
            novarocks_scalar_types::is_orderable_observed(column.value_type.value_type(), |_| {
                work.step()
            })?;
        let ranges = domain
            .simplified(orderable)
            .iter()
            .map(|range| {
                work.step()?;
                Ok(FormattedRange {
                    low: marker(&range.low, "ABOVE")?,
                    high: marker(&range.high, "BELOW")?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            nulls_allowed: domain.nulls,
            ranges,
        })
    }
}

pub(crate) fn scan_constraint(
    scan: &PlanScanNode,
    filters: &[&TypedExpr],
    reader_filters: Option<&[TypedExpr]>,
    effects: &ScalarEffectQuery<'_>,
) -> Result<IoConstraint> {
    constraint(
        &scan.columns,
        scan.predicates.iter().chain(filters.iter().copied()),
        reader_filters,
        effects,
        |name| visibility::column(scan, name),
    )
}

pub(crate) fn system_constraint(
    table: &PhysicalSystemTableNode,
    filters: &[&TypedExpr],
    reader_filters: Option<&[TypedExpr]>,
    effects: &ScalarEffectQuery<'_>,
) -> Result<IoConstraint> {
    // Snapshot lookup keys are only hints. The original filter remains in the plan.
    constraint(
        &table.relation.columns,
        filters.iter().copied(),
        reader_filters,
        effects,
        |name| Ok(name.to_owned()),
    )
}

fn constraint<'a>(
    columns: &[OutputColumn],
    predicates: impl Iterator<Item = &'a TypedExpr>,
    reader_filters: Option<&[TypedExpr]>,
    effects: &ScalarEffectQuery<'_>,
    public_name: impl Fn(&str) -> Result<String>,
) -> Result<IoConstraint> {
    let mut work = CompileCheckpoints::try_new(effects.control, CompilePhase::Validate)?;
    let actual = extract::conjunction(columns, predicates, effects, &mut work)?;
    let Some(actual) = actual else {
        work.finish()?;
        return Ok(IoConstraint {
            none: true,
            ..Default::default()
        });
    };
    let mut result = IoConstraint::default();
    if !actual.is_empty() {
        let public = reader_filters
            .map(|filters| extract::conjunction(columns, filters.iter(), effects, &mut work))
            .transpose()?;
        for (ordinal, domain) in actual {
            work.step()?;
            let column = &columns[ordinal];
            // Compare typed domains before any lossy span simplification. For
            // equal instants use the reader's spelling, never a policy's zone.
            let visible = if let Some(reader) = &public {
                reader
                    .as_ref()
                    .and_then(|domains| domains.get(&ordinal))
                    .filter(|known| **known == domain)
                    .ok_or_else(visibility::denied)?
            } else {
                &domain
            };
            result.column_constraints.push(ColumnConstraint {
                column_name: public_name(&column.name)?,
                sql_type: sql_type::render(&column.value_type)?,
                domain: FormattedDomain::new(visible, column, &mut work)?,
            });
        }
        // The SPI models both collections as sets. A plan can project the
        // same physical fields in different orders in two UNION branches.
        result
            .column_constraints
            .sort_by(|a, b| a.column_name.cmp(&b.column_name));
    }
    work.finish()?;
    Ok(result)
}
