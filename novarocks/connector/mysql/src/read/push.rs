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

//! A proposal describes one complete logical operation. Only the typed
//! expression tree below is shipped to the worker, never a SQL template.
mod aggregate;
pub(super) mod dynamic;
pub(super) mod predicates;
pub(super) mod render;
#[cfg(test)]
mod tests;

use super::{Key, Table, invalid};
use crate::{
    Conversion,
    columns::{BoundColumn, ColumnFacts},
    config::Pushdown,
};
use RelationOperation as Operation;
use RelationPredicate as Decision;
use RelationScalar as S;
use novarocks_connector_api::connector::read_stack::adapter::RelationApplication;
use novarocks_connector_types::{ConnectorError, RelationPushdown, relation::*};
use novarocks_scalar_types::FunctionValueType;
pub(super) use render::Expr;
pub(super) use render::Plan;
use render::{Join, Op};
type Input<'a> = RelationInput<'a, Table, Key>;

struct Source {
    plan: Box<Plan>,
    columns: Vec<Option<BoundColumn>>,
}
impl Source {
    fn new(input: &Input<'_>) -> Result<Self, ConnectorError> {
        let t = input.table;
        let all = t.bound()?;
        let mut columns = Vec::with_capacity(input.columns.len());
        for Key(id, ordinal) in &input.columns {
            if id != &t.id {
                return Err(invalid());
            }
            columns.push(match ordinal {
                None => None,
                Some(n) => Some(
                    all.iter()
                        .find(|c| c.original.ordinal == *n)
                        .ok_or_else(invalid)?
                        .clone(),
                ),
            });
        }
        let plan = if let Some(plan) = &t.plan {
            if t.keys().iter().ne(input.columns.iter().copied()) {
                return Err(invalid());
            }
            plan.clone()
        } else {
            Box::new(Plan::Base {
                database: t.remote.0.clone(),
                table: t.remote.1.clone(),
                names: columns
                    .iter()
                    .map(|c| c.as_ref().map(|b| b.original.name.clone()))
                    .collect(),
            })
        };
        Ok(Self { plan, columns })
    }
}
struct Scope<'a> {
    inputs: &'a [Source],
    settings: Pushdown,
}
impl Scope<'_> {
    fn field(&self, e: &RelationExpression) -> Option<(Expr, &BoundColumn)> {
        let S::Input { side, position } = e.expression else {
            return None;
        };
        let c = self.inputs.get(side)?.columns.get(position)?.as_ref()?;
        Some((Expr::Input(side, position), c))
    }
    fn project(&self, items: &[RelationExpression]) -> Option<Vec<(Expr, ColumnFacts)>> {
        items
            .iter()
            .map(|v| {
                let (expr, c) = self.field(v)?;
                Some((expr, c.original.clone()))
            })
            .collect()
    }
    fn translate(
        &self,
        p: &RelationProposal,
    ) -> Option<(Plan, Vec<ColumnFacts>, RelationGuarantee)> {
        let source = self.inputs.first()?;
        let mut join = None;
        let mut predicate = None;
        let mut groups = Vec::new();
        let mut order = Vec::new();
        let mut limit = None;
        let mut guarantee = RelationGuarantee::Exact;
        let passthrough = || {
            source
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| Some((Expr::Input(0, i), c.as_ref()?.original.clone())))
                .collect::<Option<Vec<_>>>()
        };
        let items = match &p.operation {
            Operation::Project(values) => self.project(values)?,
            Operation::Filter(parts) => {
                let mut terms = Vec::new();
                let decisions = parts
                    .iter()
                    .map(|part| {
                        if let Some((expr, d)) = self.condition(part) {
                            terms.push(expr);
                            d
                        } else {
                            Decision::Declined
                        }
                    })
                    .collect();
                predicate = Some(Op::And.combine(terms)?);
                guarantee = RelationGuarantee::Filter(decisions);
                passthrough()?
            }
            Operation::Limit(n) => {
                limit = Some(*n);
                guarantee = RelationGuarantee::Limit { guaranteed: true };
                passthrough()?
            }
            Operation::TopN { limit: n, ordering }
                if self.settings.topn && !ordering.is_empty() =>
            {
                for k in ordering {
                    let (expr, c) = self.field(&k.key)?;
                    if !ordered(c) {
                        return None;
                    }
                    order.push((expr, k.ascending, k.nulls_first));
                }
                limit = Some(*n);
                guarantee = RelationGuarantee::TopN {
                    membership: true,
                    ordered: false,
                };
                passthrough()?
            }
            Operation::Aggregate { keys, outputs } if self.settings.aggregate => {
                for key in keys {
                    let (expr, c) = self.field(key)?;
                    if !groupable(c) {
                        return None;
                    }
                    groups.push(expr);
                }
                outputs
                    .iter()
                    .zip(&p.outputs)
                    .map(|(output, ty)| self.aggregate(keys, output, ty))
                    .collect::<Option<Vec<_>>>()?
            }
            Operation::Join { kind, on, outputs } => {
                let kind = match kind {
                    RelationJoin::Inner => Join::Inner,
                    RelationJoin::Left => Join::Left,
                    RelationJoin::Right => Join::Right,
                };
                let terms = on
                    .iter()
                    .map(|part| {
                        let (expr, d) = self.condition(part)?;
                        (d == Decision::Exact).then_some(expr)
                    })
                    .collect::<Option<Vec<_>>>()?;
                join = Some((
                    kind,
                    self.inputs.get(1)?.plan.clone(),
                    Op::And.combine(terms)?,
                ));
                self.project(outputs)?
            }
            _ => return None,
        };
        let (items, columns) = items.into_iter().unzip();
        Some((
            Plan::Select {
                source: source.plan.clone(),
                items,
                join,
                predicate,
                groups,
                order,
                limit,
            },
            columns,
            guarantee,
        ))
    }
}

fn ordered(c: &BoundColumn) -> bool {
    !matches!(
        c.original.aggregate,
        Some(crate::columns::AggregateWire::IntegerSum | crate::columns::AggregateWire::DecimalSum)
    ) && c.mapping.read == Conversion::Identity
        && matches!(
            c.original.kind.as_str(),
            "tinyint"
                | "smallint"
                | "mediumint"
                | "int"
                | "integer"
                | "bigint"
                | "double"
                | "decimal"
                | "numeric"
        )
        && (!matches!(c.original.kind.as_str(), "decimal" | "numeric")
            || c.original.precision.is_some_and(|n| n <= 38))
}
fn groupable(c: &BoundColumn) -> bool {
    ordered(c)
        || (c.mapping.read == Conversion::Identity
            && matches!(c.original.kind.as_str(), "binary" | "varbinary"))
}

fn benefit(
    settings: Pushdown,
    left: &RelationEstimate,
    right: &RelationEstimate,
    out: &RelationEstimate,
) -> Result<(), &'static str> {
    match settings.capability() {
        RelationPushdown::Eager => return Ok(()),
        RelationPushdown::Automatic => {}
        _ => return Err("join disabled"),
    }
    let (Some(l), Some(r), Some(o)) = (left.bytes, right.bytes, out.bytes) else {
        return Err("missing size estimate");
    };
    if settings.max_bytes.is_some_and(|max| l > max || r > max) {
        return Err("input too large");
    }
    if o as f64 >= settings.ratio * (l as f64 + r as f64) {
        return Err("join expansion");
    }
    Ok(())
}
pub(super) fn apply(
    inputs: &[Input<'_>],
    p: &RelationProposal,
    settings: Pushdown,
) -> RelationApplication<Table, Key> {
    if inputs
        .iter()
        .any(|i| i.table.query.is_some() || i.table.mutation.is_some())
    {
        return Ok(None);
    }
    let first = inputs.first().ok_or_else(invalid)?;
    // The worker must see each widened SUM to check its result range.
    if inputs.iter().any(|i| i.table.requires_result_check()) {
        tracing::debug!("MySQL SUM requires a local result range check");
        return Ok(None);
    }
    if matches!(p.operation, Operation::Join { .. }) {
        let right = inputs.get(1).ok_or_else(invalid)?;
        if let Err(reason) = benefit(settings, first.estimate, right.estimate, &p.output_estimate) {
            tracing::debug!(reason, "Declined MySQL join");
            return Ok(None);
        }
    }
    let sources = inputs
        .iter()
        .map(Source::new)
        .collect::<Result<Vec<_>, _>>()?;
    let scope = Scope {
        inputs: &sources,
        settings,
    };
    let Some((plan, mut columns, guarantee)) = scope.translate(p) else {
        let operation = match p.operation {
            Operation::Filter(_) => "filter",
            Operation::Project(_) => "projection",
            Operation::Aggregate { .. } => "aggregate",
            Operation::Limit(_) => "limit",
            Operation::TopN { .. } => "topn",
            Operation::Join { .. } => "join",
        };
        let reason = match &p.operation {
            Operation::TopN { .. } if !settings.topn => "TopN disabled",
            Operation::Aggregate { .. } if !settings.aggregate => "aggregation disabled",
            Operation::TopN { .. } => "ordering is not equivalent",
            Operation::Aggregate { .. } => "grouping or aggregate is not equivalent",
            Operation::Join { .. } => "join condition or projection is not exact",
            Operation::Project(_) => "computed projection",
            Operation::Filter(_) => "no safe predicate for this mapping and session",
            Operation::Limit(_) => "unmapped limit input",
        };
        tracing::debug!(operation, reason, "Declined MySQL operation");
        return Ok(None);
    };
    if columns.len() != p.outputs.len() {
        return Err(invalid());
    }
    for (i, (col, ty)) in columns.iter_mut().zip(&p.outputs).enumerate() {
        col.ordinal = u32::try_from(i + 1).map_err(|_| invalid())?;
        col.name = format!("c{i}");
        col.nullable = ty.nullable();
    }
    let mut table = first.table.clone();
    table.plan = Some(Box::new(plan));
    table.id = uuid::Uuid::now_v7().into_bytes();
    table.columns = columns;
    let mapped = table.bound()?;
    if mapped
        .iter()
        .zip(&p.outputs)
        .any(|(c, t)| c.nullable != t.nullable() || &c.mapping.output != t.value_type().kind())
    {
        tracing::debug!("Declined MySQL output type conversion");
        return Ok(None);
    }
    let estimate = match &p.operation {
        Operation::Aggregate { keys, outputs }
            if p.output_estimate.origin == EstimateOrigin::Unknown =>
        {
            aggregate::estimate(first.estimate, keys, outputs, &p.outputs).unwrap_or_default()
        }
        Operation::Filter(_) if p.output_estimate.origin == EstimateOrigin::Unknown => {
            RelationEstimate::default()
        }
        Operation::Limit(n) | Operation::TopN { limit: n, .. } => {
            let mut e = first.estimate.clone();
            if let Some(rows) = e.rows
                && rows > *n
            {
                let scale =
                    |v: u64| (u128::from(v) * u128::from(*n)).div_ceil(u128::from(rows)) as u64;
                e.bytes = e.bytes.map(scale);
                for v in e.column_bytes.iter_mut().flatten() {
                    *v = scale(*v)
                }
                e.rows = Some(*n);
            }
            e.origin = EstimateOrigin::Derived;
            e
        }
        _ => p.output_estimate.clone(),
    };
    Ok(Some(AppliedRelation {
        columns: table.keys(),
        table,
        types: p.outputs.clone(),
        guarantee,
        estimate,
    }))
}
