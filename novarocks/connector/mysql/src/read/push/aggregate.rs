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

use super::Plan;
use super::{
    ColumnFacts, Expr, FunctionValueType, RelationAggregateOutput as Output, RelationExpression,
    Scope, ordered, predicates::null_preserving, render::Agg,
};
use crate::columns::AggregateWire as Wire;
use arrow_schema::DataType as T;
use novarocks_scalar_types::DecimalOverflowPolicy;

// A signed BIGINT accumulator checks each partial addition. MySQL's wider
// DECIMAL state can hide an overflowing prefix followed by cancellation.
fn safe_integer_sum(plan: &Plan, column: &ColumnFacts, input: &T) -> bool {
    if column
        .declaration
        .split_ascii_whitespace()
        .any(|s| s.eq_ignore_ascii_case("unsigned"))
        || column.aggregate == Some(Wire::Count)
    {
        return true;
    }
    let bits = match input {
        T::Int8 => 8,
        T::Int16 => 16,
        T::Int32 => 32,
        T::Int64 => 64,
        _ => return false,
    };
    let mut current = plan;
    while let Plan::Select {
        source,
        limit,
        join,
        ..
    } = current
    {
        if limit.is_some_and(|rows| rows <= (1u64 << (64 - bits))) {
            return true;
        }
        if join.is_some() {
            break;
        }
        current = source;
    }
    false
}

fn result(ty: &FunctionValueType, wire: Wire) -> Option<ColumnFacts> {
    let (kind, precision, scale) = match ty.data_type() {
        T::Int64 => ("bigint", Some(19), Some(0)),
        T::Float64 => ("double", None, None),
        T::Decimal128(p, s) if (0..=30).contains(s) => ("decimal", Some(*p), Some(*s as u8)),
        _ => return None,
    };
    Some(ColumnFacts {
        aggregate: Some(wire),
        is_view: false,
        ordinal: 0,
        name: String::new(),
        kind: kind.into(),
        declaration: kind.into(),
        precision,
        scale,
        fractional: None,
        characters: None,
        bytes: None,
        collation: None,
        nullable: ty.nullable(),
        comment: None,
        primary_key_ordinal: None,
        locator: None,
    })
}
impl Scope<'_> {
    pub(super) fn aggregate(
        &self,
        keys: &[RelationExpression],
        output: &Output,
        ty: &FunctionValueType,
    ) -> Option<(Expr, ColumnFacts)> {
        let (name, args, overflow) = match output {
            Output::Group(position) => {
                let (expr, c) = self.field(keys.get(*position)?)?;
                return Some((expr, c.original.clone()));
            }
            Output::Function {
                name,
                arguments,
                overflow,
            } => (name.as_str(), arguments.as_slice(), overflow),
        };
        if name == "count" && args.is_empty() && ty.data_type() == &T::Int64 {
            return Some((Expr::Aggregate(Agg::Count, None), result(ty, Wire::Count)?));
        }
        let [arg] = args else { return None };
        let (expr, c) = self.field(arg)?;
        let input = arg.value_type.data_type();
        let out = ty.data_type();
        let single = |fun| Expr::Aggregate(fun, Some(Box::new(expr.clone())));
        if name == "count" && out == &T::Int64 && null_preserving(c) {
            return Some((single(Agg::Count), result(ty, Wire::Count)?));
        }
        if !ordered(c) {
            return None;
        }
        let (fun, wire) = match (name, input, out) {
            ("min" | "max", a, b) if a == b => {
                return Some((
                    single(if name == "min" { Agg::Min } else { Agg::Max }),
                    c.original.clone(),
                ));
            }
            ("sum", T::Int8 | T::Int16 | T::Int32 | T::Int64, T::Int64)
                if safe_integer_sum(&self.inputs.first()?.plan, &c.original, input) =>
            {
                (Agg::Sum, Wire::IntegerSum)
            }
            ("sum", T::Decimal128(_, a), T::Decimal128(_, b))
                if a == b && *overflow == DecimalOverflowPolicy::ReportError =>
            {
                (Agg::Sum, Wire::DecimalSum)
            }
            ("sum", T::Float64, T::Float64) => (Agg::Sum, Wire::Floating),
            ("avg", T::Decimal128(p, s), _) if input == out && (0..=30).contains(s) => {
                let Expr::Input(side, position) = expr else {
                    return None;
                };
                return Some((
                    Expr::DecimalAverage {
                        side,
                        position,
                        precision: *p,
                        scale: *s as u8,
                    },
                    result(ty, Wire::DecimalAverage)?,
                ));
            }
            ("avg", T::Int8 | T::Int16 | T::Int32 | T::Int64 | T::Float64, T::Float64) => {
                (Agg::Avg, Wire::Floating)
            }
            ("stddev_samp" | "stddev", _, T::Float64) => (Agg::StdSample, Wire::Floating),
            ("stddev_pop", _, T::Float64) => (Agg::StdPopulation, Wire::Floating),
            ("var_samp" | "variance", _, T::Float64) => (Agg::VarSample, Wire::Floating),
            ("var_pop", _, T::Float64) => (Agg::VarPopulation, Wire::Floating),
            _ => return None,
        };
        Some((single(fun), result(ty, wire)?))
    }
}

// Before cost search there is no physical aggregate estimate yet. A global
// aggregate always emits one row. A single grouping key needs its own NDV,
// not a product of unrelated per-column estimates.
pub(super) fn estimate(
    input: &super::RelationEstimate,
    keys: &[RelationExpression],
    outputs: &[Output],
    types: &[FunctionValueType],
) -> Option<super::RelationEstimate> {
    use novarocks_connector_types::StatementColumnEstimate as Column;
    let (rows, group) = match keys {
        [] => (1, Column::default()),
        [key] => {
            let super::S::Input { side: 0, position } = key.expression else {
                return None;
            };
            let c = input.columns.get(position)?;
            let ndv = c.distinct?;
            let nulls = if key.value_type.nullable() {
                u64::from(c.null_fraction()? > 0.)
            } else {
                0
            };
            let rows = input.rows?.min(ndv.checked_add(nulls)?);
            if rows == 0 {
                return None;
            }
            (
                rows,
                Column::new(Some(ndv.min(rows)), Some(nulls as f64 / rows as f64)),
            )
        }
        _ => return None,
    };
    let columns = outputs
        .iter()
        .map(|o| match o {
            Output::Group(0) => group,
            Output::Function { name, .. } if name == "count" => Column::new(None, Some(0.)),
            _ => Column::default(),
        })
        .collect();
    let column_bytes = types
        .iter()
        .map(|ty| rows.checked_mul(ty.data_type().primitive_width()? as u64 + 1))
        .collect::<Vec<_>>();
    Some(super::RelationEstimate {
        origin: super::EstimateOrigin::Derived,
        columns,
        rows: Some(rows),
        bytes: column_bytes
            .iter()
            .try_fold(0u64, |n, b| n.checked_add((*b)?)),
        column_bytes,
    })
}
