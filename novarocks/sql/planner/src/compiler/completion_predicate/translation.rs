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

//! Derive a necessary TRUE set for one original predicate. Negation travels
//! down the tree so that only exact leaves ever take a complement.

use std::cmp::Ordering;

use novarocks_connector_types::{
    MAX_TUPLE_DOMAIN_COLUMNS, MAX_VALUE_SET_DISCRETE_VALUES, MAX_VALUE_SET_RANGES,
};
use novarocks_functions::FunctionResultType;
use novarocks_scalar_types::{FunctionArgumentType, FunctionKind, ValueLogicalType};

use super::*;
use crate::analysis::LocalBindingId;
use crate::common::BooleanOp;
use crate::common::binary_operator::{
    permits_equality_substitution, typed_comparison, typed_in_list, typed_operands,
};
use crate::common::preimage::{self, Predicate};
use crate::compiler::SqlFunctionCatalog;
use novarocks_functions::preimage::Value;

/// Exact carrier domains in which a connector scan can use ordinary comparison
/// of its own column against a checked non-NULL constant.
fn supports_connector_scan_comparison(ty: &novarocks_physical_plan::ValueType) -> bool {
    use arrow::datatypes::{DataType, TimeUnit};
    use novarocks_scalar_types::{TemporalType, ValueKind, ValueLogicalType};

    match ty.value_type().kind() {
        ValueKind::Temporal(temporal) => {
            return matches!(
                temporal,
                TemporalType::Time(_)
                    | TemporalType::TimeWithTimeZone(_)
                    | TemporalType::Timestamp(_)
                    | TemporalType::TimestampWithTimeZone(_)
            );
        }
        // VARCHAR width constrains stored values, not their comparison.
        // CHAR padding is not represented by the connector string domain.
        ValueKind::BoundedCharacter(_) if !is_varchar(ty) => return false,
        _ => {}
    }
    ty.logical_type() == ValueLogicalType::Physical
        && match ty.data_type() {
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(
                TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond,
                None,
            )
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::BinaryView => true,
            DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, Some(zone)) => {
                zone.eq_ignore_ascii_case("UTC")
            }
            _ => false,
        }
}

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub(in crate::compiler) struct Extraction {
    pub(in crate::compiler) summary: TupleDomain<u32>,
    pub(in crate::compiler) exact: bool,
    pub(super) read_atom: bool,
}

impl Extraction {
    /// A boolean or lexical wrapper can retain a precise domain without
    /// being an eligible read atom itself.
    fn wrapped(outcome: TranslationOutcome<Self>) -> Translation<Self> {
        let Translated(mut extraction) = outcome else {
            return Ok(Capacity);
        };
        extraction.read_atom = false;
        Ok(Translated(extraction))
    }

    fn unknown() -> Self {
        Self {
            summary: TupleDomain::all(),
            exact: false,
            read_atom: false,
        }
    }
}

#[derive(Debug)]
pub(in crate::compiler) enum TranslationOutcome<T> {
    Translated(T),
    Capacity,
}

use TranslationOutcome::{Capacity, Translated};
type Translation<T> = Result<TranslationOutcome<T>, SqlCompileError>;

pub(super) fn translate_connector(
    scan: &PlanScanNode,
    columns: &BTreeMap<ColumnId, ConnectorPredicateColumn>,
    predicate: &TypedExpr,
    functions: Option<&dyn SqlFunctionCatalog>,
    work: &mut CompileCheckpoints<'_>,
) -> Translation<Extraction> {
    Resolver::Connector {
        scan,
        columns,
        functions,
    }
    .translate(predicate, false, None, work)
}

pub(in crate::compiler) fn translate_system(
    predicate: &TypedExpr,
    column: impl Fn(&TypedExpr) -> Option<ConnectorPredicateColumn>,
    literal: impl Fn(&TypedExpr, ConnectorValueType) -> Result<Option<ConnectorValue>, SqlCompileError>,
    work: &mut CompileCheckpoints<'_>,
) -> Translation<Extraction> {
    Resolver::System {
        column: &column,
        literal: &literal,
    }
    .translate(predicate, false, None, work)
}

type SystemLiteral<'a> =
    dyn Fn(&TypedExpr, ConnectorValueType) -> Result<Option<ConnectorValue>, SqlCompileError> + 'a;

enum Resolver<'a> {
    Connector {
        functions: Option<&'a dyn SqlFunctionCatalog>,
        scan: &'a PlanScanNode,
        columns: &'a BTreeMap<ColumnId, ConnectorPredicateColumn>,
    },
    System {
        column: &'a dyn Fn(&TypedExpr) -> Option<ConnectorPredicateColumn>,
        literal: &'a SystemLiteral<'a>,
    },
}

pub(in crate::compiler) type Environment<'a> = Option<&'a Binding<'a>>;
pub(in crate::compiler) struct Binding<'a> {
    pub(in crate::compiler) id: LocalBindingId,
    pub(in crate::compiler) initializer: &'a TypedExpr,
    pub(in crate::compiler) defining: Environment<'a>,
}

/// Follow the lexical parent of a definition, even when a later binding
/// shadows the same address. No expression is cloned or rewritten.
pub(in crate::compiler) fn resolve<'a>(
    mut expr: &'a TypedExpr,
    mut env: Environment<'a>,
) -> Option<(&'a TypedExpr, Environment<'a>)> {
    loop {
        expr = unnest(expr);
        let ExprKind::LocalValue(id) = &expr.kind else {
            return Some((expr, env));
        };
        let binding =
            std::iter::successors(env, |scope| scope.defining).find(|binding| binding.id == *id)?;
        if expr.value_type != binding.initializer.value_type {
            return None;
        }
        expr = binding.initializer;
        env = binding.defining;
    }
}

impl Resolver<'_> {
    #[recursive::recursive]
    fn translate(
        &self,
        predicate: &TypedExpr,
        negated: bool,
        env: Environment<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Translation<Extraction> {
        work.step()?;
        if let Some(operand) = crate::common::negation::typed_boolean_operand(predicate) {
            return Extraction::wrapped(self.translate(operand, !negated, env, work)?);
        }
        match &predicate.kind {
            ExprKind::Nested(inner) => self.translate(inner, negated, env, work),
            ExprKind::LocalValue(_) => {
                let Some((expr, defining)) = resolve(predicate, env) else {
                    return Ok(Translated(Extraction::unknown()));
                };
                Extraction::wrapped(self.translate(expr, negated, defining, work)?)
            }
            ExprKind::Let {
                binding,
                initializer,
                body,
            } => {
                let scope = Binding {
                    id: *binding,
                    initializer,
                    defining: env,
                };
                Extraction::wrapped(self.translate(body, negated, Some(&scope), work)?)
            }
            ExprKind::BooleanConnective { left, op, right } => {
                if (*op == BooleanOp::Or) != negated {
                    return self.disjunction(predicate, negated, env, work);
                }
                let Translated(a) = self.translate(left, negated, env, work)? else {
                    return Ok(Capacity);
                };
                let Translated(b) = self.translate(right, negated, env, work)? else {
                    return Ok(Capacity);
                };
                let Translated(summary) = checked_intersect(&a.summary, &b.summary, work)? else {
                    return Ok(Capacity);
                };
                Ok(Translated(Extraction {
                    summary,
                    exact: a.exact && b.exact,
                    read_atom: false,
                }))
            }
            _ => {
                let Translated(atom) = self.lower_atom_with_literal(predicate, env, work)? else {
                    return Ok(Capacity);
                };
                match atom {
                    Some(atom) => atom.extract(negated, work),
                    None => Ok(Translated(Extraction::unknown())),
                }
            }
        }
    }

    fn disjunction(
        &self,
        predicate: &TypedExpr,
        negated: bool,
        env: Environment<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Translation<Extraction> {
        let mut stack = vec![predicate];
        let mut branches = Vec::new();
        let mut all_exact = true;
        let mut tautology = false;
        while let Some(expr) = stack.pop() {
            work.step()?;
            match &expr.kind {
                ExprKind::Nested(inner) => stack.push(inner),
                ExprKind::BooleanConnective { left, op, right }
                    if (*op == BooleanOp::Or) != negated =>
                {
                    stack.push(right);
                    stack.push(left);
                }
                _ => {
                    let Translated(branch) = self.translate(expr, negated, env, work)? else {
                        return Ok(Capacity);
                    };
                    all_exact &= branch.exact;
                    tautology |= branch.summary.is_all();
                    if !branch.summary.is_none() {
                        branches.push(branch.summary);
                    }
                }
            }
        }
        if tautology {
            return Ok(Translated(Extraction {
                summary: TupleDomain::all(),
                exact: all_exact,
                read_atom: false,
            }));
        }
        // Test the original branches. Intermediate column unions may have
        // lost both column correlations and entire restrictions.
        let exact = all_exact
            && (branches.len() <= 1 || {
                let first = branches[0].columns().next();
                branches.iter().all(|branch| branch.columns().eq(first))
            });
        while branches.len() > 1 {
            let mut next = Vec::with_capacity(branches.len().div_ceil(2));
            let mut iter = branches.into_iter();
            while let Some(left) = iter.next() {
                work.step()?;
                let Some(right) = iter.next() else {
                    next.push(left);
                    break;
                };
                let mut common = BTreeMap::new();
                for column in left.columns() {
                    work.step()?;
                    if let Some(b) = right.domain_for(column) {
                        let a = left.domain_for(column).expect("enumerated column");
                        let Translated(domain) = checked_union(a, b, work)? else {
                            return Ok(Capacity);
                        };
                        if !domain.is_all() {
                            common.insert(*column, domain);
                        }
                    }
                }
                next.push(TupleDomain::with_column_domains(common).map_err(connector_error)?);
            }
            branches = next;
        }
        Ok(Translated(Extraction {
            summary: branches.pop().unwrap_or_else(TupleDomain::none),
            exact,
            read_atom: false,
        }))
    }

    fn column(
        &self,
        expression: &TypedExpr,
        env: Environment<'_>,
    ) -> Option<ConnectorPredicateColumn> {
        let (expression, _) = resolve(expression, env)?;
        match self {
            Self::Connector { scan, columns, .. } => lower_column(scan, columns, expression),
            Self::System { column, .. } => column(expression),
        }
    }

    fn literal(
        &self,
        expression: &TypedExpr,
        expected: ConnectorValueType,
        env: Environment<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<ConnectorValue>, SqlCompileError> {
        let Some((expression, env)) = resolve(expression, env) else {
            return Ok(None);
        };
        match self {
            Self::System { literal, .. } => literal(expression, expected),
            Self::Connector { .. } => {
                if let ConnectorValueType::Temporal(declaration) = expected {
                    let ExprKind::Constant(value) = &expression.kind else {
                        return Ok(None);
                    };
                    if expression.value_type.value_type().temporal() != Some(declaration)
                        || value.value_type() != &expression.value_type
                    {
                        return Ok(None);
                    }
                    work.flush()?;
                    let decoded = value.temporal_observed(
                        novarocks_scalar_types::CompilePhase::Validate,
                        work.control(),
                    )?;
                    Ok(decoded.map(|value| ConnectorValue::Temporal {
                        data_type: declaration,
                        value,
                    }))
                } else {
                    read_endpoint(expression, expected, env)
                }
            }
        }
    }

    fn preimage_atom(
        &self,
        predicate: &TypedExpr,
        env: Environment<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Translation<Option<AtomDomain>> {
        let Self::Connector {
            scan,
            columns,
            functions: Some(functions),
        } = self
        else {
            return Ok(Translated(None));
        };
        let Some(analysis) = preimage::typed(
            predicate,
            env,
            resolve,
            |source| lower_column(scan, columns, source),
            *functions,
            work,
        )?
        else {
            return Ok(Translated(None));
        };
        let column = analysis.leaf;
        let ty = column.value_type;
        let value = |v| -> Result<ConnectorValue, SqlCompileError> {
            match (ty, v) {
                (ConnectorValueType::Date, Value::Date(d)) => Ok(ConnectorValue::Date(d)),
                (ConnectorValueType::BigInt, Value::BigInt(n)) => Ok(ConnectorValue::BigInt(n)),
                (ConnectorValueType::Temporal(data_type), Value::Temporal(value)) => {
                    Ok(ConnectorValue::Temporal { data_type, value })
                }
                _ => Err(SqlCompileError::Compilation(
                    "preimage endpoint differs from the scan column type".into(),
                )),
            }
        };
        let null_check = matches!(analysis.predicate, Predicate::Null { .. });
        let domain = match analysis.predicate {
            Predicate::Null { negated: true } => Domain::not_null(ty),
            Predicate::Null { negated: false } => Domain::only_null(ty),
            Predicate::Values(set) => {
                let bound = |b| -> Result<Bound, SqlCompileError> {
                    Ok(match b {
                        std::ops::Bound::Unbounded => Bound::Unbounded,
                        std::ops::Bound::Included(v) => Bound::Inclusive(value(v)?),
                        std::ops::Bound::Excluded(v) => Bound::Exclusive(value(v)?),
                    })
                };
                if set.ranges().len() > MAX_VALUE_SET_RANGES {
                    return Ok(Capacity);
                }
                let mut ranges = Vec::with_capacity(set.ranges().len());
                for r in set.ranges() {
                    work.step()?;
                    ranges.push(
                        Range::try_new(ty, bound(r.low)?, bound(r.high)?)
                            .map_err(connector_error)?,
                    );
                }
                Domain::new(
                    ValueSet::of_ranges(ty, ranges).map_err(connector_error)?,
                    false,
                )
            }
            Predicate::Points(points) => {
                let mut values = Vec::with_capacity(points.len());
                for point in points {
                    work.step()?;
                    values.push(value(point)?);
                }
                Domain::new(
                    ValueSet::of_values(ty, values).map_err(connector_error)?,
                    false,
                )
            }
        };
        Ok(Translated(Some(AtomDomain {
            column: column.ordinal,
            domain,
            exact_true_set: analysis.exact,
            read_atom: !null_check,
            null_check,
        })))
    }

    fn lower_atom_with_literal(
        &self,
        predicate: &TypedExpr,
        env: Environment<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Translation<Option<AtomDomain>> {
        let connector = matches!(self, Self::Connector { .. });
        if let ExprKind::IsNull { expr, negated } = &predicate.kind {
            let Some(column) = self.column(expr, env) else {
                return self.preimage_atom(predicate, env, work);
            };
            return Ok(Translated(Some(AtomDomain {
                column: column.ordinal,
                domain: if *negated {
                    Domain::not_null(column.value_type)
                } else {
                    Domain::only_null(column.value_type)
                },
                exact_true_set: true,
                null_check: true,
                read_atom: true,
            })));
        }
        let ExprKind::FunctionCall { binding, .. } = &predicate.kind else {
            return Ok(Translated(None));
        };
        let (column, domain, read_atom) = if let Some((op, [left, right])) =
            typed_comparison(predicate)
        {
            let Some((operator, _)) = typed_operands(predicate) else {
                return Ok(Translated(None));
            };
            if operator.comparison().is_none()
                || !crate::common::binary_operator::matches_comparison(
                    binding,
                    operator,
                    [&left.value_type, &right.value_type],
                    &predicate.value_type,
                )
                || [left, right].iter().any(|operand| {
                    !permits_equality_substitution(&operand.value_type)
                        || (connector && !supports_connector_scan_comparison(&operand.value_type))
                })
            {
                return Ok(Translated(None));
            }
            let (column, op, literal) = if let Some(column) = self.column(left, env) {
                (column, op, right)
            } else if let Some(column) = self.column(right, env) {
                (column, reverse_comparison(op), left)
            } else {
                return self.preimage_atom(predicate, env, work);
            };
            if !column.value_type.is_orderable() && !matches!(op, BinOp::Eq | BinOp::Ne) {
                return Ok(Translated(None));
            }
            let Some(value) = self.literal(literal, column.value_type, env, work)? else {
                return Ok(Translated(None));
            };
            if value.payload_bytes() > MAX_CONNECTOR_VALUE_BYTES {
                return Ok(Capacity);
            }
            (
                column,
                comparison_domain(column.value_type, op, value).map_err(connector_error)?,
                left.value_type.data_type() == right.value_type.data_type()
                    && left.value_type.value_type().temporal()
                        == right.value_type.value_type().temporal()
                    && !literal.value_type.nullable()
                    && matches!(
                        unnest(literal).kind,
                        ExprKind::Literal(_) | ExprKind::Constant(_)
                    ),
            )
        } else if let Some((probe, candidates)) = typed_in_list(predicate) {
            // typed_in_list has established the operator identity. Check the
            // selected group against this occurrence before deriving a domain.
            let [
                FunctionArgumentType::Value(probe_type),
                FunctionArgumentType::CandidateGroup { element_type },
            ] = binding.selected.argument_types.as_ref()
            else {
                return Ok(Translated(None));
            };
            if binding.kind != FunctionKind::Scalar
                || binding.logical_argument_count != 2
                || binding.selected.aggregate.is_some()
                || !matches!(&binding.selected.result_type, FunctionResultType::Scalar(result) if result == &predicate.value_type)
                || predicate.value_type.logical_type() != ValueLogicalType::Physical
                || predicate.value_type.data_type() != &DataType::Boolean
                || predicate.value_type.nullable()
                    != (probe_type.nullable() || element_type.nullable())
                || probe_type != &probe.value_type
                || !permits_equality_substitution(probe_type)
                || !probe_type.same_physical_binding_ignoring_root_nullability_observed(
                    element_type,
                    || work.step(),
                )?
            {
                return Ok(Translated(None));
            }
            if candidates.len() > MAX_VALUE_SET_DISCRETE_VALUES
                || candidates.len() > MAX_VALUE_SET_RANGES
            {
                return Ok(Capacity);
            }
            let Some(column) = self.column(probe, env) else {
                return self.preimage_atom(predicate, env, work);
            };
            let mut values = Vec::with_capacity(candidates.len());
            let mut nullable = false;
            for candidate in candidates {
                work.step()?;
                if !candidate
                    .value_type
                    .same_physical_binding_ignoring_root_nullability_observed(
                        element_type,
                        || work.step(),
                    )?
                {
                    return Ok(Translated(None));
                }
                nullable |= candidate.value_type.nullable();
                let Some((resolved, _)) = resolve(candidate, env) else {
                    return Ok(Translated(None));
                };
                if connector
                    && !matches!(resolved.kind, ExprKind::Literal(_) | ExprKind::Constant(_))
                {
                    return Ok(Translated(None));
                }
                let Some(value) = self.literal(candidate, column.value_type, env, work)? else {
                    return Ok(Translated(None));
                };
                if value.payload_bytes() > MAX_CONNECTOR_VALUE_BYTES {
                    return Ok(Capacity);
                }
                values.push(value);
            }
            if nullable != element_type.nullable() {
                return Ok(Translated(None));
            }
            let set = ValueSet::of_values(column.value_type, values).map_err(connector_error)?;
            (column, Domain::new(set, false), !nullable)
        } else {
            return Ok(Translated(None));
        };
        Ok(Translated(Some(AtomDomain {
            column: column.ordinal,
            domain,
            exact_true_set: true,
            null_check: false,
            read_atom,
        })))
    }
}

struct AtomDomain {
    column: u32,
    domain: Domain,
    exact_true_set: bool,
    null_check: bool,
    read_atom: bool,
}

impl AtomDomain {
    fn extract(self, negated: bool, work: &mut CompileCheckpoints<'_>) -> Translation<Extraction> {
        let domain = if !negated {
            self.domain
        } else if !self.exact_true_set {
            return Ok(Translated(Extraction::unknown()));
        } else if self.null_check {
            if self.domain.null_allowed() {
                Domain::not_null(self.domain.value_type())
            } else {
                Domain::only_null(self.domain.value_type())
            }
        } else {
            let Translated(values) = complement_non_null(self.domain.values(), work)? else {
                return Ok(Capacity);
            };
            Domain::new(values, false)
        };
        let domain = complete_datetime_offer(domain, work)?;
        let summary = TupleDomain::with_column_domains(BTreeMap::from([(self.column, domain)]))
            .map_err(connector_error)?;
        Ok(Translated(Extraction {
            summary,
            exact: self.exact_true_set,
            read_atom: self.read_atom,
        }))
    }
}

fn complement_non_null(set: &ValueSet, work: &mut CompileCheckpoints<'_>) -> Translation<ValueSet> {
    let ty = set.value_type();
    if ty == ConnectorValueType::Boolean {
        let mut missing = Vec::new();
        for value in [
            ConnectorValue::Boolean(false),
            ConnectorValue::Boolean(true),
        ] {
            if !set.contains_value(&value).map_err(connector_error)? {
                missing.push(value);
            }
        }
        return Ok(Translated(
            ValueSet::of_values(ty, missing).map_err(connector_error)?,
        ));
    }
    let opposite = |bound: &Bound| match bound {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Inclusive(value) => Bound::Exclusive(value.clone()),
        Bound::Exclusive(value) => Bound::Inclusive(value.clone()),
    };
    let mut ranges = Vec::new();
    let mut low = Bound::Unbounded;
    for range in set.ranges() {
        work.step()?;
        if !range.low().is_unbounded() {
            if ranges.len() == MAX_VALUE_SET_RANGES {
                return Ok(Capacity);
            }
            ranges.push(Range::try_new(ty, low, opposite(range.low())).map_err(connector_error)?);
        }
        low = opposite(range.high());
    }
    if !low.is_unbounded() || set.is_none() {
        if ranges.len() == MAX_VALUE_SET_RANGES {
            return Ok(Capacity);
        }
        ranges.push(Range::try_new(ty, low, Bound::Unbounded).map_err(connector_error)?);
    }
    Ok(Translated(
        ValueSet::of_ranges(ty, ranges).map_err(connector_error)?,
    ))
}

/// Preserve the SPI's early NONE and the order in which it attempts column
/// intersections. Only the final merged map is subject to the column limit.
pub(super) fn checked_intersect(
    left: &TupleDomain<u32>,
    right: &TupleDomain<u32>,
    work: &mut CompileCheckpoints<'_>,
) -> Translation<TupleDomain<u32>> {
    let (Some(a), Some(b)) = (left.domains(), right.domains()) else {
        return Ok(Translated(TupleDomain::none()));
    };
    let mut columns = a.len();
    let mut preflight = false;
    for (column, domain) in b {
        work.step()?;
        if let Some(other) = a.get(column) {
            preflight |= may_overflow(other, domain)?;
        } else {
            columns = checked_sum(columns, 1)?;
        }
    }
    if preflight || columns > MAX_TUPLE_DOMAIN_COLUMNS {
        for (column, domain) in b {
            work.step()?;
            let Some(other) = a.get(column) else {
                continue;
            };
            if may_overflow(other, domain)? && !intersection_fits(other, domain, work)? {
                return Ok(Capacity);
            }
            if other.intersect(domain).map_err(connector_error)?.is_none() {
                return Ok(Translated(TupleDomain::none()));
            }
        }
        if columns > MAX_TUPLE_DOMAIN_COLUMNS {
            return Ok(Capacity);
        }
    }
    work.step()?;
    Ok(Translated(left.intersect(right).map_err(connector_error)?))
}

fn checked_sum(a: usize, b: usize) -> Result<usize, SqlCompileError> {
    a.checked_add(b)
        .ok_or_else(|| SqlCompileError::Compilation("predicate domain count overflow".into()))
}

fn may_overflow(a: &Domain, b: &Domain) -> Result<bool, SqlCompileError> {
    Ok(checked_sum(a.values().ranges().len(), b.values().ranges().len())? > MAX_VALUE_SET_RANGES)
}

/// Compare like ends. A closed low precedes an open low, and a closed high
/// follows an open high. The same reversal applies to unbounded endpoints.
pub(in crate::compiler) fn compare_end(
    a: &Bound,
    b: &Bound,
    high: bool,
) -> Result<Ordering, SqlCompileError> {
    let direction = |order: Ordering| if high { order.reverse() } else { order };
    Ok(match (a.value(), b.value()) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => direction(Ordering::Less),
        (Some(_), None) => direction(Ordering::Greater),
        (Some(x), Some(y)) => x
            .try_compare_same_type(y)
            .ok_or_else(|| {
                SqlCompileError::Compilation("incomparable predicate domain bounds".into())
            })?
            .then_with(|| {
                direction(matches!(a, Bound::Exclusive(_)).cmp(&matches!(b, Bound::Exclusive(_))))
            }),
    })
}

fn singleton_range(range: &Range) -> Result<ValueSet, SqlCompileError> {
    ValueSet::of_ranges(range.value_type(), vec![range.clone()]).map_err(connector_error)
}

fn intersection_fits(
    a: &Domain,
    b: &Domain,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    let (mut left, mut right) = (a.values().ranges(), b.values().ranges());
    let mut count = 0;
    while let (Some(x), Some(y)) = (left.first(), right.first()) {
        work.step()?;
        let segment = singleton_range(x)?
            .intersect(&singleton_range(y)?)
            .map_err(connector_error)?;
        count = checked_sum(count, segment.ranges().len())?;
        if count > MAX_VALUE_SET_RANGES {
            return Ok(false);
        }
        let order = compare_end(x.high(), y.high(), true)?;
        if order != Ordering::Greater {
            left = &left[1..];
        }
        if order != Ordering::Less {
            right = &right[1..];
        }
    }
    Ok(true)
}

pub(super) fn checked_union(
    a: &Domain,
    b: &Domain,
    work: &mut CompileCheckpoints<'_>,
) -> Translation<Domain> {
    work.step()?;
    if may_overflow(a, b)? {
        let (mut left, mut right) = (a.values().ranges(), b.values().ranges());
        let mut tail: Option<ValueSet> = None;
        let mut completed = 0;
        while !left.is_empty() || !right.is_empty() {
            work.step()?;
            let take_left = match (left.first(), right.first()) {
                (Some(x), Some(y)) => compare_end(x.low(), y.low(), false)? != Ordering::Greater,
                _ => !left.is_empty(),
            };
            let input = if take_left { &mut left } else { &mut right };
            let next = singleton_range(&input[0])?;
            *input = &input[1..];
            tail = Some(match tail {
                None => next,
                Some(previous) => {
                    let merged = previous.union(&next).map_err(connector_error)?;
                    if merged.ranges().len() == 1 {
                        merged
                    } else {
                        completed = checked_sum(completed, 1)?;
                        // A separate, live tail needs one more output slot.
                        if completed >= MAX_VALUE_SET_RANGES {
                            return Ok(Capacity);
                        }
                        next
                    }
                }
            });
        }
    }
    Ok(Translated(a.union(b).map_err(connector_error)?))
}
