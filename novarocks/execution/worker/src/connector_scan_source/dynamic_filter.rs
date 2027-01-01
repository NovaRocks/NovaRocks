// SPDX-License-Identifier: Apache-2.0

//! Read the membership consumers that belong to this driver's compiled scan.
//! Design: ADR-0503 (docs/adr/ADR-0503-reuse-scan-membership-at-file-open.md)

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use novarocks_connector_api::connector::read_stack::{
    BoundsMatch, ColumnValueBounds, ConnectorReadColumnHandle as Column,
    ConnectorReadDynamicFilter, DynamicFilter, DynamicFilterSnapshot,
};
use novarocks_connector_types::{
    Bound, ConnectorScalarValue as Scalar, ConnectorValue as Value, ConnectorValueType as Type,
    Domain, Range, TupleDomain, ValueSet,
};
use novarocks_execution::exec::node::scan::ScanRuntimeFilters;
use novarocks_execution::runtime_filter::{
    MembershipBatchQuery, RuntimeFilterArtifactQueryError as Error,
};

use crate::ConnectorReadDescriptor;

pub(super) fn for_driver(
    descriptor: &ConnectorReadDescriptor,
    filters: Option<ScanRuntimeFilters>,
) -> Arc<ConnectorReadDynamicFilter> {
    let initial = descriptor.complete_dynamic_filter();
    let covered = initial.columns_covered();
    let Some(filters) = filters.filter(|_| !covered.is_empty()) else {
        return initial.clone();
    };
    let columns = descriptor
        .assignments()
        .iter()
        .map(|assignment| {
            let column = assignment.column();
            covered
                .contains(column)
                .then(|| (column.clone(), assignment.value_type()))
        })
        .collect();
    Arc::new(ScanFilter {
        filters,
        covered: covered.clone(),
        columns,
    })
}

struct ScanFilter {
    filters: ScanRuntimeFilters,
    covered: BTreeSet<Column>,
    columns: Vec<Option<(Column, Type)>>,
}

impl DynamicFilter<Column> for ScanFilter {
    fn columns_covered(&self) -> &BTreeSet<Column> {
        &self.covered
    }

    fn current_predicate(&self) -> TupleDomain<Column> {
        self.snapshot().into_current_predicate()
    }

    fn snapshot(&self) -> DynamicFilterSnapshot<Column> {
        let mut domains = BTreeMap::<Column, Domain>::new();
        let complete = self.filters.visit(|ordinal, query| {
            let Some((column, ty)) = self.columns.get(ordinal).ok_or(Error::ContractViolation)?
            else {
                return Ok(());
            };
            let domain = enclosing_domain(query, *ty)?;
            let combined = match domains.get(column) {
                None => domain,
                Some(existing) => existing
                    .intersect(&domain)
                    .map_err(|_| Error::ContractViolation)?,
            };
            domains.insert(column.clone(), combined);
            Ok(())
        });
        // A wider scan than the connector domain can encode can still
        // consult each individual membership index for constant columns.
        let current = if domains.values().any(Domain::is_none) {
            TupleDomain::none()
        } else {
            TupleDomain::with_column_domains(domains).unwrap_or_else(|_| TupleDomain::all())
        };
        DynamicFilterSnapshot::new(current, complete)
    }

    fn is_complete(&self) -> bool {
        self.filters.visit(|_, _| Ok(()))
    }

    fn is_awaitable(&self) -> bool {
        false
    }

    fn bounds_may_match(&self, column: &Column, bounds: &ColumnValueBounds) -> BoundsMatch {
        let mut result = BoundsMatch::Unknown;
        self.filters.visit(|ordinal, query| {
            if result != BoundsMatch::Impossible
                && let Some((target, ty)) =
                    self.columns.get(ordinal).ok_or(Error::ContractViolation)?
                && target == column
            {
                result = consult(query, *ty, bounds)?;
            }
            Ok(())
        });
        result
    }
}

// The enclosing range is necessary, never sufficient. A point inside it
// may still be absent from the index. Keep the original Join in both cases.
fn enclosing_domain(query: &dyn MembershipBatchQuery, ty: Type) -> Result<Domain, Error> {
    let nulls = query.matches_null()?;
    if !query.has_non_null_matches()? {
        return Ok(if nulls {
            Domain::only_null(ty)
        } else {
            Domain::none(ty)
        });
    }
    let (lower, upper) = query.enclosing_values()?;
    if lower.value_type() != ty || upper.value_type() != ty {
        return Err(Error::Unsupported);
    }
    let range = Range::try_new(ty, Bound::Inclusive(lower), Bound::Inclusive(upper))
        .map_err(|_| Error::ContractViolation)?;
    Ok(Domain::new(
        ValueSet::of_ranges(ty, vec![range]).map_err(|_| Error::ContractViolation)?,
        nulls,
    ))
}

fn scalar(value: &Value, ty: Type) -> Result<Scalar, Error> {
    if value.value_type() != ty {
        return Err(Error::Unsupported);
    }
    Ok(match value {
        Value::Boolean(v) => Scalar::Boolean(*v),
        Value::TinyInt(v) => Scalar::Int8(*v),
        Value::SmallInt(v) => Scalar::Int16(*v),
        Value::Integer(v) => Scalar::Int32(*v),
        Value::BigInt(v) => Scalar::Int64(*v),
        Value::Date(v) => Scalar::Date32(*v),
        Value::Varchar(v) => Scalar::Utf8(v.to_string()),
        _ => return Err(Error::Unsupported),
    })
}

fn consult(
    query: &dyn MembershipBatchQuery,
    ty: Type,
    bounds: &ColumnValueBounds,
) -> Result<BoundsMatch, Error> {
    if bounds.null_count != Some(0) && query.matches_null()? {
        return Ok(BoundsMatch::Possible);
    }
    if matches!((bounds.null_count,bounds.value_count), (Some(nulls),Some(rows)) if rows>0 && nulls==rows)
        || !query.has_non_null_matches()?
    {
        return Ok(BoundsMatch::Impossible);
    }
    let (Some(min), Some(max)) = (&bounds.min, &bounds.max) else {
        return Ok(BoundsMatch::Unknown);
    };
    if !bounds.bounds_are_exact {
        return Ok(BoundsMatch::Unknown);
    }
    let low = scalar(min, ty)?;
    let high = scalar(max, ty)?;
    if low
        .compare_same_type(&high)
        .is_none_or(|order| order.is_gt())
    {
        return Ok(BoundsMatch::Unknown);
    }
    Ok(if query.non_null_range_may_match(&low, &high)? {
        BoundsMatch::Possible
    } else {
        BoundsMatch::Impossible
    })
}
