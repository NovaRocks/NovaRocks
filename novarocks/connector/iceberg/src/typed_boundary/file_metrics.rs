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

//! Interpret pinned manifest facts without copying their variable-length
//! bounds. Only the dynamic-filter projection has to fit split value limits.

use std::collections::BTreeMap;

use novarocks_connector_types::{
    Bound, ConnectorError, ConnectorValueRef as Value, ConnectorValueType, Domain,
    MAX_CONNECTOR_VALUE_BYTES, Range, TupleDomain, ValueSet,
};

use super::DataFileManifestFacts;
use crate::iceberg::spec::{
    Datum, Literal, PartitionSpec, PrimitiveLiteral, PrimitiveType, Schema, Struct, Transform, Type,
};
use crate::read_model::IcebergReadFile;
use crate::typed_read::column_handle::{corrupt, invalid, parse_type};
use crate::typed_read::{ColumnIdentityCategory, IcebergColumnHandle, IcebergTableHandle};

#[cfg(test)]
pub(super) mod tests;

fn connector_value_type(primitive: &PrimitiveType) -> Option<ConnectorValueType> {
    Some(match primitive {
        PrimitiveType::Boolean => ConnectorValueType::Boolean,
        PrimitiveType::Int => ConnectorValueType::Integer,
        PrimitiveType::Long => ConnectorValueType::BigInt,
        PrimitiveType::Float => ConnectorValueType::Real,
        PrimitiveType::Double => ConnectorValueType::Double,
        PrimitiveType::Decimal { precision, scale }
            if *precision <= 38 && *scale <= *precision && *scale <= u32::from(i8::MAX as u8) =>
        {
            ConnectorValueType::Decimal {
                precision: u8::try_from(*precision).ok()?,
                scale: i8::try_from(*scale).ok()?,
            }
        }
        PrimitiveType::Date => ConnectorValueType::Date,
        PrimitiveType::Time => ConnectorValueType::TimeMicros,
        PrimitiveType::Timestamp => ConnectorValueType::TimestampMicros,
        PrimitiveType::Timestamptz => ConnectorValueType::TimestampTzMicros,
        PrimitiveType::TimestampNs => ConnectorValueType::TimestampNanos,
        PrimitiveType::TimestamptzNs => ConnectorValueType::TimestampTzNanos,
        PrimitiveType::String => ConnectorValueType::Varchar,
        PrimitiveType::Uuid => ConnectorValueType::Uuid,
        PrimitiveType::Fixed(length) if *length <= u64::from(u32::MAX) => {
            ConnectorValueType::Fixed {
                length: u32::try_from(*length).ok()?,
            }
        }
        PrimitiveType::Binary => ConnectorValueType::Varbinary,
        PrimitiveType::Decimal { .. } | PrimitiveType::Fixed(_) => {
            return None;
        }
    })
}

/// Bind by source ID once per scan. The handle name can differ after a rename.
pub(super) struct ColumnBinding<'scan> {
    pub(super) column: &'scan IcebergColumnHandle,
    pub(super) primitive: &'scan PrimitiveType,
    pub(super) value_type: ConnectorValueType,
}

impl<'scan> ColumnBinding<'scan> {
    pub(super) fn bind(
        schema: &'scan Schema,
        handle: &IcebergTableHandle,
        column: &'scan IcebergColumnHandle,
    ) -> Result<Option<Self>, ConnectorError> {
        let id = column.base_field_id();
        if !column.is_base_column()
            || column.base_column_identity().category() != ColumnIdentityCategory::Primitive
            || column.table_changes_role().is_some()
            || handle.nominal_declarations().contains_key(&id)
        {
            return Ok(None);
        }
        let Some(field) = schema.as_struct().field_by_id(id) else {
            return Ok(None);
        };
        let Type::Primitive(primitive) = field.field_type.as_ref() else {
            return Ok(None);
        };
        if column.scalar_integer_domain() != handle.scalar_integer_domains().get(&id).copied() {
            return Err(invalid(
                "Iceberg column declaration differs from its frozen relation",
            ));
        }
        if &parse_type(column.type_json(), "type_json")? != field.field_type.as_ref() {
            return Ok(None);
        }
        Ok(connector_value_type(primitive).map(|value_type| Self {
            column,
            primitive,
            value_type,
        }))
    }

    pub(super) fn facts<'file>(
        &self,
        file: &'file IcebergReadFile,
        spec: Option<&PartitionSpec>,
    ) -> Result<ColumnFacts<'file>, ConnectorError> {
        let id = self.column.base_field_id();
        let mut facts =
            ColumnFacts::from_manifest(id, self.primitive, file.record_count, &file.manifest)?;
        if file.record_count != Some(0) {
            let identity = identity_value(id, self.primitive, spec, file.partition_values.as_ref());
            facts.merge_identity(identity, &file.path, id)?;
        }
        Ok(facts)
    }

    #[cfg(test)]
    pub(super) fn bounds<'file>(
        &self,
        facts: &ColumnFacts<'file>,
    ) -> Result<Bounds<'file>, ConnectorError> {
        let convert = |value| {
            use novarocks_connector_types::ConnectorValue;
            let (Some(declaration), Value::Integer(int)) =
                (self.column.scalar_integer_domain(), value)
            else {
                return Ok(value);
            };
            match declaration.value(int)? {
                ConnectorValue::TinyInt(v) => Ok(Value::TinyInt(v)),
                ConnectorValue::SmallInt(v) => Ok(Value::SmallInt(v)),
                _ => Err(corrupt(
                    "Iceberg narrow integer produced an inconsistent bound",
                )),
            }
        };
        if let Some(point) = facts.point {
            let point = convert(point)?;
            return Ok((Some(point), Some(point)));
        }
        Ok((
            facts.lower.map(convert).transpose()?,
            facts.upper.map(convert).transpose()?,
        ))
    }
}

#[cfg(test)]
type Bounds<'a> = (Option<Value<'a>>, Option<Value<'a>>);

/// Only dynamic-filter columns are materialized in the split. Empty files
/// still undergo count checks but contribute no evidence for either branch.
pub(super) fn dynamic_domain(
    bindings: &[ColumnBinding<'_>],
    file: &IcebergReadFile,
    spec: Option<&PartitionSpec>,
) -> Result<TupleDomain<IcebergColumnHandle>, ConnectorError> {
    let mut domains = BTreeMap::new();
    for binding in bindings {
        let facts = binding.facts(file, spec)?;
        if file.record_count == Some(0) {
            continue;
        }
        let domain = facts.dynamic_projection(binding.value_type)?;
        let domain = match binding.column.scalar_integer_domain() {
            Some(declaration) => declaration.domain(&domain)?,
            None => domain,
        };
        if !domain.is_all() {
            domains.insert(binding.column.clone(), domain);
        }
    }
    TupleDomain::with_column_domains(domains)
}

#[derive(Debug)]
pub(super) struct ColumnFacts<'file> {
    pub(super) may_have_null: bool,
    pub(super) may_have_non_null: bool,
    lower: Option<Value<'file>>,
    upper: Option<Value<'file>>,
    // Keep independent metric bounds when the point itself is too long to encode.
    point: Option<Value<'file>>,
}

impl<'file> ColumnFacts<'file> {
    fn from_manifest(
        id: i32,
        primitive: &PrimitiveType,
        rows: Option<i64>,
        manifest: &'file DataFileManifestFacts,
    ) -> Result<Self, ConnectorError> {
        let values = manifest.value_counts.get(&id).copied();
        let nulls = manifest.null_value_counts.get(&id).copied();
        let nans = manifest.nan_value_counts.get(&id).copied();
        let rows = rows.map(u64::try_from).transpose().map_err(|_| {
            corrupt("iceberg data file record count is negative while decoding manifest metrics")
        })?;
        if let (Some(values), Some(rows)) = (values, rows)
            && values > rows
        {
            return Err(corrupt(format!(
                "iceberg manifest value count for field id {id} exceeds the data-file record count"
            )));
        }
        // Absent counts contribute nothing to the known minimum. They do
        // not prove the corresponding values absent.
        let minimum = nulls
            .unwrap_or_default()
            .checked_add(nans.unwrap_or_default());
        if minimum.is_none_or(|n| values.or(rows).is_some_and(|count| n > count)) {
            return Err(corrupt(format!(
                "iceberg manifest null or NaN count for field id {id} exceeds its value count"
            )));
        }
        let mut lower = manifest
            .lower_bounds
            .get(&id)
            .and_then(|d| bound(d, primitive));
        let mut upper = manifest
            .upper_bounds
            .get(&id)
            .and_then(|d| bound(d, primitive));
        if let (Some(lo), Some(hi)) = (lower, upper)
            && lo
                .try_compare_same_type(&hi)
                .is_some_and(|order| order.is_gt())
        {
            return Err(corrupt(format!(
                "iceberg manifest lower bound is above upper bound for field id {id}"
            )));
        }
        if rows == Some(0) {
            return Ok(Self {
                may_have_null: true,
                may_have_non_null: true,
                lower: None,
                upper: None,
                point: None,
            });
        }
        if nans.is_some_and(|n| n > 0)
            || (nans.is_none() && matches!(primitive, PrimitiveType::Float | PrimitiveType::Double))
        {
            (lower, upper) = (None, None);
        }
        if *primitive == PrimitiveType::Boolean {
            // Only false as an upper bound and true as a lower bound
            // restrict the possible values. Both imply singletons.
            let singleton = match (lower, upper) {
                (_, Some(Value::Boolean(false))) => Some(Value::Boolean(false)),
                (Some(Value::Boolean(true)), _) => Some(Value::Boolean(true)),
                _ => None,
            };
            (lower, upper) = (singleton, singleton);
        }
        Ok(Self {
            may_have_null: nulls != Some(0),
            may_have_non_null: !values.is_some_and(|n| n > 0 && nulls == Some(n)),
            lower,
            upper,
            point: None,
        })
    }

    fn merge_identity(
        &mut self,
        identity: Identity<'file>,
        path: &str,
        id: i32,
    ) -> Result<(), ConnectorError> {
        let contradiction = || {
            corrupt(format!(
                "iceberg data file {path} has contradictory metric and identity-partition facts for field id {id}"
            ))
        };
        match identity {
            Identity::Unknown => (),
            Identity::Null => {
                if !self.may_have_null {
                    return Err(contradiction());
                }
                self.may_have_non_null = false;
            }
            Identity::Point(point) => {
                if !self.may_have_non_null
                    || self.lower.is_some_and(|lo| {
                        lo.try_compare_same_type(&point)
                            .is_some_and(|order| order.is_gt())
                    })
                    || self.upper.is_some_and(|hi| {
                        hi.try_compare_same_type(&point)
                            .is_some_and(|order| order.is_lt())
                    })
                {
                    return Err(contradiction());
                }
                self.may_have_null = false;
                self.point = Some(point);
            }
        }
        Ok(())
    }

    fn dynamic_projection(&self, ty: ConnectorValueType) -> Result<Domain, ConnectorError> {
        if !self.may_have_non_null {
            return Ok(Domain::only_null(ty));
        }
        let fits = |v: &Value<'_>| v.payload_bytes() <= MAX_CONNECTOR_VALUE_BYTES;
        if let Some(point) = self.point.filter(fits) {
            return Domain::single_value(point.into_owned());
        }
        let project = |value: Option<Value<'_>>| {
            value
                .filter(fits)
                .map_or(Bound::Unbounded, |v| Bound::Inclusive(v.into_owned()))
        };
        let range =
            Range::try_new(ty, project(self.lower), project(self.upper)).map_err(|error| {
                corrupt(format!(
                    "iceberg manifest bounds cannot form a typed range: {error}"
                ))
            })?;
        Ok(Domain::new(
            ValueSet::of_ranges(ty, vec![range])?,
            self.may_have_null,
        ))
    }
}

enum Identity<'a> {
    Unknown,
    Null,
    Point(Value<'a>),
}

fn identity_value<'a>(
    id: i32,
    primitive: &PrimitiveType,
    spec: Option<&PartitionSpec>,
    partition: Option<&'a Struct>,
) -> Identity<'a> {
    let (Some(spec), Some(partition)) = (spec, partition) else {
        return Identity::Unknown;
    };
    let Some(index) = spec
        .fields()
        .iter()
        .position(|field| field.source_id == id && field.transform == Transform::Identity)
    else {
        return Identity::Unknown;
    };
    match partition.fields().get(index) {
        Some(None) => Identity::Null,
        Some(Some(Literal::Primitive(value))) => {
            literal(value, primitive).map_or(Identity::Unknown, Identity::Point)
        }
        _ => Identity::Unknown,
    }
}

/// Reject each incompatible side independently. A matching carrier width
/// says nothing about time units or whether an INT represents epoch days.
fn bound<'a>(datum: &'a Datum, target: &PrimitiveType) -> Option<Value<'a>> {
    use PrimitiveType::{Decimal, Double, Float, Int, Long};
    match (datum.data_type(), target) {
        (source, target) if source == target => (),
        (Int, Long) | (Float, Double) => (),
        (
            Decimal {
                precision: p,
                scale: s,
            },
            Decimal {
                precision: q,
                scale: t,
            },
        ) if s == t && p < q => (),
        _ => return None,
    }
    literal(datum.literal(), target)
}

fn literal<'a>(value: &'a PrimitiveLiteral, target: &PrimitiveType) -> Option<Value<'a>> {
    use PrimitiveLiteral as L;
    use PrimitiveType as P;
    Some(match (target, value) {
        (P::Boolean, L::Boolean(v)) => Value::Boolean(*v),
        (P::Int, L::Int(v)) => Value::Integer(*v),
        (P::Long, L::Long(v)) => Value::BigInt(*v),
        (P::Long, L::Int(v)) => Value::BigInt(i64::from(*v)),
        (P::Float, L::Float(v)) if !v.is_nan() => Value::Real(v.0),
        (P::Double, L::Double(v)) if !v.is_nan() => Value::Double(v.0),
        (P::Double, L::Float(v)) if !v.is_nan() => Value::Double(f64::from(v.0)),
        (P::Decimal { precision, scale }, L::Int128(v)) => Value::Decimal {
            unscaled: *v,
            precision: u8::try_from(*precision).ok()?,
            scale: i8::try_from(*scale).ok()?,
        },
        (P::Date, L::Int(v)) => Value::Date(*v),
        (P::Time, L::Long(v)) => Value::TimeMicros(*v),
        (P::Timestamp, L::Long(v)) => Value::TimestampMicros(*v),
        (P::Timestamptz, L::Long(v)) => Value::TimestampTzMicros(*v),
        (P::TimestampNs, L::Long(v)) => Value::TimestampNanos(*v),
        (P::TimestamptzNs, L::Long(v)) => Value::TimestampTzNanos(*v),
        (P::String, L::String(v)) => Value::Varchar(v),
        (P::Uuid, L::UInt128(v)) => Value::Uuid(v.to_be_bytes()),
        (P::Fixed(n), L::Binary(v)) if usize::try_from(*n).ok() == Some(v.len()) => Value::Fixed(v),
        (P::Binary, L::Binary(v)) => Value::Varbinary(v),
        _ => return None,
    })
}
