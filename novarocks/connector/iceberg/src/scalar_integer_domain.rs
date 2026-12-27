// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Connector-private declarations over Iceberg's scalar INT storage carrier.
//! The field-ID property survives rename/drop; it is not an Arrow type override.

use crate::iceberg::spec::{PrimitiveType, Schema, Type};
use arrow::array::{Array, ArrayRef, Int8Builder, Int16Builder, Int32Array};
use arrow::datatypes::{DataType, SchemaRef};
use novarocks_connector_types::{
    Bound, ConnectorValue, ConnectorValueType, Domain, Range, ValueSet,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
#[cfg(test)]
use std::collections::HashMap;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const MAX_FIELDS: usize = 16384;

#[derive(
    Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, serde::Serialize, serde::Deserialize,
)]
pub(crate) enum ScalarIntegerDomain {
    #[serde(rename = "tinyint")]
    Int8,
    #[serde(rename = "smallint")]
    Int16,
}

pub(crate) type ScalarIntegerDomains = BTreeMap<i32, ScalarIntegerDomain>;

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

impl ScalarIntegerDomain {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Int8 => "tinyint",
            Self::Int16 => "smallint",
        }
    }
    pub(crate) fn parse(value: &str) -> Result<Self, ConnectorError> {
        match value {
            "tinyint" => Ok(Self::Int8),
            "smallint" => Ok(Self::Int16),
            _ => Err(corrupt("invalid Iceberg scalar integer domain")),
        }
    }
    pub(crate) fn data_type(self) -> DataType {
        match self {
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
        }
    }
    pub(crate) fn value_type(self) -> ConnectorValueType {
        match self {
            Self::Int8 => ConnectorValueType::TinyInt,
            Self::Int16 => ConnectorValueType::SmallInt,
        }
    }
    pub(crate) fn value(self, value: i32) -> Result<ConnectorValue, ConnectorError> {
        match self {
            Self::Int8 => i8::try_from(value)
                .map(ConnectorValue::TinyInt)
                .map_err(|_| corrupt("Iceberg INT value exceeds declared TINYINT domain")),
            Self::Int16 => i16::try_from(value)
                .map(ConnectorValue::SmallInt)
                .map_err(|_| corrupt("Iceberg INT value exceeds declared SMALLINT domain")),
        }
    }
    /// Convert only a column with an independently frozen declaration. A safe
    /// Arrow cast would silently turn corrupt stored values into NULL.
    pub(crate) fn array(self, source: &ArrayRef) -> Result<ArrayRef, ConnectorError> {
        let input = source
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| corrupt("declared Iceberg scalar integer requires INT32 storage"))?;
        match self {
            Self::Int8 => {
                let mut output = Int8Builder::with_capacity(input.len());
                for value in input.iter() {
                    output.append_option(
                        value
                            .map(|value| {
                                i8::try_from(value).map_err(|_| {
                                    corrupt("Iceberg stored value exceeds declared TINYINT domain")
                                })
                            })
                            .transpose()?,
                    );
                }
                Ok(Arc::new(output.finish()))
            }
            Self::Int16 => {
                let mut output = Int16Builder::with_capacity(input.len());
                for value in input.iter() {
                    output.append_option(
                        value
                            .map(|value| {
                                i16::try_from(value).map_err(|_| {
                                    corrupt("Iceberg stored value exceeds declared SMALLINT domain")
                                })
                            })
                            .transpose()?,
                    );
                }
                Ok(Arc::new(output.finish()))
            }
        }
    }

    /// Metrics use the four-byte storage domain. Rebuild the exact logical
    /// domain before any typed intersection; never clamp supplied bounds.
    pub(crate) fn domain(self, source: &Domain) -> Result<Domain, ConnectorError> {
        if source.value_type() != ConnectorValueType::Integer {
            return Err(corrupt("Iceberg integer metric has a non-INT32 domain"));
        }
        let bound = |bound: &Bound| -> Result<Bound, ConnectorError> {
            let value = |value: &ConnectorValue| match value {
                ConnectorValue::Integer(value) => self.value(*value),
                _ => Err(corrupt("Iceberg integer metric has a non-INT32 bound")),
            };
            match bound {
                Bound::Unbounded => Ok(Bound::Unbounded),
                Bound::Inclusive(v) => Ok(Bound::Inclusive(value(v)?)),
                Bound::Exclusive(v) => Ok(Bound::Exclusive(value(v)?)),
            }
        };
        let ranges = source
            .values()
            .ranges()
            .iter()
            .map(|range| {
                Range::try_new(self.value_type(), bound(range.low())?, bound(range.high())?)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Domain::new(
            ValueSet::of_ranges(self.value_type(), ranges)?,
            source.null_allowed(),
        ))
    }
}

/// Borrowed progress checkpoints. No capacity, deadline, state or guard is minted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CheckPoint {
    DecodeEntry,
    DeclarationId,
    ValidationId,
    ValidationField,
    ValidationDefault,
    ValidationTopLevel,
    HistoryDomain,
    HistorySchema,
    HistoryField,
}

/// Project the top-level integer view from the sole durable document.
#[cfg(test)]
pub(crate) fn declarations(
    schema: &Schema,
    properties: &HashMap<String, String>,
) -> Result<ScalarIntegerDomains, ConnectorError> {
    declarations_checked(schema, properties, &|_| Ok(()))
}
#[cfg(test)]
pub(crate) fn declarations_checked<E: From<ConnectorError>>(
    schema: &Schema,
    properties: &HashMap<String, String>,
    check: &dyn Fn(CheckPoint) -> Result<(), E>,
) -> Result<ScalarIntegerDomains, E> {
    let domains = crate::schema_mapping::nominal_declaration::decode_properties(properties, check)?;
    validate_schema_checked(schema, &domains, check)?;
    Ok(domains)
}
pub(crate) use crate::schema_mapping::nominal_declaration::from_metadata as metadata_declarations;
#[cfg(test)]
use crate::schema_mapping::nominal_declaration::{
    encode, from_metadata_checked as metadata_declarations_checked,
};

pub(crate) fn validate_schema(
    schema: &Schema,
    domains: &ScalarIntegerDomains,
) -> Result<(), ConnectorError> {
    validate_schema_checked(schema, domains, &|_| Ok(()))
}

pub(crate) fn validate_schema_checked<E: From<ConnectorError>>(
    schema: &Schema,
    domains: &ScalarIntegerDomains,
    check: &dyn Fn(CheckPoint) -> Result<(), E>,
) -> Result<(), E> {
    if domains.len() > MAX_FIELDS {
        return Err(corrupt("invalid Iceberg scalar integer field-ID declaration").into());
    }
    for id in domains.keys() {
        check(CheckPoint::ValidationId)?;
        if *id <= 0 {
            return Err(corrupt("invalid Iceberg scalar integer field-ID declaration").into());
        }
    }
    let mut top_level = BTreeSet::new();
    for field in schema.as_struct().fields() {
        check(CheckPoint::ValidationField)?;
        let Some(domain) = domains.get(&field.id) else {
            continue;
        };
        if field.field_type.as_ref() != &Type::Primitive(PrimitiveType::Int) {
            return Err(corrupt(format!(
                "Iceberg scalar integer declaration field ID {} requires top-level INT storage",
                field.id
            ))
            .into());
        }
        for default in [field.initial_default.as_ref(), field.write_default.as_ref()]
            .into_iter()
            .flatten()
        {
            check(CheckPoint::ValidationDefault)?;
            match default {
                crate::iceberg::spec::Literal::Primitive(
                    crate::iceberg::spec::PrimitiveLiteral::Int(value),
                ) => {
                    domain.value(*value)?;
                }
                _ => {
                    return Err(corrupt(
                        "Iceberg declared scalar integer default is not an INT32 value",
                    )
                    .into());
                }
            }
        }
        top_level.insert(field.id);
    }
    // A retained schema may predate a field or follow its removal. Only
    // present IDs must have been seen in this schema's top-level walk.
    for id in domains.keys() {
        check(CheckPoint::ValidationId)?;
        if schema.field_by_id(*id).is_some() {
            check(CheckPoint::ValidationTopLevel)?;
            if !top_level.contains(id) {
                return Err(corrupt(format!(
                    "Iceberg scalar integer declaration field ID {id} is not top-level"
                ))
                .into());
            }
        }
    }
    Ok(())
}

/// The table history already established that every present ID is a top-level INT.
pub(crate) fn project_domains(
    schema: &Schema,
    domains: &ScalarIntegerDomains,
) -> ScalarIntegerDomains {
    domains
        .iter()
        .filter(|(id, _)| schema.field_by_id(**id).is_some())
        .map(|(id, domain)| (*id, *domain))
        .collect()
}

#[cfg(test)]
fn decode(raw: &str) -> Result<ScalarIntegerDomains, ConnectorError> {
    let schema = Schema::builder()
        .build()
        .map_err(|error| corrupt(error.to_string()))?;
    declarations(
        &schema,
        &HashMap::from([(
            crate::schema_mapping::nominal_declaration::PROPERTY.into(),
            raw.into(),
        )]),
    )
}
#[cfg(test)]
fn decode_checked<E: From<ConnectorError>>(
    raw: &str,
    check: &dyn Fn(CheckPoint) -> Result<(), E>,
) -> Result<ScalarIntegerDomains, E> {
    let schema = Schema::builder()
        .build()
        .map_err(|error| corrupt(error.to_string()))?;
    declarations_checked(
        &schema,
        &HashMap::from([(
            crate::schema_mapping::nominal_declaration::PROPERTY.into(),
            raw.into(),
        )]),
        check,
    )
}

pub(crate) fn metadata_sql_schema(
    metadata: &crate::iceberg::spec::TableMetadata,
    schema: &Schema,
) -> Result<SchemaRef, ConnectorError> {
    sql_schema_from_document(schema, &metadata_declarations(metadata)?)
}
pub(crate) fn sql_schema_from_document(
    schema: &Schema,
    domains: &ScalarIntegerDomains,
) -> Result<SchemaRef, ConnectorError> {
    apply_schema(
        crate::schema_mapping::sql_read_schema_from_iceberg(schema).map_err(corrupt)?,
        schema,
        domains,
    )
}
#[cfg(test)]
pub(crate) fn sql_schema(
    schema: &Schema,
    properties: &HashMap<String, String>,
) -> Result<SchemaRef, ConnectorError> {
    sql_schema_from_document(schema, &declarations(schema, properties)?)
}

fn apply_schema(
    arrow: SchemaRef,
    schema: &Schema,
    domains: &ScalarIntegerDomains,
) -> Result<SchemaRef, ConnectorError> {
    if domains.is_empty() {
        return Ok(arrow);
    }
    let fields = arrow
        .fields()
        .iter()
        .zip(schema.as_struct().fields())
        .map(|(field, storage)| {
            Arc::new(match domains.get(&storage.id) {
                Some(domain)
                    if storage.field_type.as_ref() == &Type::Primitive(PrimitiveType::Int) =>
                {
                    field.as_ref().clone().with_data_type(domain.data_type())
                }
                Some(_) => field.as_ref().clone(),
                None => field.as_ref().clone(),
            })
        })
        .collect::<Vec<_>>();
    if fields.len() != arrow.fields().len() || fields.len() != schema.as_struct().fields().len() {
        return Err(corrupt("Iceberg scalar integer schema arity differs"));
    }
    Ok(Arc::new(arrow::datatypes::Schema::new_with_metadata(
        fields,
        arrow.metadata().clone(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::spec::NestedField;
    use crate::schema_mapping::nominal_declaration::PROPERTY;
    use arrow::array::{Int8Array, Int16Array};

    fn schema(fields: &[(i32, &str)]) -> Schema {
        Schema::builder()
            .with_fields(
                fields
                    .iter()
                    .map(|(id, name)| {
                        Arc::new(NestedField::optional(
                            *id,
                            *name,
                            Type::Primitive(PrimitiveType::Int),
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .build()
            .unwrap()
    }

    #[test]
    fn scalar_integer_unified_declarations_freeze_exact_sql_domains() {
        let storage = schema(&[(7, "t"), (8, "s"), (9, "plain")]);
        let properties = HashMap::from([(
            PROPERTY.to_string(),
            r#"{"version":1,"fields":[{"id":7,"domain":"tinyint"},{"id":8,"domain":"smallint"}]}"#
                .to_string(),
        )]);
        let read = sql_schema(&storage, &properties).unwrap();
        assert_eq!(
            read.fields()
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
            vec![DataType::Int8, DataType::Int16, DataType::Int32]
        );
        assert!(read.fields().iter().all(|field| field.is_nullable()));
        let external = sql_schema(&storage, &HashMap::new()).unwrap();
        assert!(
            external
                .fields()
                .iter()
                .all(|field| field.data_type() == &DataType::Int32)
        );
        let domains = declarations(&storage, &properties).unwrap();
        assert_eq!(
            encode(&domains).unwrap(),
            r#"{"version":1,"fields":[{"id":7,"domain":"tinyint"},{"id":8,"domain":"smallint"}]}"#
        );
    }

    #[test]
    fn scalar_integer_stable_ids_preserve_rename_and_dropped_historical_field() {
        let historical = schema(&[(7, "old"), (8, "retained")]);
        let current = schema(&[(7, "renamed"), (9, "old")]);
        let properties = HashMap::from([(
            PROPERTY.to_string(),
            r#"{"version":1,"fields":[{"id":7,"domain":"tinyint"},{"id":8,"domain":"smallint"}]}"#
                .to_string(),
        )]);
        let domains = declarations(&current, &properties).unwrap();
        let current_read = apply_schema(
            crate::schema_mapping::sql_read_schema_from_iceberg(&current).unwrap(),
            &current,
            &domains,
        )
        .unwrap();
        assert_eq!(current_read.field(0).data_type(), &DataType::Int8);
        assert_eq!(
            current_read.field(1).data_type(),
            &DataType::Int32,
            "name reuse does not inherit dropped field identity"
        );
        let old_read = apply_schema(
            crate::schema_mapping::sql_read_schema_from_iceberg(&historical).unwrap(),
            &historical,
            &domains,
        )
        .unwrap();
        assert_eq!(old_read.field(0).data_type(), &DataType::Int8);
        assert_eq!(old_read.field(1).data_type(), &DataType::Int16);
    }

    #[test]
    fn scalar_integer_corrupt_declarations_are_not_type_overrides() {
        let storage = schema(&[(1, "t")]);
        for raw in [
            r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"},{"id":1,"domain":"smallint"}]}"#,
            r#"{"version":1,"fields":[{"id":-1,"domain":"tinyint"}]}"#,
            r#"{"version":1,"fields":[{"id":1,"domain":"int32"}]}"#,
            r#"{"1":"tinyint"} {}"#,
        ] {
            assert_eq!(
                declarations(
                    &storage,
                    &HashMap::from([(PROPERTY.to_string(), raw.to_string())])
                )
                .unwrap_err()
                .kind(),
                ConnectorErrorKind::CorruptData
            );
        }
        let wrong = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "t",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
            wrong,
            crate::iceberg::spec::PartitionSpec::unpartition_spec(),
            crate::iceberg::spec::SortOrder::unsorted_order(),
            "memory://unproven-long".to_string(),
            crate::iceberg::spec::FormatVersion::V3,
            HashMap::from([(
                PROPERTY.to_string(),
                r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"}]}"#.to_string(),
            )]),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        assert!(
            metadata_declarations(&metadata).is_err(),
            "a LONG-only field has no narrow INT history"
        );
    }

    #[test]
    fn scalar_integer_checked_arrays_preserve_slices_and_reject_stored_overflow() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(999),
            Some(-128),
            None,
            Some(127),
            Some(999),
        ]));
        let slice = input.slice(1, 3);
        let result = ScalarIntegerDomain::Int8.array(&slice).unwrap();
        assert_eq!(result.data_type(), &DataType::Int8);
        assert_eq!(
            result
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(-128), None, Some(127)]
        );
        for (domain, invalid) in [
            (ScalarIntegerDomain::Int8, 128),
            (ScalarIntegerDomain::Int8, -129),
            (ScalarIntegerDomain::Int16, 32768),
            (ScalarIntegerDomain::Int16, -32769),
        ] {
            let input: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(invalid)]));
            assert_eq!(
                domain.array(&input).unwrap_err().kind(),
                ConnectorErrorKind::CorruptData,
                "stored overflow must not become NULL"
            );
        }
        let small: ArrayRef = Arc::new(Int32Array::from(vec![Some(-32768), None, Some(32767)]));
        assert_eq!(
            ScalarIntegerDomain::Int16
                .array(&small)
                .unwrap()
                .as_any()
                .downcast_ref::<Int16Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(-32768), None, Some(32767)]
        );
    }

    #[test]
    fn scalar_integer_metric_domains_have_exact_tags_and_never_clamp() {
        let storage = Domain::new(
            ValueSet::of_ranges(
                ConnectorValueType::Integer,
                vec![
                    Range::try_new(
                        ConnectorValueType::Integer,
                        Bound::Inclusive(ConnectorValue::Integer(-128)),
                        Bound::Inclusive(ConnectorValue::Integer(127)),
                    )
                    .unwrap(),
                ],
            )
            .unwrap(),
            true,
        );
        let logical = ScalarIntegerDomain::Int8.domain(&storage).unwrap();
        assert_eq!(logical.value_type(), ConnectorValueType::TinyInt);
        assert!(logical.null_allowed());
        assert!(
            logical
                .overlaps(&Domain::single_value(ConnectorValue::TinyInt(127)).unwrap())
                .unwrap()
        );
        assert!(
            ScalarIntegerDomain::Int8
                .domain(&Domain::single_value(ConnectorValue::Integer(128)).unwrap())
                .is_err()
        );
        assert_eq!(
            ScalarIntegerDomain::Int16
                .domain(&Domain::only_null(ConnectorValueType::Integer))
                .unwrap(),
            Domain::only_null(ConnectorValueType::SmallInt)
        );
    }
    #[test]
    fn scalar_integer_persisted_defaults_are_validated_before_any_row_is_read() {
        use crate::iceberg::spec::{Literal, PrimitiveLiteral};
        let field = NestedField::optional(1, "tiny", Type::Primitive(PrimitiveType::Int))
            .with_initial_default(Literal::Primitive(PrimitiveLiteral::Int(128)));
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(field)])
            .build()
            .unwrap();
        let error = declarations(
            &schema,
            &HashMap::from([(
                PROPERTY.to_string(),
                r#"{"version":1,"fields":[{"id":1,"domain":"tinyint"}]}"#.to_string(),
            )]),
        )
        .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    }
}

#[cfg(test)]
#[path = "scalar_integer_domain/checked_tests.rs"]
mod checked_tests;
