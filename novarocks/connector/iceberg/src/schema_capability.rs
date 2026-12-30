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

//! The SDK manifest decoder reparses its embedded schema with Serde's
//! default recursion limit. Admission must agree with that exact reader so
//! a newly published schema remains readable without a private SDK patch.

// Design: ADR-0214 (docs/adr/ADR-0214-iceberg-schema-depth-by-decoder-owner.md)
use crate::iceberg::spec::Schema;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

/// serde_json starts with 128 remaining levels and rejects the container
/// that consumes the last level. This is an SDK implementation boundary,
/// independent of NovaRocks' logical type depth.
const SDK_SCHEMA_CONTAINER_DEPTH: usize = 127;

pub(crate) const UNSUPPORTED_SCHEMA: &str = "Iceberg schema JSON exceeds 127 container levels: iceberg-rust 0.11 manifest decoding uses serde_json's default recursion limit. Support can resume after rebasing to an official iceberg-rust release with a public manifest decoder accepting bytes and table metadata without requiring schema-id.";

fn check_schema_document(bytes: &[u8]) -> Result<(), crate::rest_protocol::json::ScanError> {
    crate::rest_protocol::json::validate_document_with_depth(bytes, SDK_SCHEMA_CONTAINER_DEPTH)
}

/// Preserve malformed descriptors separately from unsupported read shapes.
pub(crate) fn bind_external_equality_group(
    ids: &[i32],
    schema: &Schema,
    history: Option<&crate::iceberg::spec::TableMetadata>,
) -> Result<crate::delete_semantics::EqualityFieldGroup, ConnectorError> {
    use crate::delete_semantics::{DeleteSemanticsErrorKind, EqualityFieldGroup};
    EqualityFieldGroup::external(ids, schema, history).map_err(|error| {
        let kind = if error.kind == DeleteSemanticsErrorKind::UnsupportedEqualityKey {
            ConnectorErrorKind::Unsupported
        } else {
            ConnectorErrorKind::CorruptData
        };
        ConnectorError::new(kind, error.message).with_public_failure_detail()
    })
}

/// The SDK re-encodes every retained schema when it serializes table metadata.
pub(crate) fn check_metadata_defaults(
    metadata: &crate::iceberg::spec::TableMetadata,
) -> Result<(), ConnectorError> {
    metadata
        .schemas_iter()
        .try_for_each(|schema| check_defaults(schema))
}

/// Check nested field declarations and the literals of composite defaults before
/// the first SDK JSON conversion, which cannot encode negative zoned fractions.
pub(crate) fn check_defaults(schema: &Schema) -> Result<(), ConnectorError> {
    use crate::iceberg::spec::{Literal, NestedField, PrimitiveLiteral, PrimitiveType, Type};

    fn check_value(ty: &Type, value: &Literal, path: &str) -> Option<String> {
        match (ty, value) {
            (
                Type::Primitive(p @ (PrimitiveType::Timestamptz | PrimitiveType::TimestamptzNs)),
                Literal::Primitive(PrimitiveLiteral::Long(v)),
            ) if crate::default_value::unsupported_zoned_default(
                *v,
                *p == PrimitiveType::Timestamptz,
            ) =>
            {
                Some(path.to_owned())
            }
            (Type::Struct(s), Literal::Struct(record)) => record
                .iter()
                .zip(s.fields())
                .find_map(|(v, f)| check_value(&f.field_type, v?, &format!("{path}.{}", f.name))),
            (Type::List(l), Literal::List(items)) => items.iter().flatten().find_map(|v| {
                check_value(&l.element_field.field_type, v, &format!("{path}.element"))
            }),
            (Type::Map(m), Literal::Map(entries)) => {
                entries.clone().into_iter().find_map(|(k, v)| {
                    check_value(&m.key_field.field_type, &k, &format!("{path}.key")).or_else(|| {
                        check_value(
                            &m.value_field.field_type,
                            v.as_ref()?,
                            &format!("{path}.value"),
                        )
                    })
                })
            }
            _ => None,
        }
    }

    fn visit(schema_id: i32, field: &NestedField, path: &str) -> Result<(), ConnectorError> {
        for (name, default) in [
            ("initial-default", &field.initial_default),
            ("write-default", &field.write_default),
        ] {
            if let Some(value) = default
                && let Some(leaf) = check_value(&field.field_type, value, path)
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    format!(
                        "Iceberg schema {schema_id} field {leaf} {name} contains a pre-epoch fractional TIMESTAMP WITH TIME ZONE unsupported by the catalog codec"
                    ),
                ));
            }
        }
        let child = |f: &NestedField| visit(schema_id, f, &format!("{path}.{}", f.name));
        match field.field_type.as_ref() {
            Type::Struct(s) => s.fields().iter().try_for_each(|f| child(f)),
            Type::List(l) => child(&l.element_field),
            Type::Map(m) => {
                child(&m.key_field)?;
                child(&m.value_field)
            }
            _ => Ok(()),
        }
    }
    schema
        .as_struct()
        .fields()
        .iter()
        .try_for_each(|field| visit(schema.schema_id(), field, &field.name))
}

pub(crate) fn admit_schema(schema: &Schema) -> Result<(), ConnectorError> {
    check_defaults(schema)?;
    let bytes = serde_json::to_vec(schema).map_err(|error| {
        ConnectorError::new(
            ConnectorErrorKind::Internal,
            format!("serialize Iceberg schema for manifest admission: {error}"),
        )
    })?;
    check_schema_document(&bytes).map_err(|error| match error {
        crate::rest_protocol::json::ScanError::NestingTooDeep { .. } => {
            ConnectorError::new(ConnectorErrorKind::Unsupported, UNSUPPORTED_SCHEMA)
        }
        _ => ConnectorError::new(
            ConnectorErrorKind::Internal,
            format!("validate serialized Iceberg schema: {error}"),
        ),
    })
}

/// Inspect only the standard Avro container header. Entries, statistics and
/// partition semantics remain entirely with the original SDK decoder.
pub(crate) fn preflight_manifest(bytes: &[u8]) -> crate::iceberg::Result<()> {
    let reader = apache_avro::Reader::new(bytes).map_err(|error| {
        crate::iceberg::Error::new(
            crate::iceberg::ErrorKind::DataInvalid,
            "read Iceberg manifest container header",
        )
        .with_source(error)
    })?;
    if let Some(schema) = reader.user_metadata().get("schema") {
        check_schema_document(schema).map_err(|error| {
            let (kind, message) = match error {
                crate::rest_protocol::json::ScanError::NestingTooDeep { .. } => (
                    crate::iceberg::ErrorKind::FeatureUnsupported,
                    UNSUPPORTED_SCHEMA,
                ),
                _ => (
                    crate::iceberg::ErrorKind::DataInvalid,
                    "invalid schema JSON in Iceberg manifest header",
                ),
            };
            crate::iceberg::Error::new(kind, message).with_source(error)
        })?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "schema_capability/tests.rs"]
mod tests;
