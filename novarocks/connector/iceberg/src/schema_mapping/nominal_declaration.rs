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

//! Explicit connector property declarations, frozen once into source field IDs.
//! This owner never reads Arrow annotations or derives a domain from bytes.

use crate::iceberg::spec::{PrimitiveType, Schema, TableMetadata, Type};
use crate::scalar_integer_domain::{ScalarIntegerDomain, ScalarIntegerDomains};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use std::collections::{BTreeMap, HashMap};

pub(crate) const PROPERTY: &str = "novarocks.nominal-types.v1";
const VERSIONED_PREFIX: &str = "novarocks.nominal-types.";
const MAX_FIELDS: usize = 16384;
const MAX_DECLARATION_BYTES: usize = 1 << 20;

fn corrupt(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

pub(crate) fn from_metadata(
    metadata: &TableMetadata,
) -> Result<ScalarIntegerDomains, ConnectorError> {
    from_metadata_checked(metadata, &|_| Ok(()))
}
pub(crate) fn from_metadata_checked<E: From<ConnectorError>>(
    metadata: &TableMetadata,
    check: &dyn Fn(crate::scalar_integer_domain::CheckPoint) -> Result<(), E>,
) -> Result<ScalarIntegerDomains, E> {
    use crate::scalar_integer_domain::CheckPoint as C;
    let entries = decode_properties(metadata.properties(), check)?;
    if entries.is_empty() {
        return Ok(ScalarIntegerDomains::new());
    }
    let mut active = BTreeMap::new();
    for (id, domain) in entries {
        check(C::HistoryDomain)?;
        if id > metadata.last_column_id() {
            return Err(corrupt(format!(
                "Iceberg nominal declaration field ID {id} exceeds last-column-id"
            ))
            .into());
        }
        let mut found = false;
        for schema in metadata.schemas_iter() {
            check(C::HistorySchema)?;
            // Check the real ID lookup, not a second name/ordinal walk.
            check(C::HistoryField)?;
            if let Some(field) = schema.field_by_id(id) {
                found = true;
                if !matches!(
                    field.field_type.as_ref(),
                    Type::Primitive(PrimitiveType::Int)
                ) {
                    return Err(corrupt(format!("Iceberg nominal declaration field ID {id} conflicts with retained storage type")).into());
                }
            }
        }
        // A removed historical field below the assigned-ID high water is
        // lawful. It has no active view and is pruned by the next encode.
        if found {
            active.insert(id, domain);
        }
    }
    for schema in metadata.schemas_iter() {
        crate::scalar_integer_domain::validate_schema_checked(schema, &active, check)?;
    }
    Ok(active)
}

/// CREATE and CTAS persist the domains of the target schema, not source IDs.
pub(crate) fn add_column_declarations(
    properties: &mut BTreeMap<String, String>,
    schema: &Schema,
    columns: &[novarocks_connector_types::ConnectorColumnDefinition],
) -> Result<(), ConnectorError> {
    let domains = from_columns(schema, columns).map_err(|error| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            error.message().to_string(),
        )
    })?;
    if !domains.is_empty() {
        properties.insert(PROPERTY.into(), encode(&domains)?);
    }
    Ok(())
}

/// Pair each top-level declaration with the actual assigned field ID.
fn from_columns(
    schema: &Schema,
    columns: &[novarocks_connector_types::ConnectorColumnDefinition],
) -> Result<ScalarIntegerDomains, ConnectorError> {
    use novarocks_connector_types::ConnectorDataType;
    if schema.as_struct().fields().len() != columns.len() {
        return Err(corrupt("Iceberg nominal definition field count differs"));
    }
    let mut domains = BTreeMap::new();
    for (field, column) in schema.as_struct().fields().iter().zip(columns) {
        if !field.name.eq_ignore_ascii_case(&column.name) {
            return Err(corrupt("Iceberg nominal definition field name differs"));
        }
        let domain = match column.data_type {
            ConnectorDataType::TinyInt => ScalarIntegerDomain::Int8,
            ConnectorDataType::SmallInt => ScalarIntegerDomain::Int16,
            _ => continue,
        };
        domains.insert(field.id, domain);
    }
    crate::scalar_integer_domain::validate_schema(schema, &domains)?;
    Ok(domains)
}

/// This versioned connector namespace cannot be set by property mutations.
pub(crate) fn reserved_property(key: &str) -> bool {
    key.starts_with(VERSIONED_PREFIX)
}

#[derive(serde::Serialize)]
struct Document {
    version: u32,
    fields: Vec<Entry>,
}
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    id: i32,
    domain: ScalarIntegerDomain,
}
pub(crate) fn decode_properties<E: From<ConnectorError>>(
    properties: &HashMap<String, String>,
    check: &dyn Fn(crate::scalar_integer_domain::CheckPoint) -> Result<(), E>,
) -> Result<ScalarIntegerDomains, E> {
    if properties
        .keys()
        .any(|key| reserved_property(key) && key != PROPERTY)
    {
        return Err(corrupt("Iceberg nominal declaration version is unsupported").into());
    }
    match properties.get(PROPERTY) {
        Some(raw) => decode_checked(raw, check),
        None => Ok(BTreeMap::new()),
    }
}
// Design: ADR-0346 (docs/adr/ADR-0346-retire-pre-release-inputs-at-their-owning-boundaries.md)
fn decode_checked<E: From<ConnectorError>>(
    raw: &str,
    check: &dyn Fn(crate::scalar_integer_domain::CheckPoint) -> Result<(), E>,
) -> Result<ScalarIntegerDomains, E> {
    use crate::scalar_integer_domain::CheckPoint as C;
    use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
    if raw.len() > MAX_DECLARATION_BYTES {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "Iceberg nominal declarations exceed the hard limit",
        )
        .into());
    }
    struct Fields<'a, E> {
        check: &'a dyn Fn(C) -> Result<(), E>,
        failure: &'a std::cell::RefCell<Option<E>>,
    }
    impl<'de, E: From<ConnectorError>> DeserializeSeed<'de> for Fields<'_, E> {
        type Value = ScalarIntegerDomains;
        fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
            d.deserialize_seq(self)
        }
    }
    impl<'de, E: From<ConnectorError>> Visitor<'de> for Fields<'_, E> {
        type Value = ScalarIntegerDomains;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded unique field-ID declaration array")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut input: A) -> Result<Self::Value, A::Error> {
            let mut fields = BTreeMap::new();
            loop {
                if let Err(original) = (self.check)(C::DecodeEntry) {
                    *self.failure.borrow_mut() = Some(original);
                    return Err(serde::de::Error::custom("declaration traversal stopped"));
                }
                let Some(entry) = input.next_element::<Entry>()? else {
                    break;
                };
                if fields.len() >= MAX_FIELDS {
                    *self.failure.borrow_mut() = Some(
                        ConnectorError::new(
                            ConnectorErrorKind::ResourceExhausted,
                            "Iceberg nominal declarations exceed the hard limit",
                        )
                        .into(),
                    );
                    return Err(serde::de::Error::custom("excessive field IDs"));
                }
                if let Err(original) = (self.check)(C::DeclarationId) {
                    *self.failure.borrow_mut() = Some(original);
                    return Err(serde::de::Error::custom("declaration traversal stopped"));
                }
                if entry.id <= 0 || fields.insert(entry.id, entry.domain).is_some() {
                    return Err(serde::de::Error::custom("duplicate or invalid field IDs"));
                }
            }
            Ok(fields)
        }
    }
    struct Root<'a, E> {
        check: &'a dyn Fn(C) -> Result<(), E>,
        failure: &'a std::cell::RefCell<Option<E>>,
    }
    impl<'de, E: From<ConnectorError>> Visitor<'de> for Root<'_, E> {
        type Value = ScalarIntegerDomains;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a versioned nominal declaration document")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut input: A) -> Result<Self::Value, A::Error> {
            let mut version = None;
            let mut fields = None;
            while let Some(key) = input.next_key::<String>()? {
                match key.as_str() {
                    "version" if version.is_none() => version = Some(input.next_value::<u32>()?),
                    "fields" if fields.is_none() => {
                        fields = Some(input.next_value_seed(Fields {
                            check: self.check,
                            failure: self.failure,
                        })?)
                    }
                    _ => {
                        return Err(serde::de::Error::custom(
                            "unknown or duplicate document field",
                        ));
                    }
                }
            }
            if version != Some(1) {
                return Err(serde::de::Error::custom("unsupported declaration version"));
            }
            fields.ok_or_else(|| serde::de::Error::custom("missing declaration fields"))
        }
    }
    // Preserve the caller's exact cancellation cause across serde's error type.
    let failure = std::cell::RefCell::new(None);
    let mut decoder = serde_json::Deserializer::from_str(raw);
    let decoded = serde::de::Deserializer::deserialize_map(
        &mut decoder,
        Root {
            check,
            failure: &failure,
        },
    );
    if let Some(original) = failure.into_inner() {
        return Err(original);
    }
    let fields =
        decoded.map_err(|_| corrupt("Iceberg nominal declarations have an invalid document"))?;
    decoder
        .end()
        .map_err(|_| corrupt("Iceberg nominal declarations have an invalid document"))?;
    Ok(fields)
}

pub(crate) fn encode(fields: &ScalarIntegerDomains) -> Result<String, ConnectorError> {
    if fields.len() > MAX_FIELDS {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "Iceberg nominal declarations exceed the hard limit",
        ));
    }
    if fields.keys().any(|id| *id <= 0) {
        return Err(corrupt(
            "Iceberg nominal source declarations have invalid field IDs",
        ));
    }
    let raw = serde_json::to_string(&Document {
        version: 1,
        fields: fields
            .iter()
            .map(|(&id, &domain)| Entry { id, domain })
            .collect(),
    })
    .map_err(|_| corrupt("Iceberg nominal declarations cannot be encoded"))?;
    if raw.len() > MAX_DECLARATION_BYTES {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "Iceberg nominal declarations exceed the hard limit",
        ));
    }
    Ok(raw)
}

#[cfg(test)]
mod tests;
