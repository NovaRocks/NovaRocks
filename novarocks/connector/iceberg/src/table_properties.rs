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

//! Finite Iceberg DDL declarations and user extra-property validation.
//!
//! Declarations do not grant a setter or publication capability. Dedicated
//! format-version, partition-spec and location changes retain their owners.

mod create;
pub(crate) use create::{
    PreparedCreateTableProperties, prepare_create_table_properties, prepare_mv_staged_storage,
    typed_format_version,
};

mod display;
pub(crate) mod layout;
mod projection;
pub(crate) use display::{
    mv_storage_definition_properties, partitioning as current_partitioning_property,
    table_definition_properties,
};
pub use projection::project_partial_raw_table_property;

/// ALTER TABLE resolves these three optional catalog defaults as required
/// values. Managed storage projections can still express an actual removal.
pub(crate) fn validate_commit_property_reset(
    name: &str,
    change: &novarocks_connector_types::DdlPropertyChange,
) -> Result<(), ConnectorError> {
    if matches!(
        change,
        novarocks_connector_types::DdlPropertyChange::Reset(DdlPropertyValue::Null)
    ) && matches!(
        name,
        "max_commit_retry" | "max_previous_versions" | "delete_after_commit_enabled"
    ) {
        return Err(
            novarocks_connector_types::InvalidTableProperty::from_property_error(invalid(format!(
                "Iceberg {name} requires a catalog default"
            ))),
        );
    }
    Ok(())
}
pub(crate) use projection::project_raw_table_property_set;

mod partitioning_evolution;
pub(crate) use partitioning_evolution::prepare_full_partitioning_change;

mod partitioning_binding;
pub(crate) use partitioning_binding::{
    bind_create_table_partitioning, bind_mv_create_table_partitioning,
};

mod partitioning;
pub(crate) use partitioning::parse_optional_partitioning_element;
pub use partitioning::{parse_table_partitioning_element, parse_table_partitioning_property};

mod data_size;
pub(crate) use data_size::parse_airlift_data_size;
pub use data_size::{
    DataSizeFailureReason, DataSizeParseFailure, DataSizeProperty, DataSizePropertyFailure,
    DataSizeRangeFailure, NormalizedDataSize, normalize_data_size_property,
};

use crate::catalog_control::catalog_mutation::{
    default_create_format_version, reject_variant_shredding_properties,
    reject_variant_shredding_property, reserved_property,
};
use crate::iceberg::spec::{FormatVersion, TableProperties};
use novarocks_connector_types::ConnectorPropertyChange;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, DdlPropertyDeclaration, DdlPropertyDeclarationError,
    DdlPropertyType, DdlPropertyValue,
};
use std::{collections::HashSet, sync::Arc};

/// Recognized Trino names whose corresponding writer/storage policy is absent.
/// Their raw keys remain ordinary storage keys unless an original guard rejects
/// that key independently. A declaration is not synthesized for these names.
pub const UNSUPPORTED_TABLE_PROPERTY_NAMES: &[&str] =
    &["orc_bloom_filter_columns", "orc_bloom_filter_fpp"];

/// Optional SQL defaults belong to the catalog generation. An omitted
/// property has no persistent key unless that generation supplies a value.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TableDefaults {
    retries: Option<i32>,
    previous: Option<i32>,
    delete: Option<bool>,
    object_layout: bool,
}

impl TableDefaults {
    pub(crate) fn parse<'a>(
        input: impl Fn(&'static str) -> Option<&'a str>,
    ) -> Result<Self, &'static str> {
        let integer = |key, minimum| {
            input(key)
                .map(|text| {
                    text.parse::<i32>()
                        .ok()
                        .filter(|value| *value >= minimum)
                        .ok_or(key)
                })
                .transpose()
        };
        let delete = "iceberg.delete-after-commit-enabled";
        let layout = "iceberg.object-store-layout.enabled";
        Ok(Self {
            retries: integer("iceberg.max-commit-retry", 0)?,
            object_layout: input(layout)
                .map(|s| novarocks_config_value::parse_boolean(s).map_err(|_| layout))
                .transpose()?
                .unwrap_or(false),
            previous: integer("iceberg.max-previous-versions", 1)?,
            delete: input(delete)
                .map(|text| novarocks_config_value::parse_boolean(text).map_err(|_| delete))
                .transpose()?,
        })
    }

    pub(crate) fn declarations(
        self,
    ) -> Result<Vec<DdlPropertyDeclaration>, DdlPropertyDeclarationError> {
        use DdlPropertyType as T;
        use DdlPropertyValue as V;
        let mut declarations =
            table_property_declarations_for_version(default_create_format_version(), self)?;
        for (name, ty, value) in [
            ("sorted_by", T::ArrayVarchar, V::ArrayVarchar(Vec::new())),
            ("compression_codec", T::Varchar, V::Null),
            (
                "parquet_bloom_filter_columns",
                T::ArrayVarchar,
                V::ArrayVarchar(Vec::new()),
            ),
            (
                "object_store_layout_enabled",
                T::Boolean,
                V::Boolean(self.object_layout),
            ),
        ] {
            declarations.push(DdlPropertyDeclaration::new(name, ty, value, false)?);
        }
        Ok(declarations)
    }
}

pub fn table_property_declarations()
-> Result<Vec<DdlPropertyDeclaration>, DdlPropertyDeclarationError> {
    TableDefaults::default().declarations()
}

pub(crate) fn check_table_property_name(canonical_name: &str) -> Result<(), ConnectorError> {
    if is_recognized_unsupported_table_property(canonical_name) {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!("Iceberg table property '{canonical_name}' is not supported"),
        ));
    }
    Ok(())
}

/// Document-managed materialized-view storage starts with v3 row lineage.
pub(crate) fn mv_storage_property_declarations(
    defaults: TableDefaults,
) -> Result<Vec<DdlPropertyDeclaration>, DdlPropertyDeclarationError> {
    let mut declarations = table_property_declarations_for_version(FormatVersion::V3, defaults)?;
    declarations.push(DdlPropertyDeclaration::new(
        "sorted_by",
        DdlPropertyType::ArrayVarchar,
        DdlPropertyValue::Null,
        false,
    )?);
    Ok(declarations)
}

fn table_property_declarations_for_version(
    version: FormatVersion,
    defaults: TableDefaults,
) -> Result<Vec<DdlPropertyDeclaration>, DdlPropertyDeclarationError> {
    use DdlPropertyType as T;
    use DdlPropertyValue as V;
    let format_version = match version {
        FormatVersion::V1 => 1,
        FormatVersion::V2 => 2,
        FormatVersion::V3 => 3,
    };
    [
        ("format", T::Varchar, V::Varchar("PARQUET".into()), false),
        (
            "format_version",
            T::Integer,
            V::Integer(format_version),
            false,
        ),
        (
            "partitioning",
            T::ArrayVarchar,
            V::ArrayVarchar(vec![]),
            false,
        ),
        ("location", T::Varchar, V::Null, false),
        (
            "max_commit_retry",
            T::Integer,
            defaults.retries.map_or(V::Null, V::Integer),
            false,
        ),
        (
            "max_previous_versions",
            T::Integer,
            defaults.previous.map_or(V::Null, V::Integer),
            false,
        ),
        (
            "delete_after_commit_enabled",
            T::Boolean,
            defaults.delete.map_or(V::Null, V::Boolean),
            false,
        ),
        ("parquet_writer_row_group_size", T::Varchar, V::Null, false),
        ("target_max_file_size", T::Varchar, V::Null, false),
        ("gc_enabled", T::Boolean, V::Null, false),
        ("data_location", T::Varchar, V::Null, false),
        ("maintenance_enabled", T::Boolean, V::Null, false),
        ("extra_properties", T::MapVarcharVarchar, V::Null, true),
    ]
    .into_iter()
    .map(|(name, kind, default, hidden)| DdlPropertyDeclaration::new(name, kind, default, hidden))
    .collect()
}

/// This is the property scope's canonical name, not a quoted SQL identifier.
pub fn is_recognized_unsupported_table_property(canonical_name: &str) -> bool {
    UNSUPPORTED_TABLE_PROPERTY_NAMES.contains(&canonical_name)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExtraPropertyWrite {
    Create,
    Alter,
    CreateMaterializedView,
    AlterMaterializedView,
}

impl ExtraPropertyWrite {
    fn creates(self) -> bool {
        matches!(self, Self::Create | Self::CreateMaterializedView)
    }

    fn materialized_view(self) -> bool {
        matches!(
            self,
            Self::CreateMaterializedView | Self::AlterMaterializedView
        )
    }
}

/// Project only a checked D30 value. SQL expression evaluation, NULL-key
/// rejection and scope errors remain with Query Application. Ordered values
/// reach this owner before any map collection can overwrite a duplicate key.
pub fn extra_property_sets(
    value: &DdlPropertyValue,
    operation: ExtraPropertyWrite,
) -> Result<Vec<ConnectorPropertyChange>, ConnectorError> {
    let DdlPropertyValue::MapVarcharVarchar(entries) = value else {
        return Err(invalid("extra_properties requires map(varchar, varchar)"));
    };
    // The reference property decoder rejects NULL values before normalizing
    // keys. Do not silently remove a nullable entry or replace it with text.
    if let Some((key, _)) = entries.iter().find(|(_, value)| value.is_none()) {
        return Err(invalid(format!(
            "extra property value cannot be NULL: {key}"
        )));
    }
    let mut seen = HashSet::new();
    let mut pairs: Vec<(Arc<str>, Arc<str>)> = Vec::with_capacity(entries.len());
    for (key, value) in entries {
        let key = normalized_extra_property_key(key);
        if !seen.insert(key.clone()) {
            return Err(duplicate_extra_property(&key));
        }
        let value = value
            .as_ref()
            .ok_or_else(|| invalid("extra property value is NULL"))?;
        pairs.push((key.into(), value.as_str().into()));
    }
    if operation.creates() {
        // Preserve the original create author's whole-input variant prepass.
        reject_variant_shredding_properties(&pairs)?;
    }
    reject_illegal_writes(&pairs, operation)?;
    let mut changes = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        reject_variant_shredding_property(&key)?;
        check_raw_setting(&key, &value)?;
        changes.push(ConnectorPropertyChange::Set { key, value });
    }
    Ok(changes)
}

/// Report every key that this statement cannot write in one refusal. A single
/// key keeps the reason of the guard that owns it.
fn reject_illegal_writes(
    pairs: &[(Arc<str>, Arc<str>)],
    operation: ExtraPropertyWrite,
) -> Result<(), ConnectorError> {
    let declarations = table_property_declarations()
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::Internal, error.to_string()))?;
    let mut illegal = Vec::new();
    let mut guarded = None;
    for (key, _) in pairs {
        let key: &str = key;
        if let Err(error) = reject_extra_property_key(key, operation) {
            illegal.push(key);
            guarded.get_or_insert(error);
        } else if declarations.iter().any(|entry| entry.name() == key)
            || is_recognized_unsupported_table_property(key)
            || protected_raw_key(key)
            || (key == layout::CODEC && operation.creates())
            || (raw_setting(key) && operation.materialized_view())
        {
            illegal.push(key);
        }
    }
    match (illegal.as_slice(), guarded) {
        ([], _) => Ok(()),
        ([_], Some(error)) => Err(error),
        _ => Err(invalid(format!(
            "Illegal keys in extra_properties: [{}]",
            illegal.join(", ")
        ))),
    }
}

/// `comment` has its own statement. The other keys describe the table itself
/// or select a feature that no reader or writer here implements.
fn protected_raw_key(key: &str) -> bool {
    TableProperties::RESERVED_PROPERTIES.contains(&key)
        || matches!(
            key,
            "comment"
                | "encryption.key-id"
                | "write.orc.bloom.filter.columns"
                | "write.orc.bloom.filter.fpp"
        )
}

/// Refuse the three values that would make every later commit or write fail,
/// including the one that would set the property back.
fn check_raw_setting(key: &str, value: &str) -> Result<(), ConnectorError> {
    let valid = match key {
        TableProperties::PROPERTY_COMMIT_NUM_RETRIES => {
            crate::commit::attempt::parse_retry_count_property_value(value)
                .is_ok_and(|retries| i32::try_from(retries).is_ok())
        }
        TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX => value.parse::<i32>().is_ok(),
        layout::CODEC => value.is_empty() || layout::file_compression(value).is_some(),
        _ => true,
    };
    if valid {
        Ok(())
    } else {
        Err(invalid(format!("Invalid value for {key}: {value}")))
    }
}

/// The unset-extra-properties operation supplies these actual keys.
/// This is not a blanket reset inferred from extra_properties=DEFAULT. Missing
/// key checks and exact table-state requirements stay with property_updates.
pub fn extra_property_unsets(
    keys: &[String],
    if_exists: bool,
) -> Result<Vec<ConnectorPropertyChange>, ConnectorError> {
    let mut seen = HashSet::new();
    let mut changes = Vec::with_capacity(keys.len());
    for key in keys {
        let key = normalized_extra_property_key(key);
        if !seen.insert(key.clone()) {
            return Err(duplicate_extra_property(&key));
        }
        // The original mutation author permits removing an already stored
        // variant key; only Set calls the variant capability guard.
        reject_extra_property_key(&key, ExtraPropertyWrite::Alter)?;
        changes.push(ConnectorPropertyChange::Unset {
            key: key.into(),
            if_exists,
        });
    }
    Ok(changes)
}

fn normalized_extra_property_key(key: &str) -> String {
    key.to_lowercase()
}
fn duplicate_extra_property(key: &str) -> ConnectorError {
    invalid(format!("duplicate normalized extra property: {key}"))
}

fn reject_extra_property_key(
    key: &str,
    operation: ExtraPropertyWrite,
) -> Result<(), ConnectorError> {
    crate::document_storage::keyed::write::reject_reserved_property(key)?;
    if crate::schema_mapping::nominal_declaration::reserved_property(key) {
        return Err(invalid(if operation.creates() {
            "Iceberg nominal declarations come from column definitions"
        } else {
            "Iceberg nominal declarations are owned by schema mutations"
        }));
    }
    // This exact historical CREATE key is opaque metadata. ADR-0233 keeps
    // UPDATE and MERGE on MOR regardless of its stored value. ALTER retains
    // the original user-statement namespace guard.
    if let Some(reason) = reserved_property(key)
        && !(operation.creates() && key == "novarocks.update.mode")
    {
        return Err(invalid(format!(
            "Iceberg table property `{key}` is reserved: {reason}"
        )));
    }
    if declared_raw_property(key) {
        return Err(invalid(format!(
            "extra property `{key}` has a dedicated declared property"
        )));
    }
    Ok(())
}

fn declared_raw_property(key: &str) -> bool {
    matches!(
        key,
        "format-version"
            | "format_version"
            | "write.format.default"
            | "write.parquet.row-group-size-bytes"
            | "write.target-file-size-bytes"
            | "gc.enabled"
            | "novarocks.maintenance.enabled"
    )
}

/// Settings of an ordinary table that the raw key may write besides the SQL
/// property. Materialized views keep the SQL property as the only form, which
/// is the one that their storage location check reads.
fn raw_setting(key: &str) -> bool {
    key.starts_with(layout::BLOOM)
        || matches!(
            key,
            TableProperties::PROPERTY_COMMIT_NUM_RETRIES
                | TableProperties::PROPERTY_WRITE_DATA_LOCATION
                | TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX
                | "write.metadata.delete-after-commit.enabled"
                | layout::CODEC
                | layout::OBJECT_LAYOUT
        )
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

#[cfg(test)]
#[path = "table_properties/create_error_tests.rs"]
mod create_error_tests;
