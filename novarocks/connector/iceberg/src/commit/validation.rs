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

//! Connector-owned validators used by INSERT write preparation and DELETE
//! (`engine/delete_flow.rs`) entry points before lowering.
//! All errors returned here are user-visible — keep the messages action-oriented.

use crate::iceberg::spec::{FormatVersion, TableMetadata};
use crate::iceberg::table::Table;
use arrow::datatypes::SchemaRef as ArrowSchemaRef;
use novarocks_connector_types::{ConnectorColumnDefinition, ConnectorDataType};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

/// The Iceberg format version, not the shape of the Arrow carrier, decides
/// whether a schema containing VARIANT can be written.
pub(crate) fn validate_data_file_schema(
    schema: &crate::iceberg::spec::Schema,
    version: u8,
    table: &str,
) -> Result<(), ConnectorError> {
    if version != 3
        && let Some(id) = schema
            .field_id_to_fields()
            .values()
            .filter(|field| {
                matches!(
                    field.field_type.as_ref(),
                    crate::iceberg::spec::Type::Variant(_)
                )
            })
            .map(|field| field.id)
            .min()
    {
        let name = schema.name_by_field_id(id).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                format!("unnamed Iceberg field {id}"),
            )
        })?;
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!("Iceberg VARIANT requires format-version 3: table {table}, column {name}"),
        )
        .with_public_failure_detail());
    }
    Ok(())
}

/// A materialized view also needs its storage mapping and refresh
/// expressions to agree on a representation for each logical domain.
pub(crate) fn validate_mv_storage_schema(
    schema: &crate::iceberg::spec::Schema,
    table: &str,
) -> Result<(), ConnectorError> {
    use crate::iceberg::spec::{PrimitiveType, Type};
    let field = schema
        .field_id_to_fields()
        .values()
        .filter_map(|field| {
            let kind = match field.field_type.as_ref() {
                Type::Primitive(PrimitiveType::Uuid) => "UUID",
                Type::Variant(_) => "VARIANT",
                _ => return None,
            };
            Some((field.id, kind))
        })
        .min();
    if let Some((id, kind)) = field {
        let path = schema.name_by_field_id(id).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                format!("unnamed Iceberg field {id}"),
            )
        })?;
        return Err(ConnectorError::new(ConnectorErrorKind::Unsupported,
            format!("Iceberg materialized view storage does not support {kind}: table {table}, column {path}"))
            .with_public_failure_detail());
    }
    Ok(())
}

/// The write type diagnostic may cross an existence read before it is admitted
/// as a failure. Keep its original message in that preparation result.
pub(crate) struct IcebergWriteTypeRefusal(String);

impl IcebergWriteTypeRefusal {
    fn new(kind: &str, table: &str, path: &str) -> Self {
        Self(format!(
            "Iceberg {kind} writes are not supported yet: table {table}, column {path}"
        ))
    }

    pub(crate) fn into_error(self) -> ConnectorError {
        ConnectorError::new(ConnectorErrorKind::Unsupported, self.0).with_public_failure_detail()
    }
}

pub(crate) fn deny_column_definitions(
    columns: &[ConnectorColumnDefinition],
    table: &str,
) -> Result<(), ConnectorError> {
    check_column_definitions(columns, table).map_err(IcebergWriteTypeRefusal::into_error)
}

pub(crate) fn check_column_definitions(
    columns: &[ConnectorColumnDefinition],
    table: &str,
) -> Result<(), IcebergWriteTypeRefusal> {
    for column in columns {
        check_column_definition(&column.data_type, &column.name, table)?;
    }
    Ok(())
}

/// Check only the new type, with the caller's complete parent/column path.
/// Existing Variant columns do not prevent unrelated metadata changes.
pub(crate) fn deny_column_definition(
    data_type: &ConnectorDataType,
    path: &str,
    table: &str,
) -> Result<(), ConnectorError> {
    check_column_definition(data_type, path, table).map_err(IcebergWriteTypeRefusal::into_error)
}

fn check_column_definition(
    data_type: &ConnectorDataType,
    path: &str,
    table: &str,
) -> Result<(), IcebergWriteTypeRefusal> {
    match data_type {
        ConnectorDataType::Json => {
            return Err(IcebergWriteTypeRefusal::new("JSON", table, path));
        }
        ConnectorDataType::Array(element) => {
            check_column_definition(element, &format!("{path}.element"), table)?
        }
        ConnectorDataType::Map(key, value) => {
            check_column_definition(key, &format!("{path}.key"), table)?;
            check_column_definition(value, &format!("{path}.value"), table)?;
        }
        ConnectorDataType::Struct(fields) => {
            for field in fields {
                check_column_definition(
                    &field.data_type,
                    &format!("{path}.{}", field.name),
                    table,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Reject table schemas that the current writer cannot encode.
pub fn ensure_iceberg_write_supported(table: &Table) -> Result<(), String> {
    ensure_iceberg_write_supported_from_metadata(table.metadata())
}

/// [`ensure_iceberg_write_supported`] for callers that hold frozen metadata
/// rather than a live catalog table, such as row-mutation admission working
/// from an already-admitted table payload.
pub fn ensure_iceberg_write_supported_from_metadata(
    metadata: &TableMetadata,
) -> Result<(), String> {
    ensure_default_sort_order_resolvable_from_metadata(metadata)?;
    ensure_no_variant_in_partition_spec_from_metadata(metadata)?;
    ensure_no_variant_in_sort_order_from_metadata(metadata)?;
    Ok(())
}

// Wired in by later tasks (insert/overwrite/update/delete planning).
#[allow(dead_code)]
pub fn ensure_no_variant_in_partition_spec(table: &Table) -> Result<(), String> {
    ensure_no_variant_in_partition_spec_from_metadata(table.metadata())
}

pub fn ensure_no_variant_in_partition_spec_from_metadata(
    metadata: &TableMetadata,
) -> Result<(), String> {
    use crate::iceberg::spec::Type;
    let schema = metadata.current_schema();
    for f in metadata.default_partition_spec().fields() {
        let source = schema.field_by_id(f.source_id).ok_or_else(|| {
            format!(
                "iceberg table partition field '{name}' references missing source id {sid}",
                name = f.name,
                sid = f.source_id
            )
        })?;
        if matches!(source.field_type.as_ref(), Type::Variant(_)) {
            return Err(format!(
                "iceberg table column '{name}' is variant; variant columns cannot appear in the partition spec. \
                 Drop the partition transform on '{name}' before writing.",
                name = source.name,
            ));
        }
    }
    Ok(())
}

// Wired in by later tasks (insert/overwrite/update/delete planning).
#[allow(dead_code)]
pub fn ensure_no_variant_in_sort_order(table: &Table) -> Result<(), String> {
    ensure_no_variant_in_sort_order_from_metadata(table.metadata())
}

pub fn ensure_no_variant_in_sort_order_from_metadata(
    metadata: &TableMetadata,
) -> Result<(), String> {
    use crate::iceberg::spec::Type;
    let schema = metadata.current_schema();
    for f in metadata.default_sort_order().fields.iter() {
        let source = schema.field_by_id(f.source_id).ok_or_else(|| {
            format!(
                "iceberg table sort field references missing source id {}",
                f.source_id
            )
        })?;
        if matches!(source.field_type.as_ref(), Type::Variant(_)) {
            return Err(format!(
                "iceberg table column '{name}' is variant; variant columns cannot appear in the sort order. \
                 Drop the sort key on '{name}' before writing.",
                name = source.name,
            ));
        }
    }
    Ok(())
}

/// Fail-fast guard: the table's `default-sort-order-id` must reference an
/// existing sort order. iceberg-rust's `TableMetadata::default_sort_order()`
/// panics if the id is dangling; this surfaces a clean error instead.
pub fn ensure_default_sort_order_resolvable(table: &Table) -> Result<(), String> {
    ensure_default_sort_order_resolvable_from_metadata(table.metadata())
}

pub fn ensure_default_sort_order_resolvable_from_metadata(
    metadata: &TableMetadata,
) -> Result<(), String> {
    let id = metadata.default_sort_order_id();
    if metadata.sort_order_by_id(id).is_none() {
        return Err(format!(
            "iceberg table default-sort-order-id {id} does not reference any existing sort order"
        ));
    }
    Ok(())
}

/// Fail-fast guard: after a partition-spec evolution commit, the reloaded
/// table's `last-partition-id` must not have regressed. iceberg-rust assigns
/// partition field ids during `AddSpec`; this asserts the committed result
/// preserved monotonicity (catalog round-trip sanity).
pub fn ensure_partition_id_not_regressed(previous: i32, reloaded: i32) -> Result<(), String> {
    if reloaded < previous {
        return Err(format!(
            "iceberg partition-spec evolution regressed last-partition-id from {previous} to \
             {reloaded}; partition field ids must be monotonically increasing"
        ));
    }
    Ok(())
}

/// Fail-fast guard: the new schema's `last-column-id` high-watermark must not
/// regress below the table's current value. Iceberg requires this id be
/// monotonically increasing; a regression would corrupt field-id assignment.
pub fn ensure_column_id_not_regressed(current: i32, next: i32) -> Result<(), String> {
    if next < current {
        return Err(format!(
            "iceberg schema evolution would regress last-column-id from {current} to {next}; \
             column ids must be monotonically increasing"
        ));
    }
    Ok(())
}

/// The physical row-mutation strategy this connector will use for `intent`
/// against `metadata`.
///
/// This is the single place the Iceberg strategy is decided. It runs the same
/// fail-fast write guards as ordinary write admission first, so an unsupported
/// table shape is rejected before a strategy is named.
///
/// Two rules deserve calling out:
///
/// - Deletion vectors are a format-v3 feature, and the DV commit path rejects
///   any other format version outright. The DELETE strategy is therefore keyed
///   on the format version alone. A v2 table that declares
///   `write.row-lineage=true` gets position deletes, not a deletion vector it
///   could never commit.
/// - UPDATE and every MERGE shape use merge-on-read after the version and writable
///   schema checks. Table write-mode properties do not choose execution policy.
// Design: ADR-0453 (docs/adr/ADR-0453-bind-iceberg-row-changes-to-the-target-version.md)
pub fn row_mutation_strategy_from_metadata(
    metadata: &TableMetadata,
    intent: &novarocks_connector_api::connector::ConnectorRowMutationIntent,
    table: &str,
) -> Result<novarocks_connector_api::connector::ConnectorRowMutationStrategy, ConnectorError> {
    use novarocks_connector_api::connector::{
        ConnectorRowMutationIntent, ConnectorRowMutationStrategy,
    };

    let invalid = |message| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
    ensure_iceberg_write_supported_from_metadata(metadata).map_err(invalid)?;

    if metadata.format_version() == FormatVersion::V1 {
        return Err(invalid(
            "Row-level changes require an Iceberg v2 or v3 table".to_string(),
        ));
    }
    match intent {
        ConnectorRowMutationIntent::Delete => {
            if metadata.format_version() == FormatVersion::V3 {
                Ok(ConnectorRowMutationStrategy::DeletionVector)
            } else {
                Ok(ConnectorRowMutationStrategy::PositionDelete)
            }
        }
        ConnectorRowMutationIntent::Update | ConnectorRowMutationIntent::Merge { .. } => {
            validate_data_file_schema(
                metadata.current_schema(),
                metadata.format_version() as u8,
                table,
            )?;
            Ok(ConnectorRowMutationStrategy::MergeOnRead)
        }
    }
}

/// Phase 1 only handles tables whose data is all under the current default
/// partition spec. Multiple historical specs (partition evolution) require
/// per-file spec routing in the writer that we don't have yet.
pub fn ensure_single_partition_spec(table: &Table) -> Result<(), String> {
    ensure_single_partition_spec_from_metadata(table.metadata())
}

/// [`ensure_single_partition_spec`] for callers that hold frozen metadata
/// rather than a live catalog table, such as write preparation working from an
/// already-admitted table payload.
pub fn ensure_single_partition_spec_from_metadata(metadata: &TableMetadata) -> Result<(), String> {
    let default_id = metadata.default_partition_spec_id();
    let other = metadata
        .partition_specs_iter()
        .filter(|s| s.spec_id() != default_id)
        .count();
    if other > 0 {
        return Err(format!(
            "iceberg table has {other} non-default partition spec(s); phase 1 \
             writes require a single partition spec. Rewrite or drop historical \
             data under prior specs."
        ));
    }
    Ok(())
}

pub fn ensure_equality_delete_single_partition_spec(table: &Table) -> Result<(), String> {
    ensure_equality_delete_single_partition_spec_from_metadata(table.metadata())
}

/// [`ensure_equality_delete_single_partition_spec`] for callers that hold frozen metadata.
pub fn ensure_equality_delete_single_partition_spec_from_metadata(
    metadata: &TableMetadata,
) -> Result<(), String> {
    ensure_single_partition_spec_from_metadata(metadata).map_err(|err| {
        format!("ADD EQUALITY DELETE on an evolved Iceberg table is not supported yet: {err}")
    })
}

/// Strict column-by-column type match between the SELECT's arrow schema and
/// the iceberg table schema. No implicit cast, no reorder.
///
/// `columns_clause` is the optional `INSERT INTO t (cols)` list; when `None`,
/// SELECT must produce exactly `table_schema.fields().len()` columns in the
/// table's natural declaration order.
pub fn match_select_schema_to_table(
    select_schema: &ArrowSchemaRef,
    table: &Table,
    columns_clause: Option<&[String]>,
) -> Result<(), String> {
    let iceberg_schema = table.metadata().current_schema();
    let table_fields = iceberg_schema.as_struct().fields();

    let target_fields: Vec<_> = match columns_clause {
        None => table_fields.iter().collect(),
        Some(names) => {
            let mut out = Vec::with_capacity(names.len());
            for n in names {
                let f = table_fields
                    .iter()
                    .find(|f| f.name == *n)
                    .ok_or_else(|| format!("INSERT column `{n}` does not exist in table"))?;
                out.push(f);
            }
            out
        }
    };

    if select_schema.fields().len() != target_fields.len() {
        return Err(format!(
            "INSERT column count mismatch: SELECT produces {} columns, target expects {}",
            select_schema.fields().len(),
            target_fields.len()
        ));
    }

    for (i, (sel, tgt)) in select_schema
        .fields()
        .iter()
        .zip(target_fields.iter())
        .enumerate()
    {
        if !arrow_iceberg_types_compatible(sel.data_type(), &tgt.field_type) {
            return Err(format!(
                "INSERT column {i} type mismatch: SELECT produces {:?}, target column `{}` is {:?}; \
                 phase 1 does not perform implicit cast — wrap the SELECT expression in CAST() explicitly.",
                sel.data_type(),
                tgt.name,
                tgt.field_type
            ));
        }
    }
    Ok(())
}

/// Returns `true` when `arrow_ty` and `iceberg_ty` represent the same logical
/// type. Delegates to `novarocks_iceberg::iceberg::arrow::type_to_arrow_type` so there is one
/// canonical mapping. On conversion error (unknown / complex type), returns
/// `false` (conservative reject).
fn arrow_iceberg_types_compatible(
    arrow_ty: &arrow::datatypes::DataType,
    iceberg_ty: &crate::iceberg::spec::Type,
) -> bool {
    match crate::iceberg::arrow::type_to_arrow_type(iceberg_ty) {
        Ok(expected) => &expected == arrow_ty,
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests;
