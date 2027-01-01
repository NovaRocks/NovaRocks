// SPDX-License-Identifier: Apache-2.0

//! Glue and HMS publish an Iceberg metadata location. Each observation
//! follows the current pointer using the original storage binding.
use super::{CatalogTableName, TableLoadError};
use crate::access_binding::IcebergReadBinding;
use crate::iceberg::{Runtime, spec::TableMetadata};
use crate::loaded_table::{IcebergAccessDelegation, IcebergLoadedTable};
use crate::metadata_json::{self, Document};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use std::sync::Arc;

pub(super) async fn load(
    table: &CatalogTableName,
    pointer: &str,
    binding: IcebergReadBinding,
    runtime: Runtime,
) -> Result<IcebergLoadedTable, TableLoadError> {
    let metadata = read_metadata(pointer, binding.clone()).await?;
    let io = crate::fs_io::build_file_io_for_location(pointer, binding);
    let physical = crate::iceberg::table::Table::builder()
        .identifier(super::names::table_ident(table)?)
        .metadata(Arc::new(metadata))
        .metadata_location(pointer)
        .file_io(io)
        .runtime(runtime)
        .build()
        .map_err(|error| TableLoadError::Target(super::error::map_read_error(&error)))?;
    Ok(IcebergLoadedTable::new(
        physical,
        IcebergAccessDelegation::static_binding(),
    ))
}

fn read_failure(error: crate::iceberg::Error) -> TableLoadError {
    let failure = crate::commit::attempt::before_send_failure(&error);
    match failure.connector_source() {
        Some(source) if source.kind() == ConnectorErrorKind::NotFound => {
            TableLoadError::Target(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "The catalog points to a missing Iceberg metadata file",
            ))
        }
        Some(source) => TableLoadError::Other(source.clone()),
        None => TableLoadError::Target(super::error::map_read_error(&error)),
    }
}

fn decode(bytes: &[u8]) -> Result<TableMetadata, ConnectorError> {
    let bytes = metadata_json::metadata_bytes(bytes).map_err(|_| {
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "Invalid compressed Iceberg metadata",
        )
    })?;
    let document = Document::TableMetadata;
    metadata_json::from_slice_document(&bytes, document).map_err(|error| {
        metadata_json::future_table_format_error(&error, &bytes, document).unwrap_or_else(|| {
            ConnectorError::new(
                error.connector_kind(ConnectorErrorKind::CorruptData),
                format!("Invalid Iceberg metadata: {error}"),
            )
        })
    })
}

pub(crate) async fn read_metadata(
    pointer: &str,
    binding: IcebergReadBinding,
) -> Result<TableMetadata, TableLoadError> {
    let io = crate::fs_io::build_file_io_for_location(pointer, binding);
    let file = io.new_input(pointer).map_err(read_failure)?;
    let bytes = file.read().await.map_err(read_failure)?;
    decode(&bytes).map_err(TableLoadError::Target)
}
