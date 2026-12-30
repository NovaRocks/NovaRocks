// SPDX-License-Identifier: Apache-2.0

use std::fmt::Write;

use bytes::Bytes;
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use uuid::Uuid;

use super::GlueCatalog;
use crate::access_binding::IcebergReadBinding;
use crate::catalog::{CatalogTableName, NovaRocksCatalog};
use crate::catalog_control::maintenance_error::filesystem_failure;
use crate::commit::{overwrite, staging};
use crate::fs_io::resolve_request_access_for_location;
use crate::iceberg::io::FileIO;
use crate::iceberg::spec::{TableMetadata, TableMetadataBuilder};
use crate::iceberg::{MetadataLocation, TableCreation};

impl GlueCatalog {
    pub(super) async fn resolve_location(
        &self,
        table: &CatalogTableName,
        explicit: Option<String>,
        context: &ConnectorRequestContext,
    ) -> Result<Option<String>, ConnectorError> {
        let database = self
            .listing
            .run(context, self.client.get_database(&table.namespace))
            .await?;
        if explicit.is_some() {
            return Ok(explicit);
        }
        let settings = &self.client.settings;
        generated_location(
            table,
            database.location_uri(),
            settings.warehouse.as_deref(),
            settings.unique_location,
        )
        .map(Some)
    }

    pub(super) async fn ordinary_location(
        &self,
        table: &CatalogTableName,
        explicit: Option<String>,
        binding: &IcebergReadBinding,
    ) -> Result<Option<String>, ConnectorError> {
        let context = binding.request_context().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Glue create requires a request context",
            )
        })?;
        let location = self.resolve_location(table, explicit, context).await?;
        if let Some(location) = &location {
            self.listing
                .run_wait_for_exit(context, self.check_create_table_location(location, binding))
                .await?;
        }
        Ok(location)
    }
}

fn append_path(root: &str, name: &str) -> String {
    let separator = if root.ends_with('/') { "" } else { "/" };
    format!("{root}{separator}{name}")
}

fn generated_location(
    table: &CatalogTableName,
    database: Option<&str>,
    warehouse: Option<&str>,
    unique: bool,
) -> Result<String, ConnectorError> {
    let root = match database {
        Some(directory) => directory.to_owned(),
        None => append_path(warehouse.ok_or_else(|| ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Cannot determine Glue schema location. Set schema location or hive.metastore.glue.default-warehouse-dir",
        ))?, &format!("{}.db",table.namespace)),
    };
    let mut name = escaped_name(&table.name)?;
    if unique {
        write!(name, "-{}", Uuid::new_v4().simple()).unwrap();
    }
    Ok(append_path(&root, &name))
}

// HiveUtil.escapeTableName delegates to Partitions.escapePathName. It escapes
// a specific set of ASCII characters, leaving spaces and Unicode intact.
fn escaped_name(name: &str) -> Result<String, ConnectorError> {
    if name.bytes().all(|c| c == b'.') {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Invalid Iceberg table name",
        ));
    }
    let mut escaped = String::with_capacity(name.len());
    for c in name.chars() {
        if c.is_ascii_control() || "\"#%'*/:=?\\{[]^".contains(c) {
            write!(escaped, "%{:02X}", c as u32).unwrap();
        } else {
            escaped.push(c);
        }
    }
    Ok(escaped)
}

/// These two names belong to this candidate only. A losing create must never
/// remove the table root, including when two candidates share a location.
pub(crate) struct InitialTable {
    pub(crate) metadata: TableMetadata,
    pub(crate) metadata_location: String,
    pub(crate) manifest_list: String,
}

pub(crate) async fn prepare_empty(
    creation: TableCreation,
    binding: &IcebergReadBinding,
) -> Result<InitialTable, ConnectorError> {
    if let Some(context) = binding.request_context() {
        context.check_active()?;
    }
    // Encode both files before making either visible. The format writer for
    // a manifest list already builds a single Avro container in memory.
    let (candidate, list, document) = encode_empty(creation).await.map_err(|e| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            format!("Invalid Iceberg table creation: {e}"),
        )
    })?;
    put_new(&candidate.manifest_list, list, binding).await?;
    if let Err(error) = put_new(&candidate.metadata_location, document, binding).await {
        let io =
            crate::fs_io::build_file_io_for_location(&candidate.manifest_list, binding.clone());
        if io.delete(&candidate.manifest_list).await.is_err() {
            tracing::warn!("Failed to remove the unpublished Glue manifest list");
        }
        return Err(error);
    }
    Ok(candidate)
}

async fn encode_empty(
    creation: TableCreation,
) -> crate::iceberg::Result<(InitialTable, Bytes, Bytes)> {
    let metadata = TableMetadataBuilder::from_table_creation(creation)?
        .build()?
        .metadata;
    let id = staging::new_snapshot_id(&metadata);
    let manifest_list = append_path(
        &metadata.metadata_location()?,
        &format!("snap-{id}-0-{}.avro", Uuid::new_v4()),
    );
    let memory = FileIO::new_with_memory();
    let output = memory.new_output(&manifest_list)?.writer().await?;
    let writer = staging::manifest_list_writer(output, &metadata, id, None);
    let row_range = writer.next_row_id().map(|first| (first, 0));
    writer.close().await?;
    let snapshot =
        overwrite::empty_create_snapshot(&metadata, id, manifest_list.clone(), row_range);
    let metadata = metadata
        .into_builder(None)
        .set_branch_snapshot(snapshot, "main")?
        .build()?
        .metadata;
    let location = MetadataLocation::try_new_with_metadata(&metadata)?;
    metadata.write_to(&memory, &location).await?;
    let metadata_location = location.to_string();
    let list = memory.new_input(&manifest_list)?.read().await?;
    let document = memory.new_input(&metadata_location)?.read().await?;
    Ok((
        InitialTable {
            metadata,
            metadata_location,
            manifest_list,
        },
        list,
        document,
    ))
}

pub(super) async fn put_new(
    path: &str,
    bytes: Bytes,
    binding: &IcebergReadBinding,
) -> Result<(), ConnectorError> {
    let failure = || {
        filesystem_failure(
            "Failed to create an Iceberg metadata file without overwriting an existing object",
        )
    };
    if let Some(context) = binding.request_context() {
        context.check_active()?;
    }
    let access = resolve_request_access_for_location(path, binding).await?;
    let _io = binding.admit_non_http_io(path).await?;
    #[cfg(unix)]
    if access.handle().scheme() == novarocks_fs::FsScheme::Local {
        use novarocks_fs::{ConditionalCreateOutcome, FileCancellation};
        let cancel = binding
            .request_context()
            .map(FileCancellation::from_connector_request)
            .unwrap_or_default();
        let mut writer = access
            .handle()
            .open_conditional_local_file(0, &cancel)
            .await?;
        writer.write(&bytes, &cancel).await?;
        return match writer.close_and_install(&cancel).await? {
            ConditionalCreateOutcome::Created => Ok(()),
            ConditionalCreateOutcome::AlreadyExists => Err(failure()),
        };
    }
    let relative = access.single_relative_path().map_err(|_| failure())?;
    access
        .operator()
        .write_with(relative, bytes)
        .if_not_exists(true)
        .await
        .map_err(|_| failure())?;
    Ok(())
}

#[cfg(test)]
mod tests;
