// SPDX-License-Identifier: Apache-2.0
//! A rename copies the Glue projection and keeps the original Iceberg files.
//! Re-observation can rule out compensation, but cannot prove who created B.

use super::{
    GlueCatalog,
    handoff::{self, Action},
    projection, read,
};
use crate::access_binding::IcebergReadBinding;
use crate::catalog::{CatalogTableName, NovaRocksCatalog};
use crate::catalog_control::maintenance_error::invalid_metadata;
use aws_sdk_glue::types::{Table, TableInput};
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, is_private_mv_table_name,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, connector_reason::ICEBERG_TABLE_ALREADY_EXISTS,
};
use uuid::Uuid;

pub(crate) struct Rename {
    source: CatalogTableName,
    target: CatalogTableName,
    original: Box<Table>,
    projection: Box<TableInput>,
    pointer: String,
    table_uuid: Uuid,
    snapshot: Option<i64>,
}

#[derive(Debug)]
struct Occupied(CatalogTableName);

impl std::fmt::Display for Occupied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Table {} already exists", self.0)
    }
}

impl std::error::Error for Occupied {}

impl FailureProjection for Occupied {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, ICEBERG_TABLE_ALREADY_EXISTS)
    }
}

impl GlueCatalog {
    async fn rename_record(
        &self,
        table: &CatalogTableName,
        binding: &IcebergReadBinding,
    ) -> Result<Table, ConnectorError> {
        self.selected(
            read::context(binding)?,
            self.client.get_table(&table.namespace, &table.name),
        )
        .await
    }

    pub(crate) async fn prepare_rename(
        &self,
        operation: &ConnectorCatalogMutationOperation,
        binding: &IcebergReadBinding,
    ) -> Result<Option<Rename>, ConnectorError> {
        let ConnectorCatalogMutationOperation::RenameTable {
            table,
            target,
            if_exists,
        } = operation
        else {
            unreachable!("rename preparation requires a table rename")
        };
        if is_private_mv_table_name(&table.table) || is_private_mv_table_name(&target.table) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Cannot rename materialized view storage",
            ));
        }
        let source = CatalogTableName::new(table.namespace.clone(), table.table.clone());
        let target = CatalogTableName::new(target.namespace.clone(), target.table.clone());
        let original = match self.rename_record(&source, binding).await {
            Err(error) if *if_exists && error.kind() == ConnectorErrorKind::NotFound => {
                return Ok(None);
            }
            result => result.map_err(|e| handoff::missing(e, &source, false))?,
        };
        handoff::ordinary(&original)?;
        if source.namespace != target.namespace {
            self.selected(
                read::context(binding)?,
                self.client.get_database(&target.namespace),
            )
            .await
            .map_err(|e| handoff::missing(e, &target, true))?;
        }
        if self
            .table_exists_for_read(target.clone(), binding.clone())
            .await?
        {
            return Err(ConnectorError::from_domain(
                ConnectorErrorKind::InvalidRequest,
                Occupied(target),
            )
            .with_public_failure_detail());
        }
        let pointer = read::metadata_location(&original)
            .ok_or_else(|| invalid_metadata("Glue Iceberg table has no metadata_location"))?
            .to_owned();
        let metadata = read::read_metadata(&pointer, binding.clone()).await?;
        let mut parameters = original
            .parameters()
            .expect("metadata pointer is present")
            .clone();
        parameters.remove("metadata_location");
        let mut input = projection::table_input(
            &target.name,
            original.owner(),
            &metadata,
            &pointer,
            parameters,
            self.client.settings.cache_metadata,
        )?;
        // An absent descriptor location is meaningful even when metadata
        // declares a table root. The Glue projection must preserve both.
        input
            .storage_descriptor
            .as_mut()
            .expect("projected descriptor")
            .location = original
            .storage_descriptor()
            .and_then(|sd| sd.location())
            .map(str::to_owned);
        Ok(Some(Rename {
            source,
            target,
            original: Box::new(original),
            projection: Box::new(input),
            pointer,
            table_uuid: metadata.uuid(),
            snapshot: metadata.current_snapshot_id(),
        }))
    }
}

impl Rename {
    pub(crate) fn create(&self) -> Action {
        Action::create(self.target.clone(), self.projection.as_ref().clone())
    }

    pub(crate) fn remove(&self) -> Action {
        Action::remove(self.source.clone(), Some(self.pointer.clone()))
    }

    fn source_matches(&self, table: &Table) -> bool {
        table.version_id() == self.original.version_id()
            && table.create_time() == self.original.create_time()
            && table.table_type() == self.original.table_type()
            && table.owner() == self.original.owner()
            && table.parameters() == self.original.parameters()
            && table.storage_descriptor() == self.original.storage_descriptor()
    }

    fn target_matches(&self, table: &Table) -> bool {
        // CreateTable returns no VersionId. Only compare fields sent by this
        // operation, never A's VersionId or service-populated defaults.
        let projected = self.projection.as_ref();
        table.table_type() == projected.table_type()
            && table.owner() == projected.owner()
            && table.parameters() == projected.parameters()
            && table.storage_descriptor().and_then(|sd| sd.location())
                == projected.storage_descriptor().and_then(|sd| sd.location())
            && table
                .storage_descriptor()
                .map_or(&[][..], |sd| sd.columns())
                == projected
                    .storage_descriptor()
                    .map_or(&[][..], |sd| sd.columns())
    }

    /// The caller must additionally have an acknowledged create, a definitely
    /// rejected source removal and current permission to issue a delete.
    pub(crate) async fn observe(
        &self,
        catalog: &GlueCatalog,
        binding: &IcebergReadBinding,
    ) -> (String, Option<Action>) {
        let source = catalog.rename_record(&self.source, binding).await;
        let target = catalog.rename_record(&self.target, binding).await;
        let matches_source = source.as_ref().is_ok_and(|t| self.source_matches(t));
        let matches_target = target.as_ref().is_ok_and(|t| self.target_matches(t));
        let describe = |result: &Result<Table, ConnectorError>, matches: bool| {
            if matches {
                "expected entry"
            } else {
                match result {
                    Ok(table) if read::metadata_location(table) == Some(self.pointer.as_str()) => {
                        "changed entry with same pointer"
                    }
                    Err(error) if error.kind() == ConnectorErrorKind::PermissionDenied => {
                        "read denied"
                    }
                    _ => handoff::observed(result, Some(&self.pointer)),
                }
            }
        };
        let state = format!(
            "source: {}, target: {}",
            describe(&source, matches_source),
            describe(&target, matches_target)
        );
        if !matches_source || !matches_target {
            return (state, None);
        }
        // Both parameter maps identify the same file. Re-read it directly
        // once, independent of the table and immutable metadata caches.
        match read::read_metadata(&self.pointer, binding.clone()).await {
            Ok(metadata)
                if metadata.uuid() == self.table_uuid
                    && metadata.current_snapshot_id() == self.snapshot =>
            {
                (
                    state,
                    Some(Action::remove(
                        self.target.clone(),
                        Some(self.pointer.clone()),
                    )),
                )
            }
            Ok(_) => (format!("{state}, metadata changed"), None),
            Err(_) => (format!("{state}, metadata unavailable"), None),
        }
    }
}

#[cfg(test)]
mod tests;
