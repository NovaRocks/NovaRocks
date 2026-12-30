// SPDX-License-Identifier: Apache-2.0
//! Glue DeleteTable has no version fence. Only a successful response
//! authorizes physical cleanup of the original observation.
use super::{GlueCatalog, read};
use crate::access_binding::IcebergReadBinding;
use crate::catalog::{
    CatalogDropTableReceipt, CatalogTableName, TableLoadError, publication::EvidenceContext,
    publication_send::FinalizationWork,
};
use crate::document_storage::{keyed, observation};
use crate::iceberg::spec::TableMetadata;
use novarocks_connector_api::connector::{
    ConnectorDropPreparation, ConnectorMutationFailure, ConnectorMutationFailureKind,
    ConnectorRequestContext, ConnectorTableRequest, ExternalMutationFinalization,
    KeyedDocumentObservationRequest, is_private_mv_table_name,
};
use novarocks_connector_types::{
    CatalogHandle, ConnectorError, ConnectorErrorKind, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Prepared(Mutex<Option<Box<DropSource>>>);

pub(crate) struct DropSource {
    operation: [u8; 16],
    target: CatalogTableName,
    metadata: Option<TableMetadata>,
    pointer: Option<String>,
}

fn rejected(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unsupported, message)
}

#[async_trait::async_trait]
pub(crate) trait PreparedTableDrop: Send + Sync {
    async fn prepare_drop(
        &self,
        request: ConnectorTableRequest,
        operation: [u8; 16],
        incarnation: LocalConnectorBindingEpoch,
        handle: Option<CatalogHandle>,
        binding: IcebergReadBinding,
    ) -> Result<ConnectorDropPreparation, ConnectorError>;
    fn consume(
        &self,
        ctx: &ConnectorRequestContext,
        operation: [u8; 16],
        target: &CatalogTableName,
    ) -> Result<Box<DropSource>, ConnectorError>;
}

#[async_trait::async_trait]
impl PreparedTableDrop for GlueCatalog {
    async fn prepare_drop(
        &self,
        request: ConnectorTableRequest,
        operation: [u8; 16],
        incarnation: LocalConnectorBindingEpoch,
        handle: Option<CatalogHandle>,
        binding: IcebergReadBinding,
    ) -> Result<ConnectorDropPreparation, ConnectorError> {
        let ctx = &request.context;
        let target = CatalogTableName::discovery(
            request.table.namespace.clone(),
            request.table.table.clone(),
        );
        if is_private_mv_table_name(&target.name) {
            return Err(rejected("Cannot drop private materialized view storage"));
        }
        let record = match self
            .listing
            .run(
                ctx,
                self.selected(ctx, self.client.get_table(&target.namespace, &target.name)),
            )
            .await
        {
            Ok(record) => record,
            Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
                return Ok(ConnectorDropPreparation::Missing);
            }
            Err(e) => return Err(e),
        };
        if !read::is_iceberg(&record)
            || record.parameters().is_some_and(|params| {
                params.keys().any(|key| {
                    key.starts_with("novarocks.mv") || key.starts_with("novarocks.aggregate")
                })
            })
        {
            return Err(rejected(
                "Glue object is not an ordinary Iceberg base table",
            ));
        }
        let pointer = read::metadata_location(&record).map(str::to_owned);
        let metadata = match pointer.as_deref() {
            None => None,
            Some(location) => match read::read_metadata(location, binding).await {
                Ok(metadata) => Some(metadata),
                Err(TableLoadError::Target(e)) if e.kind() == ConnectorErrorKind::CorruptData => {
                    None
                }
                Err(e) => return Err(e.into()),
            },
        };
        let prepared = if let Some(m) = &metadata {
            let observation = KeyedDocumentObservationRequest {
                owner: LocalConnectorBindingKey {
                    catalog_name: request.table.catalog_name.clone(),
                    incarnation,
                },
                catalog_handle: handle
                    .ok_or_else(|| rejected("Missing catalog identity for Glue DROP"))?,
                target: request.table,
                object_id: observation::table_object_id(m)?,
                context: ctx.clone(),
            };
            let version = observation::committed_version_from_metadata(m, pointer.as_deref())?;
            let view = keyed::project_view(m, &observation, version)
                .map_err(observation::keyed_read_error)?;
            ConnectorDropPreparation::Ready(Box::new(view))
        } else {
            ConnectorDropPreparation::Damaged
        };
        let slot = ctx.request_scope_extension_or_insert_with(Prepared::default);
        *slot.0.lock().expect("drop preparation") = Some(Box::new(DropSource {
            operation,
            target,
            metadata,
            pointer,
        }));
        Ok(prepared)
    }

    fn consume(
        &self,
        ctx: &ConnectorRequestContext,
        operation: [u8; 16],
        target: &CatalogTableName,
    ) -> Result<Box<DropSource>, ConnectorError> {
        let slot = ctx.request_scope_extension_or_insert_with(Prepared::default);
        slot.0
            .lock()
            .expect("drop preparation")
            .take()
            .filter(|source| {
                source.operation == operation
                    && source.target.namespace == target.namespace
                    && source.target.name == target.name
            })
            .ok_or_else(|| rejected("Glue DROP requires the original protected table observation"))
    }
}

impl DropSource {
    pub(crate) fn receipt(&self) -> CatalogDropTableReceipt {
        let metadata = self.metadata.as_ref();
        CatalogDropTableReceipt {
            table_uuid: metadata.map(|m| Arc::from(m.uuid().to_string())),
            table_location: metadata.map(|m| Arc::from(m.location())),
            metadata_location: self.pointer.as_deref().map(Arc::from),
            last_updated_ms: metadata.map_or(0, TableMetadata::last_updated_ms),
        }
    }
}

pub(super) struct Cleanup {
    pub source: Box<DropSource>,
    pub context: ConnectorRequestContext,
    pub binding: IcebergReadBinding,
}

fn damaged_root(pointer: &str) -> &str {
    match pointer.rsplit_once("/metadata/") {
        Some((prefix, file)) if !file.contains('/') => prefix,
        _ => pointer,
    }
}
#[async_trait::async_trait]
impl FinalizationWork for Cleanup {
    async fn run(self: Box<Self>, context: EvidenceContext) -> ExternalMutationFinalization {
        use ExternalMutationFinalization::{Complete, Failed};
        let io = match context.for_io(&self.context) {
            Ok(io) => io,
            Err(e) => return Failed(ConnectorMutationFailure::from_connector(e)),
        };
        let Some(pointer) = self.source.pointer.as_deref() else {
            return Failed(ConnectorMutationFailure::from_connector(read::invalid(
                "Glue entry removed but metadata_location was missing",
            )));
        };
        let binding = self.binding.for_request(io);
        let file_io = crate::fs_io::build_file_io_for_location(pointer, binding);
        let root = if let Some(metadata) = self.source.metadata.as_ref() {
            let gc = metadata
                .properties()
                .get("gc.enabled")
                .is_none_or(|v| v.eq_ignore_ascii_case("true"));
            remove_references(metadata, pointer, &file_io, gc).await;
            if !gc {
                return Complete;
            }
            metadata.location()
        } else {
            damaged_root(pointer)
        };
        let prefix = format!("{}/", root.trim_end_matches('/'));
        if file_io.delete_prefix(&prefix).await.is_err() {
            return Failed(ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::Unavailable,
                "Glue entry removed but recursive table cleanup failed",
            ));
        }
        Complete
    }
}

async fn remove_references(
    metadata: &TableMetadata,
    pointer: &str,
    io: &crate::iceberg::io::FileIO,
    gc: bool,
) {
    let mut visited = std::collections::HashSet::new();
    for snapshot in metadata.snapshots() {
        match crate::manifest::load_manifest_list(snapshot, io, metadata).await {
            Ok(list) => {
                for file in list.entries() {
                    if !visited.insert(file.manifest_path.clone()) {
                        continue;
                    }
                    if gc {
                        match crate::manifest::load_manifest(file, io).await {
                            Ok(manifest) => {
                                for entry in manifest.entries() {
                                    remove(io, entry.data_file().file_path()).await;
                                }
                            }
                            Err(_) => tracing::warn!(
                                "Failed to load an Iceberg manifest during Glue DROP"
                            ),
                        }
                    }
                    remove(io, &file.manifest_path).await;
                }
            }
            Err(_) => tracing::warn!("Failed to load an Iceberg manifest list during Glue DROP"),
        }
        remove(io, snapshot.manifest_list()).await;
    }
    for file in metadata.metadata_log() {
        remove(io, &file.metadata_file).await;
    }
    for file in metadata.statistics_iter() {
        remove(io, &file.statistics_path).await;
    }
    for file in metadata.partition_statistics_iter() {
        remove(io, &file.statistics_path).await;
    }
    remove(io, pointer).await;
}
async fn remove(io: &crate::iceberg::io::FileIO, path: &str) {
    if io.delete(path).await.is_err() {
        tracing::warn!("Failed to remove an Iceberg reference during Glue DROP");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn damaged_location_strips_only_the_last_metadata_file_component() {
        assert_eq!(
            damaged_root("s3://example/root/metadata/v1.json"),
            "s3://example/root"
        );
        for path in [
            "s3://example/root/v1.json",
            "s3://example/metadata/nested/v1.json",
            "s3://example/metadata",
        ] {
            assert_eq!(damaged_root(path), path);
        }
    }
}
