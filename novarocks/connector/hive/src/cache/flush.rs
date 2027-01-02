// SPDX-License-Identifier: Apache-2.0

//! An explicit flush affects this installation's shared entries only.
use super::{ConnectorErrorKind as Kind, Context, Error, Result};
use crate::{partition_name::make_name, role::Catalog};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorProcedure};
use novarocks_connector_types::LakePublicationDisposition;
use novarocks_failure_types::connector_reason::CatalogDdlFailure;
use novarocks_hive_metastore::Storage;

enum TableFiles {
    Partitions,
    Unpartitioned(Option<String>),
}

fn location(storage: Option<Storage>) -> Result<Option<String>> {
    // The descriptor is required by HMS conversion. Some valid descriptors,
    // including those of views, do not identify any directory.
    let storage =
        storage.ok_or_else(|| crate::columns::invalid("Missing Hive storage descriptor"))?;
    Ok(storage.location.filter(|s| !s.is_empty()))
}

fn invalidate(context: &Context, action: impl FnOnce()) -> Result<()> {
    let progress = context.open_publication()?;
    progress.authorize()?;
    action();
    progress.observe(
        Some(LakePublicationDisposition::KnownCommitted),
        false,
        true,
    );
    Ok(())
}

impl Catalog {
    async fn flush_target(
        &self,
        context: &Context,
        schema: &str,
        name: &str,
    ) -> Result<TableFiles> {
        let target = self
            .client
            .table(context, schema, name)
            .await?
            .ok_or_else(|| {
                Error::from_domain(
                    Kind::NotFound,
                    CatalogDdlFailure::RelationNotFound(format!(
                        "Table '{schema}.{name}' does not exist"
                    )),
                )
            })?;
        let root = location(target.storage)?;
        if target.partition_keys.as_ref().is_none_or(Vec::is_empty) {
            Ok(TableFiles::Unpartitioned(root))
        } else {
            Ok(TableFiles::Partitions)
        }
    }

    pub(crate) async fn flush(
        &self,
        procedure: ConnectorProcedure,
        context: &Context,
    ) -> Result<()> {
        use ConnectorProcedure::*;
        context.original_operation_control().check_active()?;
        match procedure {
            FlushMetadataCache => invalidate(context, || {
                self.client.invalidate_all();
                self.file_cache.invalidate_all();
            }),
            FlushTableMetadataCache { schema, table } => {
                let target = self.flush_target(context, &schema, &table).await?;
                invalidate(context, || {
                    self.client.invalidate_table(&schema, &table);
                    match target {
                        TableFiles::Partitions => self.file_cache.invalidate_table(&schema, &table),
                        TableFiles::Unpartitioned(Some(root)) => {
                            self.file_cache.invalidate_location(&schema, &table, &root)
                        }
                        TableFiles::Unpartitioned(None) => {}
                    }
                })
            }
            FlushPartitionMetadataCache {
                schema,
                table,
                columns,
                values,
            } => {
                self.flush_target(context, &schema, &table).await?;
                let name = make_name(&columns, &values);
                // The shared HMS entries are already gone if the subsequent
                // by-value lookup fails or finds no partition.
                invalidate(context, || {
                    self.client.invalidate_partition(&schema, &table, &name)
                })?;
                if let Some(partition) = self
                    .client
                    .partition(context, &schema, &table, &values)
                    .await?
                    && let Some(root) = location(partition.storage)?
                {
                    self.file_cache.invalidate_location(&schema, &table, &root);
                }
                Ok(())
            }
            Execute(_) => Err(Error::new(Kind::Unsupported, "Unsupported Hive procedure")),
        }
    }
}
