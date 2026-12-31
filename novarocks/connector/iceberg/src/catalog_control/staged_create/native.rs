// SPDX-License-Identifier: Apache-2.0

//! Native Glue CTAS has no catalog staging request. The initial definition
//! lives in the original operation until its sealed write can be published.

use super::*;
use crate::catalog::CatalogTableName;
use crate::iceberg::spec::TableMetadataBuilder;

impl IcebergStagedCreateAdapter {
    pub(super) async fn prepare_native(
        &self,
        request: &ConnectorStagedCreatePrepareRequest,
        typed: PreparedStagedTable,
        stage_publication: StagePublication,
    ) -> ConnectorStagedCreatePrepareOutcome {
        let failure = match self.native_target(request, typed).await {
            Ok(Some((staged, handle))) => {
                return self.record_prepared(request, stage_publication, staged, handle);
            }
            Ok(None) => ConnectorStagedCreatePrepareOutcome::Conflict {
                failure: ConnectorMutationFailure::new(
                    ConnectorMutationFailureKind::AlreadyExists,
                    format!(
                        "Table {}.{} already exists",
                        request.table.namespace, request.table.table
                    ),
                ),
            },
            Err(error) => ConnectorStagedCreatePrepareOutcome::KnownUncommitted {
                failure: failure_from_connector(error),
            },
        };
        self.operations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&request.operation_id);
        failure
    }

    /// None means a table or view already occupies the Glue name.
    async fn native_target(
        &self,
        request: &ConnectorStagedCreatePrepareRequest,
        typed: PreparedStagedTable,
    ) -> Result<Option<(StagedTableCreate, ConnectorStagedTableHandle)>, ConnectorError> {
        let target = CatalogTableName::new(
            novarocks_catalog_types::naming::normalize_namespace(&request.table.namespace)
                .map_err(invalid)?,
            normalize_identifier(&request.table.table).map_err(invalid)?,
        );
        let binding = self
            .runtime
            .resources()
            .planning_binding()
            .for_request(request.context.clone());
        let catalog = self.runtime.novarocks_catalog();
        if catalog
            .table_exists_for_read(target.clone(), binding.clone())
            .await?
        {
            return Ok(None);
        }
        let location = catalog
            .ordinary_create_table_location(&target, typed.requested_location, &binding)
            .await?
            .ok_or_else(|| internal("Native Glue did not resolve a CTAS location"))?;
        let creation = TableCreation::builder()
            .name(target.name.to_string())
            .schema(typed.schema)
            .location(location.clone())
            .partition_spec_opt(typed.partition_spec)
            .sort_order_opt(typed.sort_order)
            .properties(typed.properties)
            .format_version(typed.format_version)
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)
            .and_then(TableMetadataBuilder::build)
            .map_err(|error| invalid(format!("Build Glue CTAS metadata: {error}")))?
            .metadata;
        let initialization_updates = crate::commit::staging::staged_create_updates(&metadata)
            .map_err(|error| invalid(format!("Initialize Glue CTAS metadata: {error}")))?;
        let table = crate::iceberg::table::Table::builder()
            .identifier(crate::catalog::delegate::table_ident(&target)?)
            .metadata(Arc::new(metadata))
            .file_io(crate::fs_io::build_file_io_for_location(&location, binding))
            .runtime(
                self.runtime
                    .resources()
                    .catalog_runtime()
                    .iceberg_runtime()
                    .clone(),
            )
            .build()
            .map_err(|error| invalid(format!("Build Glue CTAS target: {error}")))?;
        let handle = ConnectorStagedTableHandle::try_new(
            self.owner(),
            request.operation_id,
            Bytes::copy_from_slice(uuid::Uuid::now_v7().as_bytes()),
        )?;
        request.context.check_active()?;
        Ok(Some((
            StagedTableCreate {
                credential_set: None,
                base: CreateBase::Staged(StageSource::Native),
                table,
                initialization_updates,
                publication_updates: Vec::new(),
                location_refusal: None,
                final_metadata_path: None,
            },
            handle,
        )))
    }
}
