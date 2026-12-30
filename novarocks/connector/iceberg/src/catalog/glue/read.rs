// SPDX-License-Identifier: Apache-2.0
//! Point reads never use the cached column projection or the display-only error policy.

use super::{GlueCatalog, GlueClient};
use crate::access_binding::IcebergReadBinding;
use crate::catalog::{CatalogTableName, TableLoadError};
use crate::iceberg::spec::TableMetadata;
use crate::loaded_table::{IcebergAccessDelegation, IcebergLoadedTable};
use aws_sdk_glue::types::{Database, Table};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use std::sync::Arc;

pub(super) fn invalid(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message)
}

pub(crate) fn is_iceberg(table: &Table) -> bool {
    !is_view(table)
        && table
            .parameters()
            .and_then(|p| p.get("table_type"))
            .is_some_and(|kind| kind.eq_ignore_ascii_case("ICEBERG"))
}

pub(crate) fn metadata_location(table: &Table) -> Option<&str> {
    table
        .parameters()?
        .get("metadata_location")
        .map(String::as_str)
        .filter(|v| !v.is_empty())
}

pub(super) fn is_view(table: &Table) -> bool {
    matches!(
        table.table_type(),
        Some("VIRTUAL_VIEW" | "MATERIALIZED_VIEW")
    )
}

pub(super) fn exists<T>(result: Result<T, ConnectorError>) -> Result<bool, ConnectorError> {
    match result {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ConnectorErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

impl GlueClient {
    pub(crate) async fn get_table(
        &self,
        database: &str,
        name: &str,
    ) -> Result<Table, ConnectorError> {
        let result = self
            .call(true, || {
                self.sdk
                    .get_table()
                    .set_catalog_id(self.catalog_id())
                    .database_name(database)
                    .name(name)
                    .send()
            })
            .await?;
        result
            .table
            .filter(|record| {
                record.name() == name && record.database_name().is_none_or(|d| d == database)
            })
            .ok_or_else(|| invalid("Glue GetTable omitted the requested table"))
    }

    pub(crate) async fn get_database(&self, name: &str) -> Result<Database, ConnectorError> {
        let result = self
            .call(true, || {
                self.sdk
                    .get_database()
                    .set_catalog_id(self.catalog_id())
                    .name(name)
                    .send()
            })
            .await?;
        result
            .database
            .filter(|record| record.name() == name)
            .ok_or_else(|| invalid("Glue GetDatabase omitted the requested database"))
    }

    pub(super) async fn observe(
        &self,
        table: CatalogTableName,
        binding: IcebergReadBinding,
    ) -> Result<IcebergLoadedTable, TableLoadError> {
        let record = self.get_table(&table.namespace, &table.name).await?;
        if !is_iceberg(&record) {
            return Err(TableLoadError::Target(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Glue object is not an Iceberg base table",
            )));
        }
        let pointer = metadata_location(&record).ok_or_else(|| {
            TableLoadError::Target(invalid("Glue Iceberg table has no metadata_location"))
        })?;
        let metadata = read_metadata(pointer, binding.clone()).await?;
        let io = crate::fs_io::build_file_io_for_location(pointer, binding);
        let physical = crate::iceberg::table::Table::builder()
            .identifier(crate::catalog::delegate::table_ident(&table)?)
            .metadata(Arc::new(metadata))
            .metadata_location(pointer)
            .file_io(io)
            .runtime(self.runtime.clone())
            .build()
            .map_err(|error| {
                TableLoadError::Target(crate::catalog::error::map_read_error(&error))
            })?;
        let mut loaded =
            IcebergLoadedTable::new(physical, IcebergAccessDelegation::static_binding());
        loaded.glue = Some(Arc::new(super::GlueBaseline {
            version: record.version_id().map(str::to_owned),
            owner: record.owner().map(str::to_owned),
            location: record
                .storage_descriptor()
                .and_then(|sd| sd.location())
                .map(str::to_owned),
        }));
        Ok(loaded)
    }
}

impl GlueCatalog {
    /// Keep the selected Glue service and all continuations under the original
    /// operation. File reads acquire their own dependencies on the same binding.
    pub(super) async fn selected<T, E: From<ConnectorError>>(
        &self,
        ctx: &ConnectorRequestContext,
        call: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        use aws_sdk_glue::config::endpoint::{DefaultResolver, Params, ResolveEndpoint};
        use novarocks_resource_api::{NetworkServiceOrigin, SharedDependency};
        ctx.check_active()?;
        let bad_endpoint = || {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Invalid Glue service endpoint",
            )
        };
        let region = self.client.sdk.config().region().ok_or_else(bad_endpoint)?;
        let params = Params::builder()
            .region(region.as_ref())
            .set_endpoint(self.client.settings.endpoint.clone())
            .use_fips(false)
            .use_dual_stack(false)
            .build()
            .map_err(|_| bad_endpoint())?;
        let endpoint = ResolveEndpoint::resolve_endpoint(&DefaultResolver::new(), &params)
            .await
            .map_err(|_| bad_endpoint())?;
        let url = url::Url::parse(endpoint.url()).map_err(|_| bad_endpoint())?;
        let origin = NetworkServiceOrigin::from_selected_url(&url).map_err(|_| bad_endpoint())?;
        let _phase = ctx
            .admit_selected_io(SharedDependency::Network(origin))
            .await?;
        tokio::select! {
            biased;
            _=ctx.stop().stopped()=>Err(ConnectorError::observed_cancellation("Glue read was cancelled").into()),
            _=tokio::time::sleep_until(tokio::time::Instant::from_std(ctx.deadline()))=>Err(ConnectorError::observed_deadline("Glue read deadline elapsed").into()),
            result=call=>result,
        }
    }
}

pub(super) fn context(
    binding: &IcebergReadBinding,
) -> Result<&ConnectorRequestContext, ConnectorError> {
    binding.request_context().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Glue read requires the original request context",
        )
    })
}

pub(crate) async fn read_metadata(
    pointer: &str,
    binding: IcebergReadBinding,
) -> Result<TableMetadata, TableLoadError> {
    let io = crate::fs_io::build_file_io_for_location(pointer, binding);
    TableMetadata::read_from(&io, pointer)
        .await
        .map_err(|error| {
            let failure = crate::commit::attempt::before_send_failure(&error);
            match failure.connector_source() {
                Some(source) if source.kind() == ConnectorErrorKind::NotFound => {
                    TableLoadError::Target(invalid(
                        "Iceberg metadata file referenced by Glue does not exist",
                    ))
                }
                Some(source) => TableLoadError::Other(source.clone()),
                None => TableLoadError::Target(crate::catalog::error::map_read_error(&error)),
            }
        })
}
