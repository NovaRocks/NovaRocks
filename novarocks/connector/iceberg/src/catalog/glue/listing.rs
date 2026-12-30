// SPDX-License-Identifier: Apache-2.0

use super::{GlueClient, projection, read};
use crate::catalog::{
    CatalogListedColumns, CatalogListedRelation, CatalogTableName, delegate::sorted_unique,
};
use aws_sdk_glue::types::Table;
use futures::{StreamExt, TryStreamExt, stream};
use novarocks_connector_api::connector::{
    ConnectorListingCollector, ConnectorListingPageSize, ListedRelationKind,
    is_private_mv_table_name,
};
use novarocks_connector_types::ConnectorError;
use std::sync::Arc;

// Glue GetDatabases and GetTables both cap MaxResults at 100.
fn page_size(bound: ConnectorListingPageSize) -> ConnectorListingPageSize {
    ConnectorListingPageSize::new(bound.get().min(100)).expect("positive Glue page size")
}

fn kind(table: &Table) -> ListedRelationKind {
    match table.table_type() {
        Some("MATERIALIZED_VIEW") => ListedRelationKind::MaterializedView,
        Some("VIRTUAL_VIEW")
            if table
                .parameters()
                .and_then(|p| p.get("comment"))
                .is_some_and(|v| v == "Presto Materialized View") =>
        {
            ListedRelationKind::MaterializedView
        }
        Some("VIRTUAL_VIEW") => ListedRelationKind::View,
        _ if read::is_iceberg(table) => ListedRelationKind::Table,
        _ => ListedRelationKind::ForeignTable,
    }
}

impl GlueClient {
    pub(super) async fn databases(
        &self,
        bound: ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        let mut collector = ConnectorListingCollector::new(page_size(bound))?;
        loop {
            let page = self
                .call(true, || {
                    self.sdk
                        .get_databases()
                        .set_catalog_id(self.catalog_id())
                        .max_results(collector.page_size().get() as i32)
                        .set_next_token(collector.continuation_token().map(str::to_owned))
                        .send()
                })
                .await?;
            collector.accept_page(
                page.database_list.into_iter().map(|db| db.name).collect(),
                page.next_token,
            )?;
            if collector.continuation_token().is_none() {
                return Ok(sorted_unique(collector.finish()?));
            }
        }
    }

    async fn tables<T: AsRef<str>>(
        &self,
        database: &str,
        bound: ConnectorListingPageSize,
        display: bool,
        project: impl Fn(Table) -> T,
    ) -> Result<Vec<T>, ConnectorError> {
        let mut collector = ConnectorListingCollector::new(page_size(bound))?;
        loop {
            let result = self
                .call(true, || {
                    self.sdk
                        .get_tables()
                        .set_catalog_id(self.catalog_id())
                        .database_name(database)
                        .max_results(collector.page_size().get() as i32)
                        .set_next_token(collector.continuation_token().map(str::to_owned))
                        .send()
                })
                .await;
            let page = match result {
                Ok(page) => page,
                Err(failure)
                    if display
                        && matches!(
                            failure.code.as_str(),
                            "EntityNotFoundException" | "AccessDeniedException"
                        ) =>
                {
                    if failure.code == "AccessDeniedException" && !collector.is_empty() {
                        tracing::warn!(database, "Glue denied a subsequent GetTables page");
                    }
                    collector.accept_page(Vec::new(), None)?;
                    return collector.finish();
                }
                Err(failure) if display => {
                    return Err(ConnectorError::from(failure).map_message(|cause| {
                        format!("ICEBERG_CATALOG_ERROR: GetTables failed: {cause}")
                    }));
                }
                Err(failure) => return Err(failure.into()),
            };
            if page
                .table_list()
                .iter()
                .any(|table| table.database_name().is_some_and(|d| d != database))
            {
                return Err(read::invalid("Glue returned a table from another database"));
            }
            collector.accept_page(
                page.table_list
                    .unwrap_or_default()
                    .into_iter()
                    .map(&project)
                    .collect(),
                page.next_token,
            )?;
            if collector.continuation_token().is_none() {
                return collector.finish();
            }
        }
    }

    pub(super) async fn table_names(
        &self,
        database: &str,
        bound: ConnectorListingPageSize,
        display: bool,
    ) -> Result<Vec<String>, ConnectorError> {
        self.tables(database, bound, display, |table| table.name)
            .await
            .map(sorted_unique)
    }

    async fn discover_database(
        &self,
        database: Arc<str>,
        columns: bool,
    ) -> Result<Vec<CatalogListedRelation>, ConnectorError> {
        self.tables(
            &database,
            ConnectorListingPageSize::DEFAULT,
            true,
            |table| {
                let kind = kind(&table);
                let columns = (columns
                    && kind == ListedRelationKind::Table
                    && !is_private_mv_table_name(table.name()))
                .then(|| CatalogListedColumns {
                    pointer: read::metadata_location(&table).map(str::to_owned),
                    cached: projection::cached_columns(&table, self.settings.cache_metadata),
                });
                CatalogListedRelation {
                    table: CatalogTableName::discovery(Arc::clone(&database), table.name),
                    kind,
                    columns,
                }
            },
        )
        .await
    }

    pub(super) async fn discover(
        &self,
        schemas: Vec<Arc<str>>,
        columns: bool,
    ) -> Result<Vec<CatalogListedRelation>, ConnectorError> {
        let concurrency = if columns {
            1
        } else {
            self.settings.parallelism
        };
        let mut entries = stream::iter(
            schemas
                .into_iter()
                .map(|db| self.discover_database(db, columns)),
        )
        .buffer_unordered(concurrency)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        entries.retain(|entry| !is_private_mv_table_name(&entry.table.name));
        entries.sort_unstable_by(|a, b| {
            (&a.table.namespace, &a.table.name).cmp(&(&b.table.namespace, &b.table.name))
        });
        entries.dedup_by(|a, b| a.table == b.table);
        Ok(entries)
    }
}

impl AsRef<str> for CatalogListedRelation {
    fn as_ref(&self) -> &str {
        &self.table.name
    }
}

#[cfg(test)]
mod tests;
