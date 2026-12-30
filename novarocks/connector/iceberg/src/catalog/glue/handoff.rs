// SPDX-License-Identifier: Apache-2.0
//! Catalog-only operations on a pointer that may also be registered elsewhere.
//! A later GetTable can diagnose a lost reply but cannot attribute a create.

use super::{GlueClient, client::Failure, publication, read};
use crate::catalog::{
    CatalogTableName,
    publication_send::{CatalogHandoff, CatalogSendCompletion},
    transaction::CommitProof,
};
use crate::commit::attempt::observation::CatalogSendEvidence as Evidence;
use aws_sdk_glue::types::{Table, TableInput};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

pub(crate) struct Action {
    pub table: CatalogTableName,
    pub pointer: Option<String>,
    pub input: Option<Box<TableInput>>,
}

impl Action {
    pub(crate) fn create(table: CatalogTableName, input: TableInput) -> Self {
        let pointer = input
            .parameters()
            .and_then(|p| p.get("metadata_location"))
            .cloned();
        Self {
            table,
            pointer,
            input: Some(Box::new(input)),
        }
    }

    pub(crate) fn remove(table: CatalogTableName, pointer: Option<String>) -> Self {
        Self {
            table,
            pointer,
            input: None,
        }
    }

    // The SDK retry layer is off. call(false) only retries definite rejections,
    // never a possibly applied request, even on a throttle after a disconnect.
    async fn issue(&self, client: &GlueClient) -> Result<(), Failure> {
        let table = &self.table;
        if let Some(input) = &self.input {
            client
                .call(false, || {
                    client
                        .sdk
                        .create_table()
                        .set_catalog_id(client.catalog_id())
                        .database_name(table.namespace.as_ref())
                        .table_input(input.as_ref().clone())
                        .send()
                })
                .await?;
        } else {
            client
                .call(false, || {
                    client
                        .sdk
                        .delete_table()
                        .set_catalog_id(client.catalog_id())
                        .database_name(table.namespace.as_ref())
                        .name(table.name.as_ref())
                        .send()
                })
                .await?;
        }
        Ok(())
    }

    pub(super) async fn send(
        self,
        client: &GlueClient,
        handoff: CatalogHandoff,
    ) -> CatalogSendCompletion {
        if let Err(error) = handoff.authorize() {
            return publication::not_sent(error);
        }
        let result = match self.issue(client).await {
            Ok(()) => Evidence::Applied {
                proof: CommitProof::applied(None),
            },
            Err(error) => publication::rejected(error),
        };
        CatalogSendCompletion::evidence(result)
    }
}

pub(super) fn missing(
    error: ConnectorError,
    table: &CatalogTableName,
    schema: bool,
) -> ConnectorError {
    use novarocks_failure_types::connector_reason::CatalogDdlFailure;
    if error.kind() != ConnectorErrorKind::NotFound {
        return error;
    }
    let cause = if schema {
        CatalogDdlFailure::SchemaNotFound(format!("Schema '{}' does not exist", table.namespace))
    } else {
        CatalogDdlFailure::RelationNotFound(format!("Table '{table}' does not exist"))
    };
    ConnectorError::from_domain(ConnectorErrorKind::NotFound, cause).with_public_failure_detail()
}

pub(crate) fn ordinary(record: &Table) -> Result<(), ConnectorError> {
    if !read::is_iceberg(record)
        || record.parameters().is_some_and(|p| {
            p.keys().any(|key| {
                key.starts_with("novarocks.mv") || key.starts_with("novarocks.aggregate")
            })
        })
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "Glue object is not an ordinary Iceberg base table",
        ));
    }
    Ok(())
}

pub(crate) fn observed(
    result: &Result<Table, ConnectorError>,
    pointer: Option<&str>,
) -> &'static str {
    match result {
        Ok(record)
            if ordinary(record).is_ok()
                && pointer.is_some()
                && read::metadata_location(record) == pointer =>
        {
            "same pointer"
        }
        Ok(_) => "different or unverified object",
        Err(error) if error.kind() == ConnectorErrorKind::NotFound => "absent",
        Err(_) => "unavailable",
    }
}

impl super::GlueCatalog {
    pub(crate) async fn observe_handoff(
        &self,
        ctx: &novarocks_connector_api::connector::ConnectorRequestContext,
        table: &CatalogTableName,
        pointer: Option<&str>,
    ) -> &'static str {
        let result = self
            .selected(ctx, self.client.get_table(&table.namespace, &table.name))
            .await;
        observed(&result, pointer)
    }
}

#[cfg(test)]
mod tests;
