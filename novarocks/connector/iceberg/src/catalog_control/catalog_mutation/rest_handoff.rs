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

//! Resolve once under the statement identity. Only the native REST request
//! can publish the change; a later observation of either name proves nothing.
use super::*;
use crate::catalog::catalog_request::CatalogPublicationRequest as Publication;
use crate::rest_protocol::http::RequestContext;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation as Operation, is_private_mv_table_name,
};
use novarocks_failure_types::connector_reason::CatalogDdlFailure;

pub(super) fn ordinary(table: &CatalogTableName) -> Result<(), ConnectorError> {
    if is_private_mv_table_name(&table.name) {
        return Err(unsupported("Cannot transfer materialized view storage"));
    }
    Ok(())
}
// Resolve the parent before listing tables. With case matching enabled
// a listing on a missing parent would obscure the schema diagnostic.
pub(super) async fn require_namespace(
    original: &Original,
    table: &ConnectorTableIdentity,
) -> Result<(), ConnectorError> {
    let runtime = original.connector.runtime();
    let binding = runtime
        .resources()
        .planning_binding()
        .for_request(original.request.context.clone());
    if !runtime
        .novarocks_catalog()
        .namespace_exists_for_read(CatalogNamespaceName::new(table.namespace.clone()), binding)
        .await?
    {
        return Err(ConnectorError::from_domain(
            ConnectorErrorKind::NotFound,
            CatalogDdlFailure::SchemaNotFound(format!(
                "Schema '{}' does not exist",
                table.namespace
            )),
        ));
    }
    Ok(())
}

pub(super) fn missing(table: &CatalogTableName) -> ConnectorError {
    ConnectorError::from_domain(
        ConnectorErrorKind::NotFound,
        CatalogDdlFailure::RelationNotFound(format!("Table '{table}' does not exist")),
    )
}

pub(super) async fn resolve(
    original: &Original,
    table: &ConnectorTableIdentity,
) -> Result<CatalogTableName, ConnectorError> {
    let context = &original.request.context;
    let catalog = original.connector.runtime().novarocks_catalog();
    let rest = catalog
        .rest_view_endpoints()
        .expect("REST catalog was admitted");
    let name = CatalogTableName::new(table.namespace.clone(), table.table.clone());
    let request = RequestContext::from_connector(context);
    let id = catalog
        .listing_admission()
        .run(context, rest.resolve_table(&name, &request))
        .await?;
    Ok(CatalogTableName::discovery(
        id.namespace().as_ref().join("."),
        id.name,
    ))
}

async fn prepare(
    original: &Original,
) -> Result<Option<(CatalogTableName, Publication)>, ConnectorError> {
    let request = &original.request;
    let runtime = original.connector.runtime();
    let context = &request.context;
    context.check_active()?;
    let catalog = runtime.novarocks_catalog();
    let binding = runtime
        .resources()
        .planning_binding()
        .for_request(context.clone());
    let (source, target) = match &request.operation {
        Operation::RenameTable {
            table,
            target,
            if_exists,
        } => {
            let source = resolve(original, table).await?;
            ordinary(&source)?;
            if !catalog
                .table_exists_for_read(source.clone(), binding.clone())
                .await?
            {
                if *if_exists {
                    return Ok(None);
                }
                return Err(missing(&source));
            }
            // A broken catalog entry is not a transferable Iceberg table.
            let loaded = catalog
                .load_table_for_read(source.clone(), binding.clone())
                .await?;
            original.retain_table(OriginalTable::Catalog(loaded));
            (Some(source), target)
        }
        Operation::RegisterTable { table, .. } => (None, table),
        _ => unreachable!("REST rename or register"),
    };
    require_namespace(original, target).await?;
    let destination = resolve(original, target).await?;
    ordinary(&destination)?;
    let rest = catalog.rest_view_endpoints().expect("REST handoff");
    if catalog
        .table_exists_for_read(destination.clone(), binding.clone())
        .await?
        || (rest
            .view_capabilities(&RequestContext::from_connector(context))
            .await?
            .load
            && catalog
                .view_exists_for_request(destination.clone(), context.clone())
                .await?)
    {
        return Err(ConnectorError::from_domain(
            ConnectorErrorKind::InvalidRequest,
            CatalogDdlFailure::RelationAlreadyExists(format!(
                "Table '{destination}' already exists"
            )),
        ));
    }
    context.check_active()?;
    let publication = if let Some(source) = source {
        Publication::RenameTable {
            source,
            destination: destination.clone(),
        }
    } else {
        let Operation::RegisterTable {
            table_location,
            metadata_file_name,
            metadata_location,
            ..
        } = &request.operation
        else {
            unreachable!()
        };
        let selected = crate::catalog_control::registration::load(
            table_location,
            metadata_file_name.as_deref(),
            metadata_location.as_deref(),
            &binding,
            context,
            &catalog.listing_admission(),
        )
        .await?;
        Publication::RegisterTable {
            table: destination.clone(),
            pointer: selected.pointer,
            uuid: selected.metadata.uuid(),
        }
    };
    Ok(Some((destination, publication)))
}

pub(super) async fn execute(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
) -> Result<Outcome, ConnectorError> {
    let connector = &original.connector;
    let runtime = connector.runtime();
    let request = &original.request;
    let seed = receipt(connector, request.operation_id, request.operation.kind())?;
    let prepared = runtime
        .resources()
        .catalog_runtime()
        .observe_preparation_async(prepare(original), |error| {
            ConnectorMutationFailure::from_connector(error.clone())
        })
        .await;
    let (table, publication) = match prepared {
        Err(error) => return Ok(known_uncommitted(error)),
        Ok(None) => {
            receiving.record_needed_committed(
                ExternalMutationEffect::NoOp,
                &seed,
                &ExternalMutationFinalization::Complete,
            )?;
            return Ok(Outcome::KnownCommitted {
                effect: ExternalMutationEffect::NoOp,
                receipt: seed,
                finalization: ExternalMutationFinalization::Complete,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
        Ok(Some(value)) => value,
    };
    let frozen = match runtime
        .novarocks_catalog()
        .freeze_catalog_request(publication, request.operation_id.to_bytes())
    {
        Ok(frozen) => frozen,
        Err(error) => return Ok(known_uncommitted(invalid(error.to_string()))),
    };
    let external = evidence(
        connector,
        request.operation_id,
        request.operation.kind(),
        IcebergMutationEvidenceTarget::Table {
            namespace: table.namespace.to_string(),
            table: table.name.to_string(),
            should_exist: true,
            before_uuid: None,
        },
    )?;
    let result = publish_catalog_request(
        original,
        receiving,
        frozen,
        external,
        PublicationReceipts::same(seed),
        None,
    )
    .await;
    runtime
        .control_state()
        .invalidate_table_cache(&table.namespace, &table.name);
    if let Operation::RenameTable { table: source, .. } = &request.operation {
        runtime
            .control_state()
            .invalidate_table_cache(&source.namespace, &source.table);
    }
    result
}
