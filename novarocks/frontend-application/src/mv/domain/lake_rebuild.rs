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

//! Exact named materialized-view Current projection.
//!
//! Design: ADR-0282 (docs/adr/ADR-0282-materialized-view-mutations-use-lake-evidence.md)

use novarocks_mv_application::persistence::{
    documents::MvDocumentError, keyed_documents::MvKeyedObservedCurrentDocuments,
};
use novarocks_mv_application::product::MvTarget;
use novarocks_mv_application::readiness::{
    MvCurrentProjectionRequest, MvKeyedReadOnlyCurrentProjectionSource, MvProjectionError,
    MvProjectionErrorKind,
};
#[cfg(test)]
use novarocks_spi::connector::{ConnectorError, ConnectorErrorKind};
use novarocks_spi::connector::{ConnectorRequestContext, ConnectorTableIdentity};

#[cfg(test)]
pub(crate) fn current_from_named_table(
    planning: &novarocks_spi::connector::ConnectorControlPlanningPin,
    metadata: &novarocks_spi::connector::ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<
    novarocks_mv_application::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    MvDocumentError,
> {
    use novarocks_mv_application::persistence::keyed_documents::resolve_current_keyed_documents;
    let Some(view) = named_document_view(planning, metadata, context)? else {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            format!(
                "{}.{}.{} is not a materialized view",
                metadata.identity.instance_id.as_str(),
                metadata.identity.namespace,
                metadata.identity.table
            ),
        )
        .into());
    };
    let catalog = planning.binding().catalog_handle()?.clone();
    resolve_current_keyed_documents(view, catalog)
}

pub(crate) fn current_for_observed_storage(
    planning: &novarocks_spi::connector::ConnectorControlPlanningPin,
    metadata: &novarocks_spi::connector::ConnectorTableMetadata,
    public: &novarocks_spi::connector::ConnectorCurrentView,
    context: ConnectorRequestContext,
) -> Result<
    novarocks_mv_application::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    MvDocumentError,
> {
    let view = named_document_view(planning, metadata, context)?.ok_or_else(|| {
        MvDocumentError::Contract("Materialized view storage has no managed binding".into())
    })?;
    let catalog = planning.binding().catalog_handle()?.clone();
    novarocks_mv_application::persistence::keyed_documents::resolve_current_view_documents(
        view, catalog, public,
    )
}

pub(crate) async fn reread_view_storage(
    storage: &novarocks_spi::connector::ConnectorDocumentStorage,
    request: novarocks_spi::connector::KeyedDocumentObservationRequest,
    public: &novarocks_spi::connector::ConnectorCurrentView,
) -> Result<
    novarocks_mv_application::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    MvDocumentError,
> {
    let catalog = request.catalog_handle.clone();
    let view = storage.observe_keyed_documents_async(request).await?;
    novarocks_mv_application::persistence::keyed_documents::resolve_current_view_documents(
        view, catalog, public,
    )
}

pub(crate) fn named_document_view(
    planning: &novarocks_spi::connector::ConnectorControlPlanningPin,
    metadata: &novarocks_spi::connector::ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<Option<novarocks_spi::connector::KeyedDocumentView>, MvDocumentError> {
    use novarocks_mv_application::persistence::keyed_documents::MV_DOCUMENT_OWNER;

    let context = crate::connector::context_for_planning_pin_typed(planning, context)?;
    let documents = planning.derive_document_storage_lease()?;
    let view = documents.project_keyed_documents_from_observed(metadata, context)?;
    Ok(view.roots.contains_key(MV_DOCUMENT_OWNER).then_some(view))
}

pub(crate) struct NamedCurrent(pub(crate) MvKeyedObservedCurrentDocuments);

#[async_trait::async_trait]
impl MvKeyedReadOnlyCurrentProjectionSource for NamedCurrent {
    async fn observe_current_keyed_read_only(
        &self,
        request: MvCurrentProjectionRequest,
    ) -> Result<
        novarocks_mv_application::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
        MvProjectionError,
    > {
        if request.catalog() != self.0.management_target.catalog()
            || request.target() != &canonical_target(&self.0.view.table)
        {
            return Err(MvProjectionError::new(
                MvProjectionErrorKind::SourceConflict,
                "named MV Current differs from the requested catalog and table",
            ));
        }
        Ok(self.0.clone())
    }
}

fn canonical_target(table: &ConnectorTableIdentity) -> MvTarget {
    MvTarget::from_parts(
        Some(table.instance_id.as_str()),
        &table.namespace,
        &table.table,
    )
}
