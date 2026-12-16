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

use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorTableMetadata, KeyedDocumentView,
};
use novarocks_connector_types::ConnectorCurrentView;
use novarocks_mv::persistence::{
    documents::MvDocumentError, keyed_documents::MvKeyedObservedCurrentDocuments,
};
use novarocks_mv::readiness::{
    MvCurrentProjectionRequest, MvKeyedCurrentProjectionSource, MvProjectionError,
    MvProjectionErrorKind,
};

pub(crate) fn current_for_observed_storage(
    planning: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    public: &novarocks_connector_types::ConnectorCurrentView,
    context: ConnectorRequestContext,
) -> Result<
    novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    MvDocumentError,
> {
    let view = named_document_view(planning, metadata, context.clone())?.ok_or_else(|| {
        MvDocumentError::Contract("Materialized view storage has no managed binding".into())
    })?;
    current_from_storage_documents(planning, metadata, view, public, context)
}

/// Resolve a previously classified managed object from its original metadata.
pub(crate) fn current_from_storage_documents(
    planning: &ConnectorControlPlanningPin,
    metadata: &ConnectorTableMetadata,
    view: KeyedDocumentView,
    public: &ConnectorCurrentView,
    context: ConnectorRequestContext,
) -> Result<MvKeyedObservedCurrentDocuments, MvDocumentError> {
    let catalog = planning.binding().catalog_handle()?.clone();
    let context = crate::connector::context_for_planning_pin_typed(planning, context)?;
    let storage = planning.derive_document_storage_lease()?;
    if metadata.identity != view.table || storage.owner() != &view.owner {
        return Err(MvDocumentError::Contract(
            "MV publication history and documents belong to different table observations".into(),
        ));
    }
    novarocks_mv::persistence::keyed_documents::resolve_current_view_documents_with_history(
        view,
        catalog,
        public,
        |snapshot| storage.project_keyed_snapshot(metadata, snapshot, true, context.clone()),
    )
}

pub(crate) async fn reread_view_storage(
    storage: &novarocks_connector_api::connector::ConnectorDocumentStorage,
    request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    public: &novarocks_connector_types::ConnectorCurrentView,
) -> Result<
    novarocks_mv::persistence::keyed_documents::MvKeyedObservedCurrentDocuments,
    MvDocumentError,
> {
    let catalog = request.catalog_handle.clone();
    let observed = storage.observe_mv_publication_async(request).await?;
    if observed.snapshot_path.is_empty() {
        return novarocks_mv::persistence::keyed_documents::resolve_current_view_documents(
            observed.view,
            catalog,
            public,
        );
    }
    let mut snapshots = observed.snapshot_path.into_iter();
    novarocks_mv::persistence::keyed_documents::resolve_current_view_documents_with_history(
        observed.view,
        catalog,
        public,
        |id| {
            Ok(snapshots
                .next()
                .filter(|snapshot| snapshot.snapshot_id == id))
        },
    )
}

pub(crate) fn named_document_view(
    planning: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<Option<novarocks_connector_api::connector::KeyedDocumentView>, MvDocumentError> {
    use novarocks_mv::persistence::keyed_documents::MV_DOCUMENT_OWNER;

    let context = crate::connector::context_for_planning_pin_typed(planning, context)?;
    let documents = planning.derive_document_storage_lease()?;
    let view = documents.project_keyed_documents_from_observed(metadata, context)?;
    Ok(view.roots.contains_key(MV_DOCUMENT_OWNER).then_some(view))
}

/// Re-read the exact object under the original planning pin only on a cache miss.
pub(crate) struct IdentityObservation {
    pub(crate) planning: ConnectorControlPlanningPin,
    pub(crate) public: std::sync::Arc<ConnectorCurrentView>,
    pub(crate) target: novarocks_mv::management::ManagedMvTarget,
}

#[async_trait::async_trait]
impl MvKeyedCurrentProjectionSource for IdentityObservation {
    async fn observe_current_keyed(
        &self,
        request: MvCurrentProjectionRequest,
    ) -> Result<MvKeyedObservedCurrentDocuments, MvProjectionError> {
        let conflict = || {
            MvProjectionError::new(
                MvProjectionErrorKind::SourceConflict,
                "MV identity changed during cold observation",
            )
        };
        if request.catalog() != self.target.catalog()
            || self
                .planning
                .binding()
                .catalog_handle()
                .map_err(MvDocumentError::from)?
                != self.target.catalog()
        {
            return Err(conflict());
        }
        let context = crate::connector::context_for_planning_pin_typed(
            &self.planning,
            request.context().clone(),
        )
        .map_err(MvDocumentError::from)?;
        let documents = self
            .planning
            .derive_document_storage_lease()
            .map_err(MvDocumentError::from)?;
        let keyed = super::staged_create::keyed_request(
            &documents,
            self.target.table().clone(),
            self.target.object_id().clone(),
            context,
        );
        let observed = reread_view_storage(&documents, keyed, &self.public).await?;
        if observed.management_target != self.target {
            return Err(conflict());
        }
        Ok(observed)
    }
}
