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

//! Read one admitted catalog, preserving the boundary of each failed listing.

use crate::domain::{
    iceberg_guard::inventory::PublicMvViewCursor, lake_rebuild::current_from_storage_documents,
};
use crate::reconciliation::Metrics;
use crate::storage::NamedViewStorage;
use crate::storage::observe_public_view_storage;
use crate::{
    persistence::documents::MvDocumentError,
    rewrite_index::{Candidate, Coverage},
};
use novarocks_catalog::query_catalog::relation::observe_public_view;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorListNamespacesRequest, ConnectorListingMode,
    ConnectorListingPageSize, ConnectorNamespacePageRequest, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorViewIdentity};
use novarocks_resource_api::stop::StopToken;
use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
    time::Instant,
};

#[derive(Default, Debug)]
struct Calls {
    capabilities: usize,
    namespace_pages: usize,
    view_pages: usize,
    public_views: usize,
    storage_observations: usize,
    current: usize,
}

struct Reader<'a> {
    pin: &'a ConnectorControlPlanningPin,
    stop: StopToken,
    metrics: &'a dyn Metrics,
    calls: Calls,
}

pub(super) async fn scan(
    pin: &ConnectorControlPlanningPin,
    stop: StopToken,
    metrics: &dyn Metrics,
) -> Result<Option<Coverage>, ConnectorError> {
    let start = Instant::now();
    let mut reader = Reader {
        pin,
        stop,
        metrics,
        calls: Calls::default(),
    };
    let result = reader.read().await;
    tracing::info!(catalog=?pin.binding().descriptor().catalog_name, runtime=?pin.control_runtime_id(),
        calls=?reader.calls, elapsed=?start.elapsed(), error=?result.as_ref().err().map(ConnectorError::kind),
        "MV reconciliation catalog observations");
    result
}

fn corrupt(message: &str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::CorruptData, message.to_owned())
}

impl Reader<'_> {
    fn context(&self) -> Result<ConnectorRequestContext, ConnectorError> {
        let context =
            novarocks_query::preparation::request::background_request_context(self.stop.clone())?;
        novarocks_query::preparation::request::validate_request_context_typed(&context)?;
        novarocks_query::preparation::request::context_for_planning_pin_typed(self.pin, context)
    }

    async fn read(&mut self) -> Result<Option<Coverage>, ConnectorError> {
        let Some(views) = self.pin.binding().view_metadata() else {
            return Ok(None);
        };
        let context = self.context()?;
        self.calls.capabilities += 1;
        let capabilities = views.view_capabilities(context).await?;
        if !capabilities.list || !capabilities.load {
            return Ok(None);
        }
        let mut coverage = Coverage::default();
        for namespace in self.namespaces().await? {
            match self.namespace(&namespace).await {
                Ok(part) => {
                    coverage.candidates.extend(part.candidates);
                    coverage.failed_views.extend(part.failed_views);
                }
                Err(error) => {
                    tracing::warn!(catalog=?self.pin.binding().descriptor().catalog_name,?namespace,
                        page_call=self.calls.view_pages,kind=?error.kind(),"MV reconciliation retained namespace");
                    coverage.failed_namespaces.insert(namespace);
                }
            }
        }
        Ok(Some(coverage))
    }

    async fn namespaces(&mut self) -> Result<BTreeSet<Arc<str>>, ConnectorError> {
        let catalog_name = &self.pin.binding().descriptor().catalog_name;
        let mut names = BTreeSet::new();
        let mut tokens = HashSet::new();
        let mut page_token = None;
        loop {
            let context = self.context()?;
            self.calls.namespace_pages += 1;
            let page = self
                .pin
                .binding()
                .metadata()
                .list_namespace_page(ConnectorNamespacePageRequest {
                    listing: ConnectorListNamespacesRequest {
                        catalog_name: catalog_name.clone(),
                        page_size: ConnectorListingPageSize::DEFAULT,
                        context,
                    },
                    page_token,
                })
                .await?;
            for item in page.namespaces {
                if item.catalog_name != *catalog_name
                    || item.namespace.is_empty()
                    || !names.insert(item.namespace)
                {
                    return Err(corrupt("inconsistent namespace inventory"));
                }
            }
            let Some(token) = page.next_page_token else {
                return Ok(names);
            };
            if token.is_empty() || !tokens.insert(token.clone()) {
                return Err(corrupt("invalid namespace continuation"));
            }
            page_token = Some(token);
        }
    }

    async fn namespace(&mut self, name: &str) -> Result<Coverage, ConnectorError> {
        let mut cursor = PublicMvViewCursor::new(name, ConnectorListingMode::Page(None));
        let mut part = Coverage::default();
        while cursor.has_next_page() {
            let context = self.context()?;
            self.calls.view_pages += 1;
            let page = cursor
                .next_page(self.pin, &context)
                .await?
                .expect("pending view page");
            for identity in page {
                match self.candidate(&identity).await {
                    Ok(Some(candidate)) => part.candidates.push(candidate),
                    Ok(None) => {}
                    Err(error) => {
                        self.metrics.skipped_view();
                        let reason = match &error {
                            MvDocumentError::Connector(c) => format!("{:?}", c.kind()),
                            MvDocumentError::KeyedStorage(_) => "storage".into(),
                            MvDocumentError::Codec(_) => "codec".into(),
                            MvDocumentError::Contract(_) => "contract".into(),
                            MvDocumentError::DamagedPublication(_) => "publication".into(),
                            MvDocumentError::Validation(_) => "validation".into(),
                        };
                        tracing::warn!(?identity,%reason,"MV reconciliation retained public name");
                        part.failed_views.insert(identity);
                    }
                }
            }
        }
        Ok(part)
    }

    async fn candidate(
        &mut self,
        identity: &ConnectorViewIdentity,
    ) -> Result<Option<Candidate>, MvDocumentError> {
        let context = self.context()?;
        self.calls.public_views += 1;
        let view = observe_public_view(self.pin, identity.clone(), context, None)
            .await?
            .ok_or_else(|| MvDocumentError::Contract("listed view disappeared".into()))?;
        let context = self.context()?;
        self.calls.storage_observations += 1;
        match observe_public_view_storage(self.pin, &view, context.clone(), None).await? {
            NamedViewStorage::OrdinaryView | NamedViewStorage::Foreign(_) => Ok(None),
            NamedViewStorage::CannotResolve => Err(MvDocumentError::Contract(
                "unresolved storage pointer".into(),
            )),
            NamedViewStorage::Managed {
                original,
                documents,
            } => {
                self.calls.current += 1;
                let current = current_from_storage_documents(
                    self.pin, &original, *documents, &view, context,
                )?;
                Ok(Some(Candidate::from_current(&current)))
            }
        }
    }
}
