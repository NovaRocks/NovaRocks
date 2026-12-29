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

//! Only a selected dependency column needs namespace observations. Match
//! both the public view and its storage object against the persisted edge.
use crate::domain::iceberg_guard::inventory::PublicMvViewCursor;
use crate::persistence::codec::BindingDocument;
use crate::storage::{NamedViewStorage, observe_public_view_storage};
use novarocks_catalog::query_catalog::relation::observe_public_view;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorObjectKind};
use novarocks_query::system_tables::{PinnedCatalogListing, SystemTableError};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub fn system_mv_document_error(
    error: crate::persistence::documents::MvDocumentError,
) -> SystemTableError {
    use crate::persistence::documents::MvDocumentError;
    use novarocks_connector_api::connector::KeyedDocumentReadError;

    match error {
        MvDocumentError::Connector(error)
        | MvDocumentError::KeyedStorage(KeyedDocumentReadError::Invalid(error)) => error.into(),
        error => ConnectorError::new(ConnectorErrorKind::CorruptData, error.to_string()).into(),
    }
}

pub fn unavailable_inventory_storage(error: &SystemTableError) -> bool {
    matches!(error, SystemTableError::Connector(cause) if matches!(cause.kind(),
        ConnectorErrorKind::NotFound | ConnectorErrorKind::Unsupported |
        ConnectorErrorKind::PermissionDenied | ConnectorErrorKind::Unavailable))
}

pub fn unavailable_view_inventory_item(kind: ConnectorErrorKind) -> bool {
    matches!(
        kind,
        ConnectorErrorKind::CorruptData
            | ConnectorErrorKind::NotFound
            | ConnectorErrorKind::Unsupported
            | ConnectorErrorKind::PermissionDenied
            | ConnectorErrorKind::Unavailable
    )
}

type UpstreamViewStorage = BTreeMap<[u8; 16], String>;

fn upstream_view_storage(
    binding: &BindingDocument,
) -> Result<BTreeMap<(String, String), UpstreamViewStorage>, SystemTableError> {
    let mut namespaces = BTreeMap::<_, UpstreamViewStorage>::new();
    for dependency in binding.dependencies.iter().filter(|view| view.materialized) {
        let [schema] = dependency.namespace.as_slice() else {
            continue;
        };
        let Some((uuid, _)) = dependency.iceberg_version else {
            continue;
        };
        namespaces
            .entry((dependency.catalog.clone(), schema.clone()))
            .or_default()
            .insert(uuid, dependency.name.clone());
    }
    Ok(namespaces)
}

pub struct InventoryDependencies(BTreeMap<(String, String), UpstreamViewStorage>);
impl InventoryDependencies {
    pub fn from_binding(binding: &BindingDocument) -> Result<Self, SystemTableError> {
        upstream_view_storage(binding).map(Self)
    }
    pub async fn resolve(
        self,
        mut open: impl FnMut(
            &str,
        ) -> Result<
            (Arc<PinnedCatalogListing>, ConnectorRequestContext),
            SystemTableError,
        > + Send,
    ) -> Result<Vec<String>, SystemTableError> {
        let mut names = BTreeSet::new();
        for ((catalog, schema), expected) in self.0 {
            let (pin, context) = open(&catalog)?;
            upstream_names_in_namespace(&pin, context, &catalog, &schema, expected, &mut names)
                .await?;
        }
        Ok(names.into_iter().collect())
    }
}
async fn upstream_names_in_namespace(
    pin: &PinnedCatalogListing,
    context: ConnectorRequestContext,
    catalog: &str,
    schema: &str,
    mut expected: UpstreamViewStorage,
    names: &mut BTreeSet<String>,
) -> Result<(), SystemTableError> {
    let mut views = PublicMvViewCursor::new(
        schema,
        novarocks_connector_api::connector::ConnectorListingMode::Page(None),
    );
    while !expected.is_empty() {
        let identity = match views.next(pin.pin(), &context).await {
            Ok(Some(identity)) => identity,
            Ok(None) => return Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    ConnectorErrorKind::Unsupported | ConnectorErrorKind::NotFound
                ) =>
            {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        let public = match observe_public_view(pin.pin(), identity, context.clone(), None).await {
            Ok(Some(public)) => public,
            Ok(None) => continue,
            Err(error) if unavailable_view_inventory_item(error.kind()) => continue,
            Err(error) => return Err(error.into()),
        };
        let ConnectorObjectKind::MaterializedView { storage_table } = &public.kind else {
            continue;
        };
        if !expected
            .get(&public.version.uuid)
            .is_some_and(|name| name == public.identity.view.as_ref())
        {
            continue;
        }
        if public.metadata.is_err()
            || storage_table.catalog.is_some()
            || !matches!(storage_table.namespace.as_ref(), [name] if name.as_ref() == schema)
        {
            continue;
        }
        match observe_public_view_storage(pin.pin(), &public, context.clone(), None).await {
            Ok(NamedViewStorage::Managed { .. }) => {
                names.insert(format!("{catalog}.{schema}.{}", public.identity.view));
                expected.remove(&public.version.uuid);
            }
            Ok(_) => {}
            Err(error) => {
                let error = system_mv_document_error(error);
                if !matches!(&error, SystemTableError::Connector(error) if unavailable_view_inventory_item(error.kind()))
                {
                    return Err(error);
                }
            }
        }
    }
    Ok(())
}
