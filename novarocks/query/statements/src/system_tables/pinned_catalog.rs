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

//! Typed catalog listings fenced by one statement-selected generation.
use super::MetadataNames;
use crate::system_tables::SystemTableError;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorListNamespacesRequest, ConnectorListTablesRequest,
    ConnectorListViewsRequest, ConnectorListingPageSize, ConnectorMetadataCpuPort,
    ConnectorNamespaceRequest, ConnectorOperationControl, ConnectorRequestContext,
    ConnectorTableRequest, ConnectorTableResolution, ConnectorViewRequest, DiscoveredRelation,
    DiscoveryProjection, DiscoveryRelationKind, DiscoveryViewDomainUnavailable,
};
use novarocks_connector_types::ConnectorViewIdentity;
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorNamespaceIdentity, ConnectorTableIdentity,
};
use novarocks_query_results::ResultWindowAlias;
use std::sync::Arc;

pub struct PinnedCatalogListing {
    pin: ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
}
impl PinnedCatalogListing {
    pub fn new(
        pin: ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        let context = crate::preparation::request::context_for_planning_pin_typed(&pin, context)?;
        Ok(Self { pin, context })
    }
    pub fn pin(&self) -> &ConnectorControlPlanningPin {
        &self.pin
    }
    fn namespace(&self, name: &str) -> ConnectorNamespaceIdentity {
        ConnectorNamespaceIdentity {
            catalog_name: self.pin.binding().descriptor().catalog_name.clone(),
            namespace: name.into(),
        }
    }
    pub async fn schema_names(
        &self,
        window: &ResultWindowAlias,
    ) -> Result<MetadataNames, SystemTableError> {
        let catalog_name = self.pin.binding().descriptor().catalog_name.clone();
        let namespaces = self
            .pin
            .binding()
            .metadata()
            .list_namespaces_async(ConnectorListNamespacesRequest {
                catalog_name: catalog_name.clone(),
                page_size: ConnectorListingPageSize::DEFAULT,
                context: self.context.clone(),
            })
            .await?;
        if namespaces
            .iter()
            .any(|namespace| namespace.catalog_name != catalog_name)
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "system namespace listing returned another catalog identity",
            )
            .into());
        }
        MetadataNames::copy(window, &self.context, || {
            namespaces
                .iter()
                .map(|namespace| namespace.namespace.as_ref())
        })
    }
    pub async fn schema_exists(&self, schema: &str) -> Result<bool, ConnectorError> {
        self.pin
            .binding()
            .metadata()
            .namespace_exists_async(ConnectorNamespaceRequest {
                namespace: self.namespace(schema),
                context: self.context.clone(),
            })
            .await
    }
    pub async fn list_relations(
        &self,
        schemas: Vec<String>,
        listing: novarocks_connector_api::connector::RelationListing,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<Option<Vec<novarocks_connector_api::connector::ListedRelation>>, ConnectorError>
    {
        self.context.check_active()?;
        let namespaces = schemas.iter().map(|name| self.namespace(name)).collect();
        let listed = self
            .pin
            .binding()
            .metadata()
            .list_relations_async(namespaces, cpu, listing, self.context.clone())
            .await?;
        self.context.check_active()?;
        if let Some(entries) = &listed {
            let allowed = schemas
                .iter()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>();
            let expected = &self.pin.binding().descriptor().catalog_name;
            if entries.iter().any(|e| {
                &e.identity.catalog_name != expected
                    || !allowed.contains(e.identity.namespace.as_ref())
            }) {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "system relation listing returned an unrequested namespace",
                ));
            }
        }
        Ok(listed)
    }

    pub async fn discover_listed_relation(
        &self,
        entry: novarocks_connector_api::connector::ListedRelation,
        projection: DiscoveryProjection,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<Option<DiscoveredRelation>, ConnectorError> {
        self.context.check_active()?;
        let request = ConnectorTableRequest {
            table: entry.identity.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context: self.context.clone(),
        };
        let observed = entry.columns.ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Listed table has no column observation",
            )
        })?;
        let result = self
            .pin
            .binding()
            .metadata()
            .discover_listed_table_async(request, observed, projection, cpu)
            .await?;
        Self::check_discovery(result, &entry.identity, DiscoveryRelationKind::Table)
    }

    pub async fn prefetch_table_columns(
        &self,
        schema: &str,
        tables: Vec<String>,
    ) -> Result<(), ConnectorError> {
        self.pin
            .binding()
            .metadata()
            .prefetch_table_columns(
                ConnectorListTablesRequest {
                    namespace: self.namespace(schema),
                    page_size: ConnectorListingPageSize::DEFAULT,
                    context: self.context.clone(),
                },
                tables,
            )
            .await
    }
    pub async fn table_names(
        &self,
        schema: &str,
        window: &ResultWindowAlias,
    ) -> Result<MetadataNames, SystemTableError> {
        let namespace = self.namespace(schema);
        let tables = self
            .pin
            .binding()
            .metadata()
            .list_tables_async(ConnectorListTablesRequest {
                namespace: namespace.clone(),
                page_size: ConnectorListingPageSize::DEFAULT,
                context: self.context.clone(),
            })
            .await?;
        if tables.iter().any(|table| {
            table.catalog_name != namespace.catalog_name || table.namespace != namespace.namespace
        }) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "system table listing returned another namespace identity",
            )
            .into());
        }
        MetadataNames::copy(window, &self.context, || {
            tables.iter().map(|table| table.table.as_ref())
        })
    }
    pub fn supports_discovery(&self) -> bool {
        self.pin.binding().metadata().supports_table_discovery()
    }

    pub fn can_probe_discovery_name(&self, name: &str) -> bool {
        let metadata = self.pin.binding().metadata();
        !metadata.supports_table_discovery() || metadata.can_probe_discovery_name(name)
    }

    /// Observe a requested object under the same pin used for discovery.
    /// A previously listed object stays in that domain if it disappears.
    pub async fn discover_relation(
        &self,
        schema: &str,
        name: &str,
        kind: Option<DiscoveryRelationKind>,
        projection: DiscoveryProjection,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<Option<DiscoveredRelation>, ConnectorError> {
        self.context.original_operation_control().check_active()?;
        let identity = ConnectorTableIdentity {
            catalog_name: self.pin.binding().descriptor().catalog_name.clone(),
            namespace: schema.into(),
            table: name.into(),
        };
        if kind != Some(DiscoveryRelationKind::View) {
            let observed = self
                .pin
                .binding()
                .metadata()
                .discover_table_async(
                    ConnectorTableRequest {
                        table: identity.clone(),
                        resolution: ConnectorTableResolution::StrictBaseTable,
                        context: self.context.clone(),
                    },
                    projection,
                    Arc::clone(&cpu),
                )
                .await;
            match observed {
                Ok(observed) => {
                    return Self::check_discovery(
                        observed,
                        &identity,
                        DiscoveryRelationKind::Table,
                    );
                }
                Err(error) if error.kind() == ConnectorErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        if kind == Some(DiscoveryRelationKind::Table) {
            return Ok(None);
        }
        let Some(capability) = self.pin.binding().view_metadata() else {
            return Ok(None);
        };
        let observed = capability
            .discover_view_async(
                ConnectorViewRequest {
                    view: ConnectorViewIdentity {
                        catalog_name: identity.catalog_name.clone(),
                        namespace: identity.namespace.clone(),
                        view: identity.table.clone(),
                    },
                    context: self.context.clone(),
                },
                projection,
                cpu,
            )
            .await;
        match observed {
            Ok(observed) => Self::check_discovery(observed, &identity, DiscoveryRelationKind::View),
            Err(error)
                if error.kind() == ConnectorErrorKind::NotFound
                    || DiscoveryViewDomainUnavailable::is_reported(&error) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    fn check_discovery(
        observed: DiscoveredRelation,
        expected: &ConnectorTableIdentity,
        kind: DiscoveryRelationKind,
    ) -> Result<Option<DiscoveredRelation>, ConnectorError> {
        if &observed.identity != expected || observed.kind != kind {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "system discovery returned another relation identity",
            ));
        }
        Ok(Some(observed))
    }

    pub async fn view_names(
        &self,
        schema: &str,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
        window: &ResultWindowAlias,
    ) -> Result<MetadataNames, SystemTableError> {
        let namespace = self.namespace(schema);
        let capability = self.pin.binding().view_metadata().ok_or_else(|| {
            ConnectorError::from_domain(
                ConnectorErrorKind::Unsupported,
                DiscoveryViewDomainUnavailable("list_views"),
            )
        })?;
        let views = capability
            .list_views_async(
                ConnectorListViewsRequest {
                    namespace: namespace.clone(),
                    page_size: ConnectorListingPageSize::DEFAULT,
                    context: self.context.clone(),
                },
                cpu,
            )
            .await?;
        if views.iter().any(|view| {
            view.catalog_name != namespace.catalog_name || view.namespace != namespace.namespace
        }) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "system view listing returned another namespace identity",
            )
            .into());
        }
        MetadataNames::copy(window, &self.context, || {
            views.iter().map(|view| view.view.as_ref())
        })
    }
}
