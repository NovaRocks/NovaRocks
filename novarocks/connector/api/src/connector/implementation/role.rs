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

//! Role-local connector factory contracts.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::connector::{
    CatalogName, CatalogProperties, ConnectorMaterializationError, ConnectorName,
    MaterializationContext, NormalizedCatalogProperties,
};

use crate::connector::{ConnectorControlRoleBinding, ConnectorExecutionRoleBinding};

/// Target FE factory keyed by the open connector identity.
pub trait ConnectorControlRoleBindingFactory: Send + Sync {
    fn connector_name(&self) -> ConnectorName;

    fn normalize_and_validate(
        &self,
        properties: CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError>;

    /// Open the local owner of one logical catalog. This must perform no I/O.
    /// Its lifetime spans credential/configuration generations of this entry.
    fn open_catalog(
        &self,
        identity: CatalogScopeIdentity,
    ) -> Arc<dyn ConnectorCatalogControlFactory>;
}

/// Application-supplied logical catalog identity. An execution version is
/// deliberately absent: changing credentials or configuration retires a
/// generation, while replacing the source entry creates a different domain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogScopeIdentity {
    connector_name: ConnectorName,
    catalog_name: CatalogName,
    source_entry_id: uuid::Uuid,
}

impl CatalogScopeIdentity {
    pub const fn new(
        connector_name: ConnectorName,
        catalog_name: CatalogName,
        source_entry_id: uuid::Uuid,
    ) -> Self {
        Self {
            connector_name,
            catalog_name,
            source_entry_id,
        }
    }

    pub const fn connector_name(&self) -> &ConnectorName {
        &self.connector_name
    }
    pub const fn catalog_name(&self) -> &CatalogName {
        &self.catalog_name
    }
    pub const fn source_entry_id(&self) -> uuid::Uuid {
        self.source_entry_id
    }
}

/// Local materialization owner retained by Catalog Application until the
/// desired entry is removed or replaced. Each invocation builds an independent
/// generation; only explicitly catalog-scoped connector state is shared.
pub trait ConnectorCatalogControlFactory: Send + Sync {
    fn activity_reader(&self) -> Option<Arc<dyn super::CatalogActivityReader>> {
        None
    }

    fn materialize(
        &self,
        properties: NormalizedCatalogProperties,
        context: MaterializationContext,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<ConnectorControlRoleBinding, ConnectorMaterializationError>>
                + Send
                + 'static,
        >,
    >;
}

/// Target BE factory keyed by the open connector identity.
pub trait ConnectorExecutionRoleBindingFactory: Send + Sync {
    fn connector_name(&self) -> ConnectorName;

    fn bind(
        &self,
        properties: &NormalizedCatalogProperties,
    ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError>;
}
