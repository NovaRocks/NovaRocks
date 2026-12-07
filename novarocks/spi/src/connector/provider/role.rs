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

//! Role-local provider factory contracts.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::connector::{
    CatalogProperties, ConnectorInstanceId, ConnectorMaterializationError, ConnectorProviderId,
    MaterializationContext, NormalizedCatalogProperties,
};

use crate::connector::{ConnectorControlRoleBinding, ConnectorExecutionRoleBinding};

/// Target FE factory keyed by the open provider identity.
pub trait ProviderControlRoleFactory: Send + Sync {
    fn provider_id(&self) -> ConnectorProviderId;

    fn normalize_and_validate(
        &self,
        properties: CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError>;

    /// Open the local owner of one logical catalog. This must perform no I/O.
    /// Its lifetime spans credential/configuration generations of this entry.
    fn open_catalog(
        &self,
        identity: CatalogScopeIdentity,
    ) -> Arc<dyn ProviderCatalogControlFactory>;
}

/// Application-supplied logical catalog identity. An execution version is
/// deliberately absent: changing credentials or configuration retires a
/// generation, while replacing the source entry creates a different domain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogScopeIdentity {
    provider_id: ConnectorProviderId,
    instance_id: ConnectorInstanceId,
    source_entry_id: uuid::Uuid,
}

impl CatalogScopeIdentity {
    pub const fn new(
        provider_id: ConnectorProviderId,
        instance_id: ConnectorInstanceId,
        source_entry_id: uuid::Uuid,
    ) -> Self {
        Self {
            provider_id,
            instance_id,
            source_entry_id,
        }
    }

    pub const fn provider_id(&self) -> &ConnectorProviderId {
        &self.provider_id
    }
    pub const fn instance_id(&self) -> &ConnectorInstanceId {
        &self.instance_id
    }
    pub const fn source_entry_id(&self) -> uuid::Uuid {
        self.source_entry_id
    }
}

/// Local materialization owner retained by Catalog Application until the
/// desired entry is removed or replaced. Each invocation builds an independent
/// generation; only explicitly catalog-scoped provider state is shared.
pub trait ProviderCatalogControlFactory: Send + Sync {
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

/// Target BE factory keyed by the open provider identity.
pub trait ProviderExecutionRoleFactory: Send + Sync {
    fn provider_id(&self) -> ConnectorProviderId;

    fn bind(
        &self,
        properties: &NormalizedCatalogProperties,
    ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError>;
}
