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

use std::fmt;

use novarocks_connector_types::{CatalogHandle, ConnectorTableIdentity, ConnectorTableObjectId};

/// Exact logical and physical target used by management policy.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ManagedMvTarget {
    catalog: CatalogHandle,
    table: ConnectorTableIdentity,
    object_id: ConnectorTableObjectId,
}

impl ManagedMvTarget {
    pub fn try_new(
        catalog: CatalogHandle,
        table: ConnectorTableIdentity,
        object_id: ConnectorTableObjectId,
    ) -> Result<Self, ManagementOwnershipError> {
        if catalog.catalog_name() != &table.catalog_name {
            return Err(ManagementOwnershipError::TargetCatalogMismatch);
        }
        Ok(Self {
            catalog,
            table,
            object_id,
        })
    }

    pub const fn catalog(&self) -> &CatalogHandle {
        &self.catalog
    }

    pub const fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }

    pub const fn object_id(&self) -> &ConnectorTableObjectId {
        &self.object_id
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ManagementOwnershipError {
    TargetCatalogMismatch,
}

impl fmt::Display for ManagementOwnershipError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::TargetCatalogMismatch => "MV target does not belong to the exact catalog handle",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for ManagementOwnershipError {}
