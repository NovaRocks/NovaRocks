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

use crate::{CatalogHandle, ConnectorName};

// Design: ADR-0352 (docs/adr/ADR-0352-name-node-execution-connector-bindings-and-operators.md)
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ConnectorReadBinding {
    catalog: CatalogHandle,
    connector_name: ConnectorName,
}

impl ConnectorReadBinding {
    pub const fn new(catalog: CatalogHandle, connector_name: ConnectorName) -> Self {
        Self {
            catalog,
            connector_name,
        }
    }

    pub const fn connector_name(&self) -> &ConnectorName {
        &self.connector_name
    }

    pub fn catalog_binding(&self) -> crate::CatalogConnectorBinding {
        crate::CatalogConnectorBinding {
            catalog_name: self.catalog.catalog_name().clone(),
            connector_name: self.connector_name.clone(),
        }
    }

    pub const fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ConnectorReadRelationKind {
    Table,
    TableFunction,
    ChangeWindow,
    SystemTable,
    MergeTable,
}
