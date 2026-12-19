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

//! Connector-local catalog runtimes materialized by a backend.
//!
//! `CatalogProperties` is the complete, immutable coordinator contribution.  A
//! materializer is selected from the backend's startup-sealed connector set and
//! may combine that contribution with local credentials, clients, and resource
//! limits.  Neither those local facts nor a process-local runtime identity
//! travel over the query wire.

use std::sync::Arc;

use super::{CatalogHandle, CatalogProperties, ConnectorError, ConnectorName};

/// One exact backend-local catalog materialization.
///
/// The trait intentionally exposes only immutable identity.  Connector-owned
/// execution capabilities remain behind the runtime until their
/// read/write callers have resolved this exact handle through the query lease.
pub trait CatalogRuntime: Send + Sync {
    fn handle(&self) -> &CatalogHandle;

    fn connector_name(&self) -> ConnectorName;
}

/// Startup-composed connector materializer for one catalog kind.
///
/// Implementations must reject a mismatched connector kind and must not obtain
/// catalog properties from any source other than the supplied immutable value.
pub trait CatalogRuntimeMaterializer: Send + Sync {
    fn connector_name(&self) -> ConnectorName;

    fn materialize(
        &self,
        properties: &CatalogProperties,
    ) -> Result<Arc<dyn CatalogRuntime>, ConnectorError>;
}
