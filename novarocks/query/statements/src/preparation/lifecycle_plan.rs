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

use crate::preparation::contract::{
    DistributedQueryError, DistributedQueryErrorKind, ResolvedQueryOptions,
};
use novarocks_connector_api::connector::ConnectorControlPlanningPin;
use novarocks_connector_types::CatalogProperties;
use novarocks_coordination::LiveWorkerTarget;
use novarocks_execution_types::{QueryExecutionId, query_options::QueryOptions};
use std::sync::Arc;

/// Exact connector properties after the configured catalog wire checks.
pub type MaterializedCatalogs = Arc<[CatalogProperties]>;
pub type CatalogProjection = fn(Vec<CatalogProperties>) -> Result<MaterializedCatalogs, String>;
use std::collections::BTreeSet;
fn contract_error(message: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::ContractViolation, message)
}
pub struct QueryInitOptions {
    execution_id: QueryExecutionId,
    /// The same settings drive submission and the creation header.
    submission_options: QueryOptions,
    pub(super) worker_cores: std::collections::BTreeMap<usize, u32>,
    catalog_set: MaterializedCatalogs,
}

impl QueryInitOptions {
    pub fn new(
        execution_id: QueryExecutionId,
        live_backends: Vec<LiveWorkerTarget>,
        submission_options: &ResolvedQueryOptions,
    ) -> Result<Self, DistributedQueryError> {
        if live_backends.is_empty() {
            return Err(contract_error(
                "query initialization requires at least one live backend",
            ));
        }
        let mut worker_cores = std::collections::BTreeMap::new();
        let mut endpoints = BTreeSet::new();
        for target in &live_backends {
            target
                .process_id()
                .map_err(|error| contract_error(error.to_string()))?;
            if worker_cores
                .insert(target.worker_index(), target.num_cores())
                .is_some()
            {
                return Err(contract_error(format!(
                    "query initialization live snapshot repeats backend {}",
                    target.worker_index()
                )));
            }
            let endpoint = target
                .endpoint()
                .map_err(|error| contract_error(error.to_string()))?;
            if !endpoints.insert(endpoint.clone()) {
                return Err(contract_error(format!(
                    "query initialization live snapshot repeats endpoint {}",
                    endpoint
                )));
            }
        }
        Ok(Self {
            execution_id,
            submission_options: submission_options.runtime_options().clone(),
            worker_cores,
            catalog_set: Arc::from([]),
        })
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    /// Frozen runtime options carried from Init through the sealed
    /// submission view.  They are read-only encoder input, never a route to
    /// reacquire lifecycle or topology state.
    pub fn submission_options(&self) -> &QueryOptions {
        &self.submission_options
    }

    /// Freezes the query-wide catalog contribution that is copied unchanged
    /// into every participant's existing Init request. Query assembly owns
    /// choosing this set; lifecycle only preserves its exact validated value.
    pub fn with_catalog_set(mut self, catalog_set: MaterializedCatalogs) -> Self {
        self.catalog_set = catalog_set;
        self
    }

    pub fn catalog_set(&self) -> &MaterializedCatalogs {
        &self.catalog_set
    }
}

/// FE-local ownership retained for every catalog dependency frozen into one
/// query Init contribution.  The catalog set is immutable once this lease is
/// constructed; the control leases keep the exact FE runtimes that produced
/// those artifacts alive until the attempt reaches a terminal path.
///
/// It is deliberately held by the attempt's own prepared-execution value rather
/// than by a transport or fragment carrier.  Catalog materialization is already
/// frozen when the attempt is prepared, while control-runtime lifetime remains
/// a Coordinator-local concern.
pub struct QueryCatalogPin {
    catalog_set: MaterializedCatalogs,
    #[allow(
        dead_code,
        reason = "Drop retains these exact FE control leases until the attempt is done with them."
    )]
    control_pins: Vec<ConnectorControlPlanningPin>,
}

impl QueryCatalogPin {
    pub fn new(
        catalog_set: MaterializedCatalogs,
        control_pins: Vec<ConnectorControlPlanningPin>,
    ) -> Self {
        Self {
            catalog_set,
            control_pins,
        }
    }

    pub fn catalog_set(&self) -> &MaterializedCatalogs {
        &self.catalog_set
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn control_pin_count(&self) -> usize {
        self.control_pins.len()
    }
}
