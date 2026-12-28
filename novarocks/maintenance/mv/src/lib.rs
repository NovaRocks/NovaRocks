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

//! Connector-neutral materialized-view application mechanics.
//!
//! This crate owns only current-process product mechanics: candidate isolation
//! and target/publication runtime state. Connector lake packages, SQL rewrite
//! proofs, query bindings, and physical execution stay at their respective
//! boundaries.

/// Capabilities compiled by this owner; activation still requires a role session.
pub const fn compiled_test_capabilities() -> (&'static str, &'static [&'static str]) {
    (
        env!("CARGO_PKG_NAME"),
        &[
            #[cfg(novarocks_dev_controls)]
            "test-controls",
        ],
    )
}

pub mod activity;
pub mod aggregate_refresh;
pub mod candidate;
pub mod dependency;
pub mod freshness;
pub mod management;
pub mod persistence;
pub mod ports;
pub mod product;
pub mod publication;
pub mod refresh_failure;
pub mod refresh_strategy;
pub mod rewrite_index;
pub mod service;
pub mod session_properties;
pub mod system_tables;
#[cfg(test)]
mod test_admission;

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

pub mod actions;
pub mod bindings;
pub mod command;
pub mod domain;
pub mod execution;
pub mod reconciliation;
mod refresh;
pub(crate) use refresh::bind_publication_documents;
pub use service::CoordinatorMvProductAdapter;
pub mod inventory_dependencies;
#[cfg(novarocks_dev_controls)]
pub mod test_controls;
pub mod view_storage;

#[cfg(test)]
mod test_events;
#[cfg(any(test, feature = "test-support"))]
mod test_functions;

pub mod storage;

pub mod catalog_views;
