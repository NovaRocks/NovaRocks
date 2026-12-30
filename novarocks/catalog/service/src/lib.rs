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

//! Long-lived coordinator Catalog application state.
//!
//! This crate owns process-local Catalog generations and their retirement.
//! Statement-local qualification and relation observations retain the selected
//! generation. The query owns the scope, its lifetime and the binding identities.

pub mod catalog_properties;
pub mod command;
pub mod connector;
pub mod drop_publication;
pub mod iceberg_ref_command;
pub mod protection;
pub mod query_bindings;
pub mod query_catalog;
pub mod query_materializer;
mod quoted_metadata_qualification;
pub mod ref_flow;
pub mod statement;
pub mod statement_action;
pub mod table_procedure;

pub mod create_table_ddl;
mod projection;
pub mod prune;
pub mod resolver;
pub mod view;
pub use projection::{CatalogAdmissionObserver, CatalogRuntimeProjection};
mod application;
mod control_host;
pub mod desired_state;
mod generation;
mod service;
pub use application::{
    CatalogAdmission, CatalogApplicationError, CatalogApplicationErrorKind, CatalogApplicationPort,
    CatalogConfigurationAdmission, CatalogConfigurationObservation, CatalogCreateCommand,
    CatalogDropCommand, CatalogRuntimeObservation, CatalogRuntimePublisherSink,
    DevelopmentMutation,
};
pub use control_host::{ConnectorControlHost, ConnectorWriteStackPin};
pub use desired_state::{
    CatalogDesiredStateEntry, CatalogDesiredStateSnapshot, CatalogDesiredStateSnapshotIdentity,
    CatalogDesiredStateSource, CatalogDesiredStateSourceInput, CatalogDesiredStateSourceMode,
    CatalogLogicalConfig, CatalogSourceEntryIdentity, DevMemoryCatalogSource,
    PreparedDevMemoryCatalog,
};
pub use generation::{
    CatalogGenerationError, CatalogGenerationOwner, CatalogGenerationPin, PreparedCatalogGeneration,
};
#[cfg(novarocks_dev_controls)]
pub use service::MaterializationObserver;
pub use service::{
    CatalogApplicationService, CatalogMaterializationConfig, CatalogProjectionCounts,
};

#[cfg(any(test, novarocks_dev_controls))]
pub mod test_support;

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

pub mod table_exists_source;

pub mod completion_facts;

pub mod session_catalog;

mod catalog_publication_action;
pub mod commands;

mod catalog_action;
mod like_source_read;
mod schema_create_action;
pub mod table_create_action;
mod table_mutation_action;
mod table_property_computation;
