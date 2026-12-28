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

//! Static system-table composition and statement-scoped snapshot contracts.
//!
//! The registry stores descriptions only. Actual providers are constructed by
//! the statement owner with its original catalog, CPU and I/O capabilities.

mod error;
mod metadata_declarations;
mod provider;
mod registry;
mod request;
mod snapshot;

pub use error::{SystemTableError, SystemTableRegistryError, sql_error, work_error};
pub use metadata_declarations::QUERY_OBSERVATION_TIME;
pub use provider::SystemTableProvider;
pub use registry::{
    SystemTableLookup, SystemTableRegistration, SystemTableRegistry, SystemTableScope,
};
pub use request::SystemTableRequest;
pub use snapshot::SystemTableSnapshot;

mod batch;
mod construction;
mod coordinator;
mod discovery_storage;
mod listing_access;
mod metadata_type;
mod pinned_catalog;
mod runtime;
mod source;

#[cfg(any(test, feature = "test-support"))]
pub use batch::build_system_table_batch;
#[cfg(any(test, feature = "test-support"))]
pub use construction::copy_value;
pub use construction::{RowStage, SystemTableCpuStaging, control_error};
pub use coordinator::{
    Batches, CoordinatorSystemTableProvider, materialized_view_states_registration,
};
pub use discovery_storage::DiscoveryStorage;
pub use listing_access::ListingAccess;
pub use pinned_catalog::PinnedCatalogListing;
pub use runtime::{CoordinatorIdentity, CoordinatorRuntimeMetadata};
#[cfg(any(test, feature = "test-support"))]
pub use source::{MaterializedSystemTableBatch, SystemTableRow, SystemValue};
pub use source::{
    MetadataNames, RuntimeMetadataObservation, StatementSystemTableSource, SystemValueRef,
};

#[cfg(any(test, feature = "test-support"))]
pub use metadata_type::MetadataTypeName;

#[cfg(any(test, feature = "test-support"))]
pub mod listing_fixture;
