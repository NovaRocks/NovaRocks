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

//! Statement-scoped standard system-table providers.
mod batch;
mod construction;
mod discovery_storage;
pub(crate) use discovery_storage::DiscoveryStorage;
mod listing_access;
pub(crate) use listing_access::ListingAccess;
mod metadata_type;
mod pinned_catalog;
mod provider;
mod runtime;
mod source;
#[cfg(test)]
use batch::build_system_table_batch;
pub(crate) use construction::{RowStage, SystemTableCpuStaging, control_error};
pub(crate) use pinned_catalog::PinnedCatalogListing;
pub(crate) use provider::{CoordinatorSystemTableProvider, materialized_view_states_registration};
pub(crate) use runtime::CoordinatorRuntimeMetadata;
pub(crate) use source::{
    MaterializedViewFacts, MaterializedViewInventory, MaterializedViewStateFacts, MetadataNames,
    MvStorageOrphanFacts, MvStorageOrphanInventory, RuntimeMetadataObservation,
    StatementSystemTableSource, SystemValueRef,
};
#[cfg(test)]
mod tests;

#[cfg(test)]
use source::{MaterializedSystemTableBatch, SystemTableRow};
