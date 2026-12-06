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

//! Provider-neutral inline document storage.
//!
//! Applications own opaque payloads. Providers own exact observation, atomic
//! publication, retention, and generation-scoped management admission.

mod aggregate_state;
mod document;
pub mod keyed;
mod observation;
mod operation;
mod refresh_state;
mod result_storage;

pub use aggregate_state::*;
pub use document::ConnectorDocumentFormat;
pub use keyed::*;
pub use observation::{
    ConnectorDocumentDiscoveryBudget, ConnectorDocumentDiscoveryCompleteness,
    ConnectorDocumentDiscoveryIncompleteReason, ConnectorDocumentDiscoveryItem,
    ConnectorDocumentDiscoveryPage, ConnectorDocumentDiscoveryRequest,
    ConnectorDocumentStorageObservation, MAX_CONNECTOR_DOCUMENT_DISCOVERY_CURSOR_BYTES,
    MAX_CONNECTOR_DOCUMENT_DISCOVERY_ITEMS, MAX_CONNECTOR_DOCUMENT_DISCOVERY_PAGE_SIZE,
};
pub use operation::{
    ConnectorDocumentManagementAdmission, ConnectorDocumentManagementAdmissionRequest,
    ConnectorDocumentManagementOperation, ConnectorDocumentPublicationDeclaration,
    ConnectorDocumentPublicationSlotUpdate, ConnectorDocumentStorage,
    ConnectorDocumentStorageBinding, ConnectorDocumentStorageManagement,
};
pub use refresh_state::*;
pub use result_storage::*;
