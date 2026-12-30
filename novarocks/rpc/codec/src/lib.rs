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

//! NovaRocks protobuf wire codecs.
//!
//! Generated DTOs, schema-ledger metadata, and the descriptor set belong to
//! `novarocks-proto`. This crate owns the codec and validation layer
//! derived from those artifacts. Transport, role-local state machines, and
//! FE/BE execution conversion remain outside this package.
// Design: ADR-0106 (docs/adr/ADR-0106-native-wire-layering-and-terminal-content-identity.md)
pub mod error;
pub mod runtime_filter;
pub use error::{FieldPath, FieldPathSegment, ProtocolError, ProtocolErrorKind};

/// Validated catalog identity, materialization, and reachability carriers.
pub mod catalog;
pub mod catalog_manifest;

/// Strict public envelope codec for connector-owned connector formats.
pub mod connector_common;

/// Structural validation and canonical encoding for the connector read wire.
pub mod connector_read;

/// Shared projection of the exact SQL temporal type on the RPC wire.
pub mod temporal_type;

/// Structural validation and canonical encoding for the connector write
/// carriers.
pub mod connector_write;

/// Validated neutral values used by the query lifecycle.
pub mod lifecycle;

/// Validated membership and backend process wire values.
pub mod membership;
pub mod memory_info;
pub mod node_status;

pub mod rpc;

pub mod root_result;

pub mod budget;
pub mod creation;
pub mod descriptor;
pub mod domain;
pub mod exchange_flow_codec;
pub mod exchange_unit_codec;
pub mod identity;
pub mod operation;
pub mod resource_preflight;
pub mod status;

pub use budget::{TransportBudget, TransportMessageLimits};

pub(crate) fn missing(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::MissingField, detail)
}

pub(crate) fn invalid(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::InvalidValue, detail)
}

pub(crate) fn invalid_enum(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::InvalidEnum, detail)
}

pub(crate) fn out_of_range(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::OutOfRange, detail)
}

pub(crate) fn inconsistent(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::InconsistentFields, detail)
}

pub(crate) fn duplicate(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::DuplicateField, detail)
}

pub mod root_record_assembly;
pub mod root_statistics_codec;
pub mod root_write_commit_codec;
