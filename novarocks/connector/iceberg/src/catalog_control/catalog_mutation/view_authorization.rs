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

//! Prepare a UUID-bound owner transfer for an Iceberg view.

use std::collections::HashMap;

use novarocks_connector_api::connector::{ConnectorMutationFailure, ConnectorMutationFailureKind};
use novarocks_connector_types::ViewExecutionMode;

use super::super::views::execution_mode;
use crate::catalog::publication_send::{PreparationFailure, PreparationResult};
use crate::catalog::view_request::RUN_AS_OWNER;
use crate::iceberg::TableIdent;
use crate::rest_protocol::mutation::{CommitViewRequest, ViewUpdateWire};
use crate::rest_protocol::view_metadata::ViewMetadata;

pub(super) fn missing() -> PreparationFailure {
    PreparationFailure(ConnectorMutationFailure::new(
        ConnectorMutationFailureKind::NotFound,
        "Iceberg view does not exist",
    ))
}

// Design: ADR-0369 (docs/adr/ADR-0369-authorize-view-bodies-in-their-execution-context.md)
pub(super) fn prepare(
    ident: TableIdent,
    current: &ViewMetadata,
    expected_uuid: [u8; 16],
    owner: &str,
) -> PreparationResult<Option<CommitViewRequest>> {
    if current.uuid().as_bytes() != &expected_uuid {
        return Err(PreparationFailure(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Conflict,
            "Iceberg view UUID changed before SET AUTHORIZATION",
        )));
    }
    let ViewExecutionMode::Definer { .. } = execution_mode(current) else {
        return Err(PreparationFailure(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unsupported,
            "Cannot set authorization for a SECURITY INVOKER view",
        )));
    };
    Ok(owner_update(ident, current, owner))
}

/// Update the owner property alone, or nothing when `owner` already holds the
/// view.
pub(super) fn owner_update(
    ident: TableIdent,
    current: &ViewMetadata,
    owner: &str,
) -> Option<CommitViewRequest> {
    if matches!(execution_mode(current), ViewExecutionMode::Definer { owner: previous } if previous.as_ref() == owner)
    {
        return None;
    }
    // A property-only update has no operation marker. A later matching
    // owner cannot attribute a lost response to this statement.
    Some(CommitViewRequest::patch(
        ident,
        current.uuid(),
        vec![ViewUpdateWire::SetProperties {
            updates: HashMap::from([(RUN_AS_OWNER.to_owned(), owner.to_owned())]),
        }],
    ))
}

#[cfg(test)]
#[path = "view_authorization/tests.rs"]
mod tests;
