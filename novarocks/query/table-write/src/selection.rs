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

//! Select the original write result only after resolving publication.
use novarocks_connector_api::connector::{ExternalMutationEffect, ExternalMutationFinalization};
use novarocks_connector_types::{ConnectorError, LakePublicationDisposition};
use novarocks_query::{
    cancellation::QueryCancellationReason, command_result::internal_error,
    session_control::StatementActionValue, session_error::QueryServiceError,
    session_outcome::cancellation_error,
};
/// Protocol completion nature selected by the original typed statement family.
/// It does not change the domain's received row count or publication outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteCompletion {
    Counted,
    Empty,
}

use novarocks_connector_api::connector::write_stack::{
    ConnectorWriteNeededReady, ConnectorWritePublicationCompletion,
};
pub type WriteOutcome = Result<ConnectorWritePublicationCompletion, ConnectorError>;

/// Only an already selected business success may expose the original count.
/// A missing count is a contract refusal, never an implicit zero-row success.
pub fn selected_command_completion(
    selected: Result<(), QueryServiceError>,
    affected_rows: Option<u64>,
) -> Result<StatementActionValue, QueryServiceError> {
    selected_write_completion(selected, affected_rows, WriteCompletion::Counted)
}

pub fn selected_write_completion(
    selected: Result<(), QueryServiceError>,
    affected_rows: Option<u64>,
    completion: WriteCompletion,
) -> Result<StatementActionValue, QueryServiceError> {
    selected?;
    // Control statements still keep and validate their actual domain count;
    // only the original typed family's protocol completion nature differs.
    let rows = affected_rows
        .ok_or_else(|| internal_error("successful write has no original affected-row count"))?;
    Ok(StatementActionValue::Ok(match completion {
        WriteCompletion::Counted => {
            novarocks_query::session_control::StatementCommandCompletion::new(rows)
        }
        WriteCompletion::Empty => {
            novarocks_query::session_control::StatementCommandCompletion::empty()
        }
    }))
}

pub fn disposition(outcome: &WriteOutcome) -> LakePublicationDisposition {
    match outcome {
        Ok(ConnectorWritePublicationCompletion::KnownCommitted { .. }) => {
            LakePublicationDisposition::KnownCommitted
        }
        Ok(ConnectorWritePublicationCompletion::KnownUncommitted { .. }) => {
            LakePublicationDisposition::KnownUncommitted
        }
        Ok(ConnectorWritePublicationCompletion::CommitUnknown { .. }) | Err(_) => {
            LakePublicationDisposition::CommitUnknown
        }
    }
}
/// Keep the originating connector fact and same shared source. A Connector
/// refusal is not a compiler-control result, even when its cause is control.
pub fn publication_failure<E>(error: &E) -> QueryServiceError
where
    E: novarocks_failure_types::FailureProjection
        + std::error::Error
        + Clone
        + Send
        + Sync
        + 'static,
{
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(actual) = source {
        if let Some(cause) = actual.downcast_ref::<novarocks_failure_types::SharedFailureCause>() {
            return QueryServiceError::from_failure_cause(cause.clone());
        }
        source = actual.source();
    }
    QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
        error.clone(),
    ))
}

pub fn select_needed_publication(
    needed: &ConnectorWriteNeededReady,
    finalization: Option<&Result<(), String>>,
    cancellation: Option<QueryCancellationReason>,
) -> Result<(), QueryServiceError> {
    if let ExternalMutationFinalization::Failed(failure) = needed.finalization() {
        return Err(publication_failure(failure));
    }
    if let Some(Err(error)) = finalization {
        return Err(internal_error(error.clone()));
    }
    match (needed.effect(), cancellation) {
        (ExternalMutationEffect::NoOp, Some(reason)) => Err(cancellation_error(reason)),
        _ => Ok(()),
    }
}
pub fn select_publication(
    outcome: &WriteOutcome,
    finalization: Option<&Result<(), String>>,
    cancellation: Option<QueryCancellationReason>,
) -> Result<(), QueryServiceError> {
    match outcome {
        Ok(ConnectorWritePublicationCompletion::KnownCommitted { needed, .. }) => {
            select_needed_publication(needed, finalization, cancellation)
        }
        Ok(ConnectorWritePublicationCompletion::KnownUncommitted { failure, .. })
        | Ok(ConnectorWritePublicationCompletion::CommitUnknown { failure, .. }) => {
            Err(publication_failure(failure))
        }
        Err(error) => Err(publication_failure(error)),
    }
}
