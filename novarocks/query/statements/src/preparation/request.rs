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

//! Connector request identity, deadline, publication and exact planning pin.
use novarocks_connector_api::connector::{
    ConnectorPublicationAuthority, ConnectorPublicationOperation, ConnectorRequestContext,
    ConnectorRequestInitiation,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, LakePublicationDisposition};
use novarocks_execution_types::query_options::QueryOptions;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
/// Project only the domain author's retained verdict into supervisor metadata.
/// The original Lake terminal, target, receipt, and cause remain domain-owned.
pub const fn external_effect_from_lake(
    disposition: novarocks_connector_types::LakePublicationDisposition,
) -> crate::api::StatementExternalEffectDisposition {
    use crate::api::StatementExternalEffectDisposition as E;
    use novarocks_connector_types::LakePublicationDisposition as D;
    match disposition {
        D::KnownUncommitted => E::KnownUncommitted,
        D::CommitUnknown => E::CommitUnknown,
        D::KnownCommitted => E::KnownCommitted,
    }
}

struct QueryPublication(crate::api::StatementPublication);
struct QueryOperation(crate::cancellation::PublicationOperation);

impl ConnectorPublicationAuthority for QueryPublication {
    fn operation(&self) -> Option<Arc<dyn ConnectorPublicationOperation>> {
        Some(Arc::new(QueryOperation(self.0.operation()?)))
    }
}

impl ConnectorPublicationOperation for QueryOperation {
    fn authorize(&self) -> bool {
        self.0.authorize()
    }

    fn observe(
        &self,
        disposition: Option<LakePublicationDisposition>,
        confirmed_deletion: bool,
        finished: bool,
    ) {
        self.0.observe(
            crate::api::PublicationFacts {
                disposition: disposition.map(external_effect_from_lake),
                confirmed_deletion,
            },
            finished,
        );
    }
}

/// Wait for one read-only Connector call, or for its request to stop.
///
/// A planning segment ends only when its future returns, so a Connector that
/// does not notice the stop must not keep an expired segment waiting.
pub async fn until_stopped<T, E: From<ConnectorError>>(
    context: &ConnectorRequestContext,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    tokio::select! {
        biased;
        () = context.stop().stopped() => Err(ConnectorError::observed_cancellation(
            "Connector read was stopped",
        )
        .into()),
        result = call => result,
    }
}

pub fn query_connector_request_context(
    deadline: Instant,
    cancellation: crate::cancellation::QueryCancellationView,
    identity: novarocks_connector_types::OperationIdentity,
) -> Result<ConnectorRequestContext, String> {
    let credentials = cancellation
        .decision()
        .map(|decision| decision.query_credentials())
        .transpose()?
        .unwrap_or_default();
    ConnectorRequestContext::try_new(deadline, cancellation.stop_token(), identity)
        .map(|request| match request.initiation() {
            ConnectorRequestInitiation::Statement => request
                .with_query_credentials(credentials.logins)
                .with_catalog_credentials(credentials.catalog)
                .with_statement_publication(cancellation.publication().map(|original| {
                    Arc::new(QueryPublication(original)) as Arc<dyn ConnectorPublicationAuthority>
                })),
            ConnectorRequestInitiation::Background => request,
        })
        .map_err(|error| error.to_string())
}

pub fn background_request_context(
    stop: novarocks_resource_api::stop::StopToken,
) -> Result<ConnectorRequestContext, ConnectorError> {
    ConnectorRequestContext::try_new(
        ungoverned_connector_deadline(),
        stop,
        novarocks_connector_types::OperationIdentity::Background,
    )
}

pub fn statement_request_context(
    cancellation: crate::cancellation::QueryCancellationView,
    identity: novarocks_connector_types::OperationIdentity,
) -> Result<ConnectorRequestContext, String> {
    query_connector_request_context(
        cancellation
            .deadline()
            .unwrap_or_else(ungoverned_connector_deadline),
        cancellation,
        identity,
    )
}

pub(crate) fn with_connector_session(
    context: ConnectorRequestContext,
    inputs: Arc<crate::sql::session::registry::SessionPropertyInputs>,
    time_zone: Option<&str>,
) -> ConnectorRequestContext {
    if let Some(origin) = &inputs.origin {
        let mut session = origin.as_ref().clone();
        if let Some(zone) = time_zone {
            session = session.with_time_zone(zone);
        }
        context.with_statement_session(
            session,
            Arc::new(move |key, runtime| {
                inputs.connector_catalog_overrides_for_binding(key, runtime)
            }),
        )
    } else {
        context
    }
}

/// Derive connector admission from the immutable query execution captured by
/// the coordinator. A request deadline is authoritative; only requests without an
/// admission deadline use the bounded connector fallback.
pub fn connector_request_context_for_execution(
    query_options: Option<&QueryOptions>,
    execution: &crate::admitted_query_context::QueryExecutionContext,
) -> Result<ConnectorRequestContext, String> {
    let deadline = match execution
        .deadline()
        .or_else(|| execution.cancellation().deadline())
    {
        Some(deadline) => deadline,
        None if query_options.is_some_and(|options| options.query_max_run_time_ms.is_some()) => {
            return Err("configured query run time has no admitted deadline".into());
        }
        None => ungoverned_connector_deadline(),
    };
    let caller = execution
        .connector_identity()
        .ok_or("Missing admitted statement identity")?;
    let context = query_connector_request_context(
        deadline,
        execution.cancellation().clone(),
        novarocks_connector_types::OperationIdentity::Statement(caller.clone()),
    )?;
    let context = with_connector_session(
        context,
        execution.session_property_inputs().clone(),
        execution
            .sql_semantics()
            .statement_time()
            .map(|time| time.zone.name()),
    );
    #[cfg(novarocks_dev_controls)]
    if let Some(nomination) = execution.test_statement_nomination() {
        let actual = context.request_scope_extension_or_insert_with(|| nomination.as_ref().clone());
        if actual != *nomination {
            return Err("connector execution scope has a foreign statement nomination".into());
        }
    }
    Ok(context)
}

pub fn ungoverned_connector_deadline() -> Instant {
    tokio::time::Instant::now().into_std() + Duration::from_secs(300)
}

pub fn validate_request_context(context: &ConnectorRequestContext) -> Result<(), String> {
    validate_request_context_typed(context).map_err(|error| error.message().to_owned())
}

pub fn validate_request_context_typed(
    context: &ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    if context.is_cancelled() {
        return Err(ConnectorError::observed_cancellation(
            "connector request was cancelled",
        ));
    }
    if Instant::now() >= context.deadline() {
        return Err(ConnectorError::observed_deadline(
            "connector request deadline elapsed",
        ));
    }
    Ok(())
}

/// Attach a query-attempt vended-credential collector to one exact catalog
/// generation. Every connector metadata entry point that can transitively load
/// a table must use this adapter; callers may not recreate an unbound context
/// after query admission.
pub fn context_for_planning_pin(
    binding: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
) -> Result<ConnectorRequestContext, String> {
    context_for_planning_pin_typed(binding, context).map_err(|error| error.to_string())
}

/// Attaches attempt-scoped credential collection while preserving connector
/// error classification for lifecycle callers.
pub fn context_for_planning_pin_typed(
    binding: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
) -> Result<ConnectorRequestContext, ConnectorError> {
    if context.vended_credential_lease_sink().is_some() {
        context
            .with_vended_credential_lease_collection(
                binding.binding().catalog_properties()?.clone(),
            )
            .map_err(|error| {
                ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
            })
    } else {
        Ok(context)
    }
}

/// The connector session one statement's connector scans are prepared under.
///
/// Client requests retain the submitted ID even before execution admission.
/// Internal callers without a client statement use a preparation ID.
pub fn connector_session(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<novarocks_connector_api::connector::read_stack::ConnectorSession, String> {
    if let Some(session) = context.statement_session() {
        return Ok(session.clone());
    }
    novarocks_connector_api::connector::read_stack::ConnectorSession::try_new(
        uuid::Uuid::now_v7().to_string(),
        context
            .access_identity()
            .map_or("", |subject| subject.user().as_ref()),
        "UTC",
        "en_US",
        std::time::SystemTime::now(),
    )
    .map_err(|error| format!("connector scan session: {error}"))
}

/// Freeze connector request facts from the admitted coordinator statement.
///
/// Coordinator-owned typed command capabilities use this same constructor so
/// connector requests share the statement cancellation identity and options.
#[cfg(test)]
pub fn connector_request_context_for_query(
    cancellation: crate::cancellation::QueryCancellationView,
) -> Result<ConnectorRequestContext, String> {
    statement_request_context(
        cancellation,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_statement_settings() -> novarocks_sql::sql_mode::SqlSemanticSettings {
    use novarocks_sql::sql_mode::{SqlSemanticSettings, StatementSessionEnvironment};
    let identity = novarocks_connector_types::ConnectorIdentity::new(
        "alice",
        vec!["writers".into(), "readers".into()],
    )
    .unwrap();
    SqlSemanticSettings::default()
        .with_statement_session(Some(StatementSessionEnvironment::new(identity, None, None)))
}

#[cfg(test)]
mod tests;
