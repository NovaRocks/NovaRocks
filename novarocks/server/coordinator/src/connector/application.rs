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

use crate::connector::schema_creation::CoordinatorSchemaLoad;
use novarocks_rpc_codec::lifecycle::QueryOptions;
use novarocks_sql::column_value_type::ColumnValueType;
use std::sync::Arc;
use std::time::{Duration, Instant};

use novarocks_connector_api::connector::{
    ConnectorPublicationAuthority, ConnectorPublicationOperation,
    ConnectorReadReferenceFactsRequest, ConnectorRequestContext, ConnectorRequestInitiation,
    ConnectorStopOwner, ConnectorTableRequest, ConnectorTableResolution,
};
use novarocks_connector_types::ConnectorReadReferenceFacts;
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorTableIdentity,
    LakePublicationDisposition,
};

struct QueryPublication(novarocks_query::api::StatementPublication);
struct QueryOperation(novarocks_query::cancellation::PublicationOperation);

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
            novarocks_query::api::PublicationFacts {
                disposition: disposition.map(crate::query::external_effect_from_lake),
                confirmed_deletion,
            },
            finished,
        );
    }
}

struct QueryStopRelay {
    relay: Option<tokio::task::AbortHandle>,
}

impl Drop for QueryStopRelay {
    fn drop(&mut self) {
        if let Some(relay) = self.relay.take() {
            relay.abort();
        }
    }
}

pub(crate) fn query_connector_request_context_on_runtime(
    runtime: &tokio::runtime::Handle,
    deadline: Instant,
    cancellation: novarocks_query::cancellation::QueryCancellationView,
    identity: novarocks_connector_types::OperationIdentity,
) -> Result<ConnectorRequestContext, String> {
    let stop = ConnectorStopOwner::new();
    let relay = if cancellation.is_cancelled() {
        stop.request_stop();
        None
    } else {
        let source = cancellation.clone();
        let owner = stop.clone();
        Some(
            runtime
                .spawn(async move {
                    source.cancelled().await;
                    owner.request_stop();
                })
                .abort_handle(),
        )
    };
    ConnectorRequestContext::try_new(
        deadline,
        stop.view(),
        novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        identity,
    )
    .map(|request| {
        let request = request.with_stop_lifetime(Arc::new(QueryStopRelay { relay }));
        match request.initiation() {
            ConnectorRequestInitiation::Statement => {
                request.with_statement_publication(cancellation.publication().map(|original| {
                    Arc::new(QueryPublication(original)) as Arc<dyn ConnectorPublicationAuthority>
                }))
            }
            ConnectorRequestInitiation::Background => request,
        }
    })
    .map_err(|error| error.to_string())
}

pub(crate) fn background_request_context(
    stop: novarocks_connector_api::connector::ConnectorStopView,
) -> Result<ConnectorRequestContext, ConnectorError> {
    ConnectorRequestContext::try_new(
        ungoverned_connector_deadline(),
        stop,
        novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        novarocks_connector_types::OperationIdentity::Background,
    )
}

#[cfg(test)]
pub fn connector_request_context(
    stop: novarocks_connector_api::connector::ConnectorStopView,
) -> Result<ConnectorRequestContext, String> {
    ConnectorRequestContext::try_new(
        ungoverned_connector_deadline(),
        stop,
        novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .map_err(|error| error.to_string())
}

/// Freeze connector request facts from the admitted coordinator statement.
///
/// Coordinator-owned typed command capabilities use this same constructor so
/// connector requests share the statement cancellation identity and options.
#[cfg(test)]
pub fn connector_request_context_for_query(
    cancellation: novarocks_query::cancellation::QueryCancellationView,
) -> Result<ConnectorRequestContext, String> {
    let runtime = tokio::runtime::Handle::try_current()
        .map_err(|_| "connector query cancellation requires the FE runtime".to_string())?;
    connector_request_context_for_query_on_runtime(
        &runtime,
        cancellation,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
}

pub(crate) fn connector_request_context_for_query_on_runtime(
    runtime: &tokio::runtime::Handle,
    cancellation: novarocks_query::cancellation::QueryCancellationView,
    identity: novarocks_connector_types::OperationIdentity,
) -> Result<ConnectorRequestContext, String> {
    query_connector_request_context_on_runtime(
        runtime,
        cancellation
            .deadline()
            .unwrap_or_else(ungoverned_connector_deadline),
        cancellation,
        identity,
    )
}

/// Derive connector admission from the immutable query execution captured by
/// the coordinator. A request deadline is authoritative; only requests without an
/// admission deadline use the bounded connector fallback.
pub fn connector_request_context_for_execution(
    query_options: Option<&QueryOptions>,
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
) -> Result<ConnectorRequestContext, String> {
    let runtime = tokio::runtime::Handle::try_current()
        .map_err(|_| "connector query cancellation requires the FE runtime".to_string())?;
    connector_request_context_for_execution_on_runtime(query_options, execution, &runtime)
}

pub(crate) fn connector_request_context_for_execution_on_runtime(
    query_options: Option<&QueryOptions>,
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
    runtime: &tokio::runtime::Handle,
) -> Result<ConnectorRequestContext, String> {
    let deadline = match execution
        .deadline()
        .or_else(|| execution.cancellation().deadline())
    {
        Some(deadline) => deadline,
        None if query_options
            .is_some_and(|options| options.as_proto().query_max_run_time_ms.is_some()) =>
        {
            return Err("configured query run time has no admitted deadline".into());
        }
        None => ungoverned_connector_deadline(),
    };
    let caller = execution
        .connector_identity()
        .ok_or("Missing admitted statement identity")?;
    let context = query_connector_request_context_on_runtime(
        runtime,
        deadline,
        execution.cancellation().clone(),
        novarocks_connector_types::OperationIdentity::Statement(caller.clone()),
    )?;
    #[cfg(novarocks_dev_controls)]
    if let Some(nomination) = execution.test_statement_nomination() {
        let actual = context.request_scope_extension_or_insert_with(|| nomination.as_ref().clone());
        if actual != *nomination {
            return Err("connector execution scope has a foreign statement nomination".into());
        }
    }
    Ok(context)
}

fn ungoverned_connector_deadline() -> Instant {
    tokio::time::Instant::now().into_std() + Duration::from_secs(300)
}

pub fn validate_request_context(context: &ConnectorRequestContext) -> Result<(), String> {
    validate_request_context_typed(context).map_err(|error| error.message().to_owned())
}

pub(crate) fn validate_request_context_typed(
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

#[cfg(test)]
pub(crate) fn test_statement_settings() -> novarocks_sql::sql_mode::SqlSemanticSettings {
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
pub fn test_request_context() -> ConnectorRequestContext {
    connector_request_context(ConnectorStopOwner::new().view())
        .expect("test connector request context")
}

#[cfg(test)]
mod request_context_tests {
    use std::time::{Duration, Instant};

    use super::connector_request_context_for_execution;
    use novarocks_cluster_types::ClusterRole;
    use novarocks_query::admitted_query_context::{RequestAdmission, RequestContext};
    use novarocks_query::api::WorkerTopologySnapshot;
    use novarocks_query::cancellation::{QueryCancellationReason, QueryCancellationSource};
    use novarocks_sql::compiler::SessionOptimizerSettings;

    #[tokio::test]
    async fn registered_publication_follows_the_original_decision_across_stop_replacement() {
        use novarocks_query::{
            api::StatementExternalEffectDisposition as Effect,
            query_control::QueryApplicationControl,
            session_control::{QueryControlService, SessionIdentity},
        };
        use novarocks_workload_control::{ResultWindowClass, WorkloadConfig, WorkloadControl};
        use std::sync::Arc;
        let service = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
        let session = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let workload = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        workload.mark_ready().unwrap();
        let owner = service
            .begin_queued_governed_query_statement_with_result(
                session.token(),
                &workload.root_admission(),
                None,
                None,
                None,
                ResultWindowClass::Local,
            )
            .await
            .unwrap();
        let context =
            super::connector_request_context_for_query(owner.query_cancellation()).unwrap();
        let projected = context
            .for_existing_obligation(context.deadline(), super::ConnectorStopOwner::new().view())
            .after_external_effect();
        let operation = projected.open_publication().unwrap();
        assert_eq!(
            owner.decision().facts().disposition,
            Some(Effect::KnownUncommitted)
        );
        operation.authorize().unwrap();
        operation.observe(
            Some(super::LakePublicationDisposition::KnownCommitted),
            true,
            false,
        );
        operation.authorize().unwrap();
        let (_, frozen) = owner.decision().freeze().unwrap();
        assert_eq!(frozen.disposition, Some(Effect::CommitUnknown));
        assert!(frozen.confirmed_deletion);
        operation.observe(
            Some(super::LakePublicationDisposition::KnownCommitted),
            true,
            true,
        );
        assert_eq!(owner.decision().facts(), frozen);
        assert!(operation.authorize().is_err());
        assert!(context.open_publication().is_err());
        let _ = owner.protocol_fail();
    }

    #[tokio::test]
    async fn connector_context_preserves_admitted_deadline_and_cancellation() {
        let cancellation = QueryCancellationSource::new();
        let deadline = Instant::now() + Duration::from_secs(17);
        let request = RequestContext::admit(RequestAdmission::new(
            None,
            "db".to_string(),
            ClusterRole::Coordinator,
            WorkerTopologySnapshot::empty(41),
            Some(deadline),
            cancellation.view(),
            SessionOptimizerSettings::default(),
            crate::connector::test_statement_settings(),
            Some(novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            )),
        ));

        let configured =
            super::QueryOptions::from_proto(novarocks_proto::novarocks::QueryOptions {
                query_max_run_time_ms: Some(50),
                ..Default::default()
            });
        let connector =
            connector_request_context_for_execution(Some(&configured), request.execution())
                .unwrap();
        assert_eq!(
            connector.identity(),
            &novarocks_connector_types::OperationIdentity::Statement(
                request.connector_identity().unwrap().clone()
            )
        );
        assert_eq!(
            crate::query_execution::compiler::connector_session(&connector)
                .unwrap()
                .user(),
            "alice"
        );
        assert_eq!(connector.deadline(), deadline);
        assert!(
            matches!(connector.open_publication(), Err(error) if error.kind() == super::ConnectorErrorKind::InvalidRequest),
            "read-only SQL context has no mutation authority"
        );
        assert!(!connector.is_cancelled());
        let stop = connector.stop().clone();
        let stopped = stop.stopped();

        cancellation.request(QueryCancellationReason::ClientDisconnected);
        tokio::time::timeout(Duration::from_secs(1), stopped)
            .await
            .expect("query cancellation wakes connector stop");
        assert!(request.execution().cancellation().is_cancelled());
        assert!(connector.is_cancelled());
    }

    #[tokio::test]
    async fn connector_context_without_admitted_deadline_uses_bounded_fallback() {
        let request = RequestContext::admit(RequestAdmission::new(
            None,
            "db".to_string(),
            ClusterRole::Coordinator,
            WorkerTopologySnapshot::empty(43),
            None,
            QueryCancellationSource::new().view(),
            SessionOptimizerSettings::default(),
            crate::connector::test_statement_settings(),
            Some(novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            )),
        ));
        let before = Instant::now();
        let connector = connector_request_context_for_execution(None, request.execution()).unwrap();
        assert!(connector.deadline() > before);
        assert!(!connector.stop().is_stopped());

        let configured =
            super::QueryOptions::from_proto(novarocks_proto::novarocks::QueryOptions {
                query_max_run_time_ms: Some(50),
                ..Default::default()
            });
        let missing =
            connector_request_context_for_execution(Some(&configured), request.execution())
                .err()
                .expect("an explicit query run time needs the admitted deadline");
        assert_eq!(
            missing,
            "configured query run time has no admitted deadline"
        );
    }

    #[tokio::test]
    async fn post_effect_context_keeps_query_stop_relay_alive() {
        let cancellation = QueryCancellationSource::new();
        let request = super::connector_request_context_for_query(cancellation.view())
            .expect("query connector context");
        let post_effect = request.after_external_effect();
        let stop = post_effect.stop().clone();

        cancellation.request(QueryCancellationReason::ClientDisconnected);
        tokio::time::timeout(Duration::from_secs(1), stop.stopped())
            .await
            .expect("post-effect request keeps cancellation relay alive");
        assert!(post_effect.is_cancelled());
    }

    #[tokio::test]
    async fn cloned_context_keeps_query_stop_relay_alive() {
        let cancellation = QueryCancellationSource::new();
        let request = super::connector_request_context_for_query(cancellation.view())
            .expect("query connector context");
        let retained = request.clone();
        drop(request);

        cancellation.request(QueryCancellationReason::ClientDisconnected);
        tokio::time::timeout(Duration::from_secs(1), retained.stop().stopped())
            .await
            .expect("cloned request keeps cancellation relay alive");
        assert!(retained.is_cancelled());
    }

    #[tokio::test]
    async fn pre_cancelled_query_installs_stopped_context_immediately() {
        let cancellation = QueryCancellationSource::new();
        cancellation.request(QueryCancellationReason::ClientDisconnected);

        let request = super::connector_request_context_for_query(cancellation.view())
            .expect("query connector context");
        assert!(request.is_cancelled());
        tokio::time::timeout(Duration::from_secs(1), request.stop().stopped())
            .await
            .expect("pre-cancelled query stop is immediately observable");
    }

    #[test]
    fn query_context_without_runtime_fails_explicitly() {
        let cancellation = QueryCancellationSource::new();
        let error = super::connector_request_context_for_query(cancellation.view())
            .err()
            .expect("query context must reject absent runtime");
        assert!(error.contains("requires the FE runtime"));
    }
}

fn metadata_binding(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    catalog: &str,
) -> Result<novarocks_connector_api::connector::ConnectorControlPlanningPin, String> {
    metadata_binding_typed(controls, catalog).map_err(|error| error.to_string())
}

/// Acquires one exact planning pin without erasing the connector's failure
/// category. Refresh scheduling uses this to distinguish a temporary catalog
/// outage from a definition that cannot be refreshed.
pub(crate) fn metadata_binding_typed(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    catalog: &str,
) -> Result<novarocks_connector_api::connector::ConnectorControlPlanningPin, ConnectorError> {
    let catalog_name = CatalogName::parse(catalog).map_err(|error| {
        ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
    })?;
    controls.acquire_current(&catalog_name)
}

/// Await namespace existence using the same exact planning generation.
pub(crate) async fn metadata_namespace_exists_async(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: ConnectorRequestContext,
    catalog: &str,
    namespace: &str,
) -> Result<bool, ConnectorError> {
    validate_request_context_typed(&context)?;
    let binding = metadata_binding_typed(controls, catalog)?;
    let catalog_name = binding.binding().descriptor().catalog_name.clone();
    let exists = binding
        .binding()
        .metadata()
        .namespace_exists_async(
            novarocks_connector_api::connector::ConnectorNamespaceRequest {
                namespace: novarocks_connector_types::ConnectorNamespaceIdentity {
                    catalog_name,
                    namespace: Arc::from(namespace),
                },
                context: context.clone(),
            },
        )
        .await?;
    validate_request_context_typed(&context)?;
    Ok(exists)
}

/// Attach a query-attempt vended-credential collector to one exact catalog
/// generation. Every connector metadata entry point that can transitively load
/// a table must use this adapter; callers may not recreate an unbound context
/// after query admission.
pub(crate) fn context_for_planning_pin(
    binding: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
) -> Result<ConnectorRequestContext, String> {
    context_for_planning_pin_typed(binding, context).map_err(|error| error.to_string())
}

/// Attaches attempt-scoped credential collection while preserving connector
/// error classification for lifecycle callers.
pub(crate) fn context_for_planning_pin_typed(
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

/// Read immutable branch/tag/snapshot facts using the original planning pin.
pub(crate) async fn metadata_read_reference_facts_with_planning_pin_async(
    binding: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    namespace: &str,
    table: &str,
) -> Result<ConnectorReadReferenceFacts, String> {
    let catalog_name = binding.binding().descriptor().catalog_name.clone();
    let context = context_for_planning_pin(&binding, context)?;
    binding
        .binding()
        .metadata()
        .read_reference_facts_async(ConnectorReadReferenceFactsRequest {
            table: ConnectorTableIdentity {
                catalog_name,
                namespace: Arc::from(namespace),
                table: Arc::from(table),
            },
            context,
        })
        .await
        .map_err(|error| error.to_string())
}

/// Load the exact connector metadata admitted by a retained planning pin.
///
/// Consumers that need connector-owned interpretation must pass this value to
/// a composition-injected application port.  They must not decode the opaque
/// table handle or reopen the current connector generation themselves.
pub(crate) fn metadata_load_connector_table_with_planning_pin_typed(
    binding: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    namespace: &str,
    table: &str,
    resolution: ConnectorTableResolution,
) -> Result<novarocks_connector_api::connector::ConnectorTableMetadata, ConnectorError> {
    let catalog_name = binding.binding().descriptor().catalog_name.clone();
    let context = context_for_planning_pin_typed(binding, context)?;
    binding
        .binding()
        .metadata()
        .load_coordinator_table(ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name,
                namespace: Arc::from(namespace),
                table: Arc::from(table),
            },
            resolution,
            context,
        })
}

pub(crate) fn sql_columns_from_connector_metadata(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
) -> Result<Vec<novarocks_catalog_types::schema::ColumnDef>, String> {
    use novarocks_connector_types::ConnectorTableColumnVisibility;
    metadata
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(ordinal, _)| {
            !matches!(
                metadata
                    .planning_facts
                    .column_facts()
                    .get(*ordinal)
                    .map(|fact| fact.visibility()),
                Some(ConnectorTableColumnVisibility::Hidden)
            )
        })
        .map(|(ordinal, field)| {
            let binding = metadata
                .execution_schema()
                .binding(ordinal)
                .ok_or_else(|| {
                    "catalog execution schema is missing an authored column".to_owned()
                })?;
            sql_column_from_connector_binding(
                field.name(),
                binding,
                &metadata.planning_facts,
                ordinal,
            )
        })
        .collect()
}

/// Require the connector's Current metadata before consuming any write facts.
/// The same marker distinguishes an unpartitioned Current table (`Some([])`)
/// from a Historical read projection (`None`).
pub(crate) fn require_current_write_authority(
    planning_facts: &novarocks_connector_types::ConnectorTablePlanningFacts,
) -> Result<(), String> {
    if planning_facts.partition_source_column_ordinals().is_none() {
        return Err("historical snapshot metadata has no current write authority".to_string());
    }
    Ok(())
}

/// Borrow the complete current Connector declaration. The original Field
/// attributes stay with W; absence explicitly uses the complete read binding.
pub(crate) fn connector_write_input(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    ordinal: usize,
) -> Result<novarocks_connector_types::ConnectorWriteFieldRequest, String> {
    require_current_write_authority(&metadata.planning_facts)?;
    if let Some(input) = metadata
        .planning_facts
        .column_facts()
        .get(ordinal)
        .and_then(|fact| fact.write_input())
    {
        return Ok(input.clone());
    }
    let field = metadata
        .schema()
        .fields()
        .get(ordinal)
        .ok_or_else(|| "connector write input is outside its source schema".to_owned())?;
    let value = metadata
        .execution_schema()
        .binding(ordinal)
        .ok_or_else(|| "connector write input has no complete source declaration".to_owned())?;
    novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
        field.as_ref().clone(),
        value.clone(),
    )
    .map_err(|error| error.to_string())
}

/// Project the connector's complete value contract to its declared write layout.
/// A physical target override changes representation and preserves every
/// semantic child; it cannot infer or erase a domain from format annotations.
pub(crate) fn connector_write_column(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    ordinal: usize,
    write_default: Option<novarocks_catalog_types::schema::ColumnDefault>,
) -> Result<novarocks_catalog_types::schema::ColumnDef, String> {
    require_current_write_authority(&metadata.planning_facts)?;
    let field = metadata
        .schema()
        .fields()
        .get(ordinal)
        .ok_or_else(|| "connector write column is outside its source schema".to_string())?;
    let binding = metadata
        .execution_schema()
        .binding(ordinal)
        .ok_or_else(|| "connector write column has no complete execution binding".to_string())?;
    let value_type = match metadata
        .planning_facts
        .column_facts()
        .get(ordinal)
        .and_then(|facts| facts.write_input())
    {
        Some(input) => input
            .execution_type()
            .ok_or_else(|| {
                "connector write input lacks its complete value declaration".to_string()
            })?
            .clone(),
        None => binding.clone(),
    };
    novarocks_catalog_types::schema::ColumnDef::from_value_type(
        field.name().clone(),
        value_type,
        write_default,
    )
    .map_err(|error| format!("invalid connector write column `{}`: {error}", field.name()))
}

/// Materialize SQL facts from the connector's complete value declaration. The
/// source Arrow schema is never a logical-domain author at this boundary.
pub(crate) fn sql_column_from_connector_binding(
    name: &str,
    binding: &novarocks_scalar_types::FunctionValueType,
    planning_facts: &novarocks_connector_types::ConnectorTablePlanningFacts,
    ordinal: usize,
) -> Result<novarocks_catalog_types::schema::ColumnDef, String> {
    use novarocks_connector_types::ConnectorTableColumnSemanticKind;
    use novarocks_scalar_types::ValueLogicalType;
    let declared = match planning_facts
        .column_facts()
        .get(ordinal)
        .map(|fact| fact.semantic_kind())
    {
        Some(ConnectorTableColumnSemanticKind::Bitmap) => Some(ValueLogicalType::Bitmap),
        Some(ConnectorTableColumnSemanticKind::Hll) => Some(ValueLogicalType::Hll),
        None | Some(ConnectorTableColumnSemanticKind::None) => None,
        Some(_) => return Err("unsupported connector column semantic fact".into()),
    };
    if let Some(domain) = declared
        && binding.logical_type() != domain
    {
        return Err(format!(
            "connector column `{name}` value declaration conflicts with its semantic fact"
        ));
    }
    novarocks_catalog_types::schema::ColumnDef::from_value_type(
        name.to_owned(),
        binding.clone(),
        connector_write_default_at(planning_facts, ordinal),
    )
    .map_err(|error| error.to_string())
}

/// Read the write default a connector published for one frozen schema ordinal.
///
/// Facts are optional by contract: a connector with no column defaults returns
/// empty facts, and the column then behaves exactly as it did before defaults
/// were expressible.
pub fn connector_write_default_at(
    planning_facts: &novarocks_connector_types::ConnectorTablePlanningFacts,
    ordinal: usize,
) -> Option<novarocks_catalog_types::schema::ColumnDefault> {
    planning_facts
        .column_facts()
        .get(ordinal)
        .and_then(|fact| fact.write_default())
        .map(connector_default_to_column_default)
}

/// Project the sealed SPI default value onto the neutral catalog value.
///
/// The two vocabularies are variant-for-variant identical; they are separate
/// types only because the SPI dependency ceiling admits no application value
/// crate.
pub fn connector_default_to_column_default(
    value: &novarocks_connector_types::ConnectorColumnDefault,
) -> novarocks_catalog_types::schema::ColumnDefault {
    use novarocks_catalog_types::schema::ColumnDefault;
    use novarocks_connector_types::ConnectorColumnDefault as Spi;

    match value {
        Spi::Null => ColumnDefault::Null,
        Spi::Boolean(value) => ColumnDefault::Boolean(*value),
        Spi::Int32(value) => ColumnDefault::Int32(*value),
        Spi::Int64(value) => ColumnDefault::Int64(*value),
        Spi::Float32 { bits } => ColumnDefault::Float32 { bits: *bits },
        Spi::Float64 { bits } => ColumnDefault::Float64 { bits: *bits },
        Spi::Decimal {
            unscaled,
            precision,
            scale,
        } => ColumnDefault::Decimal {
            unscaled: *unscaled,
            precision: *precision,
            scale: *scale,
        },
        Spi::String(text) => ColumnDefault::String(text.to_string()),
        Spi::Binary(bytes) => ColumnDefault::Binary(bytes.to_vec()),
        Spi::Date { days_since_epoch } => ColumnDefault::Date {
            days_since_epoch: *days_since_epoch,
        },
        Spi::TimeMicros {
            micros_since_midnight,
        } => ColumnDefault::TimeMicros {
            micros_since_midnight: *micros_since_midnight,
        },
        Spi::TimestampMicros { micros_since_epoch } => ColumnDefault::TimestampMicros {
            micros_since_epoch: *micros_since_epoch,
        },
        Spi::TimestamptzMicros { micros_since_epoch } => ColumnDefault::TimestamptzMicros {
            micros_since_epoch: *micros_since_epoch,
        },
        Spi::TimestampNanos { nanos_since_epoch } => ColumnDefault::TimestampNanos {
            nanos_since_epoch: *nanos_since_epoch,
        },
        Spi::TimestamptzNanos { nanos_since_epoch } => ColumnDefault::TimestamptzNanos {
            nanos_since_epoch: *nanos_since_epoch,
        },
        Spi::Uuid(bytes) => ColumnDefault::Uuid(*bytes),
        Spi::Fixed { size, bytes } => ColumnDefault::Fixed {
            size: *size,
            bytes: bytes.to_vec(),
        },
        Spi::Struct(fields) => ColumnDefault::Struct(
            fields
                .iter()
                .map(|(name, field_value)| {
                    (
                        name.to_string(),
                        connector_default_to_column_default(field_value),
                    )
                })
                .collect(),
        ),
        Spi::Array(elements) => ColumnDefault::Array(
            elements
                .iter()
                .map(connector_default_to_column_default)
                .collect(),
        ),
        Spi::Map(entries) => ColumnDefault::Map(
            entries
                .iter()
                .map(|(key, entry_value)| {
                    (
                        connector_default_to_column_default(key),
                        connector_default_to_column_default(entry_value),
                    )
                })
                .collect(),
        ),
    }
}

pub fn acquire_metadata_planning_pin(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    catalog: &str,
) -> Result<novarocks_connector_api::connector::ConnectorControlPlanningPin, String> {
    metadata_binding(controls, catalog)
}

#[cfg(test)]
mod source_value_type_tests {
    use super::{
        sql_column_from_connector_binding, sql_columns_from_connector_metadata,
        test_request_context,
    };
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use novarocks_catalog_types::schema::{ColumnDefault, SqlType};
    use novarocks_connector_types::{
        CatalogName, ConnectorColumnDefault, ConnectorTableDefinitionFacts, ConnectorTableHandle,
        ConnectorTableIdentity,
    };
    use novarocks_connector_types::{
        ConnectorTableColumnPlanningFact, ConnectorTableColumnRole,
        ConnectorTableColumnSemanticKind as K, ConnectorTableColumnVisibility as V,
        ConnectorTablePlanningFacts,
    };
    use novarocks_scalar_types::{
        FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType as L, ValueTypeRef,
        ValueTypeStorageLifetime as S,
    };
    use novarocks_sql::column_value_type::ColumnValueType;
    use std::sync::Arc;

    fn facts(schema: &SchemaRef, kinds: &[K]) -> ConnectorTablePlanningFacts {
        ConnectorTablePlanningFacts::try_new(
            schema,
            kinds
                .iter()
                .enumerate()
                .map(|(ordinal, kind)| {
                    ConnectorTableColumnPlanningFact::new(
                        ordinal as u32,
                        V::Sql,
                        *kind,
                        ConnectorTableColumnRole::Ordinary,
                    )
                })
                .collect(),
            vec![],
            vec![],
            vec![],
            test_request_context().max_total_payload_bytes(),
        )
        .unwrap()
    }

    #[test]
    fn authored_uuid_and_variant_field_roots_reach_exact_catalog_value_types() {
        for (carrier, domain, declaration) in [
            (DataType::FixedSizeBinary(16), L::Uuid, SqlType::Uuid),
            (DataType::LargeBinary, L::Variant, SqlType::Variant),
            (DataType::Binary, L::Physical, SqlType::Binary),
        ] {
            let binding = FunctionValueType::try_with_logical_type(carrier, true, domain).unwrap();
            let column = sql_column_from_connector_binding(
                "value",
                &binding,
                &ConnectorTablePlanningFacts::empty(),
                0,
            )
            .unwrap();
            assert_eq!(column.declared_value_type().unwrap(), binding);
            assert_eq!(column.logical_type, Some(declaration));
        }
    }

    #[test]
    fn complete_nested_connector_declaration_preserves_domains_and_normalized_dictionary_layout() {
        let uuid = ValueTypeRef::try_new(ValueKind::Nominal(L::Uuid), false, S::pure()).unwrap();
        let variant =
            ValueTypeRef::try_new(ValueKind::Nominal(L::Variant), true, S::pure()).unwrap();
        let list = ValueTypeRef::try_new(ValueKind::List(variant), false, S::pure()).unwrap();
        let string = ValueTypeRef::try_new(ValueKind::String, true, S::pure()).unwrap();
        let declaration = ValueTypeRef::try_new(
            ValueKind::Struct(
                vec![
                    ValueField::new("u", uuid, S::pure()),
                    ValueField::new("items", list, S::pure()),
                    ValueField::new("codes", string, S::pure()),
                ]
                .into_boxed_slice(),
            ),
            true,
            S::pure(),
        )
        .unwrap();
        let source = DataType::Struct(
            vec![
                Field::new("u", DataType::FixedSizeBinary(16), false).with_metadata(
                    std::collections::HashMap::<String, String>::from([(
                        "nr_logical_type".into(),
                        "unknown-source-attribute".into(),
                    )]),
                ),
                Field::new(
                    "items",
                    DataType::List(Arc::new(Field::new(
                        "source_item",
                        DataType::LargeBinary,
                        true,
                    ))),
                    false,
                ),
                Field::new(
                    "codes",
                    DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8)),
                    true,
                ),
            ]
            .into(),
        );
        let ty = FunctionValueType::try_from_value(
            declaration,
            ValueLayout::try_new(&source, S::pure()).unwrap(),
        )
        .unwrap();
        let column = sql_column_from_connector_binding(
            "record",
            &ty,
            &ConnectorTablePlanningFacts::empty(),
            0,
        )
        .unwrap();
        assert_eq!(column.declared_value_type().unwrap(), ty);
        assert_eq!(ty.child_at(0).unwrap().logical_type(), L::Uuid);
        assert_eq!(
            ty.child_at(1).unwrap().child_at(0).unwrap().logical_type(),
            L::Variant
        );
        assert_eq!(ty.child_at(2).unwrap().data_type(), &DataType::Utf8);
    }

    #[test]
    fn checked_connector_declaration_refuses_wrong_carriers() {
        for (carrier, domain) in [
            (DataType::FixedSizeBinary(15), L::Uuid),
            (DataType::Utf8, L::Uuid),
            (DataType::Binary, L::Variant),
        ] {
            assert!(FunctionValueType::try_with_logical_type(carrier, true, domain).is_err());
        }
    }

    #[test]
    fn independent_bitmap_hll_facts_require_the_complete_declaration_to_agree() {
        for (kind, logical, other) in [(K::Bitmap, L::Bitmap, L::Hll), (K::Hll, L::Hll, L::Bitmap)]
        {
            let source = Arc::new(Schema::new(vec![Field::new(
                "blob",
                DataType::Binary,
                true,
            )]));
            let signed = facts(&source, &[kind]);
            let matching =
                FunctionValueType::try_with_logical_type(DataType::Binary, true, logical).unwrap();
            assert_eq!(
                sql_column_from_connector_binding("blob", &matching, &signed, 0)
                    .unwrap()
                    .declared_value_type()
                    .unwrap(),
                matching
            );
            let mismatch =
                FunctionValueType::try_with_logical_type(DataType::Binary, true, other).unwrap();
            assert!(sql_column_from_connector_binding("blob", &mismatch, &signed, 0).is_err());
            assert!(
                sql_column_from_connector_binding(
                    "blob",
                    &FunctionValueType::new(DataType::Binary, true),
                    &signed,
                    0
                )
                .is_err()
            );
        }
    }

    #[test]
    fn historical_read_metadata_cannot_supply_write_columns_even_without_partitions() {
        use novarocks_connector_api::connector::*;
        use novarocks_connector_types::{
            ConnectorTableDefinitionFacts, ConnectorTableHandle, ConnectorWriteFieldRequest,
        };
        let source = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::LargeBinary,
            true,
        )]));
        let current = ConnectorTablePlanningFacts::try_new(
            &source,
            vec![
                ConnectorTableColumnPlanningFact::new(
                    0,
                    V::Sql,
                    K::None,
                    ConnectorTableColumnRole::Ordinary,
                )
                .with_write_default(Some(ConnectorColumnDefault::Binary(
                    bytes::Bytes::from_static(&[7]),
                )))
                .with_write_input(Some(
                    ConnectorWriteFieldRequest::try_new_typed(
                        source.field(0).clone(),
                        FunctionValueType::new(DataType::LargeBinary, true),
                    )
                    .unwrap(),
                )),
            ],
            vec![],
            vec![],
            vec![],
            test_request_context().max_total_payload_bytes(),
        )
        .unwrap();
        let historical = ConnectorTablePlanningFacts::try_new_snapshot_source(
            &source,
            current.column_facts().to_vec(),
            vec![],
            vec![],
            test_request_context().max_total_payload_bytes(),
        )
        .unwrap();
        let selected_catalog_name = CatalogName::parse("test").unwrap();
        let metadata = crate::connector::schema_creation::declared_test_metadata(
            ConnectorTableMetadataHeader {
                identity: ConnectorTableIdentity {
                    catalog_name: selected_catalog_name.clone(),
                    namespace: Arc::from("db"),
                    table: Arc::from("source"),
                },
                planning_facts: historical,
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(
                    selected_catalog_name,
                    bytes::Bytes::from_static(b"table"),
                )
                .unwrap(),
            },
            source,
            vec![FunctionValueType::new(DataType::LargeBinary, true)],
        );
        // The source remains a valid read declaration. A snapshot carrying
        // stale write facts still cannot become a Current write target.
        assert_eq!(
            sql_columns_from_connector_metadata(&metadata).unwrap()[0].data_type,
            DataType::LargeBinary
        );
        assert!(
            super::connector_write_column(&metadata, 0, None)
                .unwrap_err()
                .contains("no current write authority")
        );
        assert!(
            crate::query_execution::dml::insert::insert_columns_from_connector_metadata(&metadata)
                .unwrap_err()
                .contains("no current write authority")
        );
        assert!(super::require_current_write_authority(&current).is_ok());
        let mut current_metadata = metadata;
        current_metadata.planning_facts = current;
        assert_eq!(
            super::connector_write_column(&current_metadata, 0, None)
                .unwrap()
                .data_type,
            DataType::LargeBinary
        );
        assert_eq!(
            crate::query_execution::dml::insert::insert_columns_from_connector_metadata(
                &current_metadata
            )
            .unwrap()[0]
                .write_default,
            Some(ColumnDefault::Binary(vec![7]))
        );
    }

    #[test]
    fn hidden_fields_leave_default_facts_at_their_original_schema_ordinals() {
        use novarocks_connector_api::connector::*;
        let source = Arc::new(Schema::new(vec![
            Field::new("left", DataType::Int64, false),
            Field::new("hidden", DataType::Int64, false),
            Field::new("right", DataType::FixedSizeBinary(16), true),
        ]));
        let uuid = [0x5a; 16];
        let declarations = [
            (V::Sql, ConnectorColumnDefault::Int64(11)),
            (V::Hidden, ConnectorColumnDefault::Int64(99)),
            (V::Sql, ConnectorColumnDefault::Uuid(uuid)),
        ]
        .into_iter()
        .enumerate()
        .map(|(ordinal, (visibility, default))| {
            ConnectorTableColumnPlanningFact::new(
                ordinal as u32,
                visibility,
                K::None,
                ConnectorTableColumnRole::Ordinary,
            )
            .with_write_default(Some(default))
        })
        .collect();
        let planning = ConnectorTablePlanningFacts::try_new(
            &source,
            declarations,
            vec![],
            vec![],
            vec![],
            test_request_context().max_total_payload_bytes(),
        )
        .unwrap();
        let selected_catalog_name = CatalogName::parse("test").unwrap();
        let metadata = crate::connector::schema_creation::declared_test_metadata(
            ConnectorTableMetadataHeader {
                identity: ConnectorTableIdentity {
                    catalog_name: selected_catalog_name.clone(),
                    namespace: Arc::from("db"),
                    table: Arc::from("source"),
                },
                planning_facts: planning,
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(
                    selected_catalog_name,
                    bytes::Bytes::from_static(b"table"),
                )
                .unwrap(),
            },
            source,
            vec![
                FunctionValueType::new(DataType::Int64, false),
                FunctionValueType::new(DataType::Int64, false),
                FunctionValueType::try_with_logical_type(
                    DataType::FixedSizeBinary(16),
                    true,
                    L::Uuid,
                )
                .unwrap(),
            ],
        );
        let columns = sql_columns_from_connector_metadata(&metadata).unwrap();
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].write_default, Some(ColumnDefault::Int64(11)));
        assert_eq!(columns[1].write_default, Some(ColumnDefault::Uuid(uuid)));
        assert_eq!(
            columns[1].declared_value_type().unwrap().logical_type(),
            L::Uuid
        );
    }

    #[test]
    fn column_names_never_author_domains() {
        for (name, carrier) in [
            ("variant", DataType::LargeBinary),
            ("hll", DataType::Binary),
            ("uuid", DataType::FixedSizeBinary(16)),
        ] {
            let physical = FunctionValueType::new(carrier, true);
            let column = sql_column_from_connector_binding(
                name,
                &physical,
                &ConnectorTablePlanningFacts::empty(),
                0,
            )
            .unwrap();
            let declared = column.declared_value_type().unwrap();
            assert_eq!(declared, physical);
            assert_eq!(declared.logical_type(), L::Physical);
            assert_eq!(declared.data_type(), physical.data_type());
            assert!(declared.nullable());
            assert_eq!(column.logical_type, Some(SqlType::Binary));
        }
    }
}
