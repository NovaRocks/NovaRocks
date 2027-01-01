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

//! A REST request prepared entirely before entering its evidence interval.

use super::*;
use crate::catalog::publication::EvidenceContext;
use crate::catalog::publication_send::{PreparationFailure, PreparationResult};
use crate::commit::attempt::observation::{CatalogSendEvidence, ProtocolObservation};
use crate::commit::publication_descriptor::{
    PublicationDescriptor, RecoveryBinding, RecoveryPrincipalScope,
};
use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::LocalConnectorBindingEpoch;
use std::sync::Arc;

/// Only the catalog owner constructs this route from its admitted operation.
#[derive(Clone, Debug)]
pub(crate) enum MutationRoute {
    CommitTable(TableIdent),
    CreateTable(NamespaceIdent),
    CreateNamespace,
    DropNamespace(NamespaceIdent),
    DropTable(TableIdent),
    PurgeTable(TableIdent),
    CreateView(NamespaceIdent),
    ReplaceView(TableIdent),
    DropView(TableIdent),
    RenameView,
    RenameTable(TableIdent),
    RegisterTable(NamespaceIdent),
}
impl MutationRoute {
    fn endpoint(&self) -> &'static str {
        use crate::rest_protocol::endpoints;
        match self {
            Self::CreateView(_) => endpoints::CREATE_VIEW,
            Self::ReplaceView(_) => endpoints::COMMIT_VIEW,
            Self::DropView(_) => endpoints::DROP_VIEW,
            Self::RenameView => endpoints::RENAME_VIEW,
            Self::RenameTable(_) => "POST /v1/{prefix}/tables/rename",
            Self::RegisterTable(_) => "POST /v1/{prefix}/namespaces/{namespace}/register",
            Self::CreateNamespace => "POST /v1/{prefix}/namespaces",
            Self::DropNamespace(_) => "DELETE /v1/{prefix}/namespaces/{namespace}",
            Self::CreateTable(_) => "POST /v1/{prefix}/namespaces/{namespace}/tables",
            Self::CommitTable(_) => "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            Self::DropTable(_) | Self::PurgeTable(_) => {
                "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}"
            }
        }
    }

    fn request(
        &self,
        binding: &SessionBinding,
    ) -> Result<(Method, String, bool), novarocks_connector_types::ConnectorError> {
        Ok(match self {
            Self::CommitTable(table) => (Method::POST, binding.table_url(table)?, true),
            Self::CreateTable(namespace) => (Method::POST, binding.tables_url(namespace)?, true),
            Self::CreateNamespace => (Method::POST, binding.namespaces_url(), true),
            Self::DropNamespace(namespace) => {
                (Method::DELETE, binding.namespace_url(namespace)?, false)
            }
            Self::DropTable(table) => (Method::DELETE, binding.table_url(table)?, false),
            Self::PurgeTable(table) => (
                Method::DELETE,
                SessionBinding::with_query(binding.table_url(table)?, "purgeRequested", "true")?,
                false,
            ),
            Self::CreateView(namespace) => (Method::POST, binding.views_url(namespace)?, true),
            Self::ReplaceView(view) => (Method::POST, binding.view_url(view)?, true),
            Self::DropView(view) => (Method::DELETE, binding.view_url(view)?, false),
            Self::RenameView => (Method::POST, binding.rename_view_url(), true),
            Self::RenameTable(_) => (Method::POST, binding.rename_table_url(), true),
            Self::RegisterTable(namespace) => {
                (Method::POST, binding.register_table_url(namespace)?, true)
            }
        })
    }
}

pub(crate) struct PreparedRestMutation {
    request: RestRequest,
    binding: RecoveryBinding,
    expectation: AttributionExpectation,
    owner: Arc<crate::rest_protocol::auth::RestAuthOwner>,
    keep_document: bool,
    original: ConnectorRequestContext,
    actor_context: RequestContext,
    operation: Option<Arc<crate::rest_protocol::auth::oauth2::object::ObjectSession>>,
    created: Option<(Arc<RestEndpoints>, TableIdent, bool)>,
}
impl std::fmt::Debug for PreparedRestMutation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedRestMutation")
            .field("method", self.request.method())
            .field("keep_document", &self.keep_document)
            .finish_non_exhaustive()
    }
}

impl PreparedRestMutation {
    pub(crate) async fn prepare(
        endpoints: Arc<RestEndpoints>,
        route: MutationRoute,
        descriptor: &PublicationDescriptor,
        generation: LocalConnectorBindingEpoch,
        preparation: &ConnectorRequestContext,
        expectation: AttributionExpectation,
        keep_document: bool,
    ) -> PreparationResult<Self> {
        use crate::iceberg::{Error, ErrorKind};
        let stopped = PreparationFailure::from;
        let binding_failure = |step| {
            PreparationFailure(
                novarocks_connector_api::connector::ConnectorMutationFailure::new(
                    crate::rest_protocol::evidence::not_written_kind(NotWrittenCause::Binding(
                        step,
                    )),
                    "REST publication session or authentication preparation failed",
                ),
            )
        };
        preparation.check_active().map_err(stopped)?;
        endpoints.publication_generation.require(generation)?;
        descriptor.validate()?;
        // These awaits are session/authentication reads. Their shared attempt
        // remains driven by other waiters if this caller stops waiting.
        let request_context = RequestContext::from_connector(preparation);
        let session = tokio::select! {
            result = endpoints.session_in(&request_context) => result.map_err(|failure| match failure.original { Some(original) => PreparationFailure::from(original), None => binding_failure(failure.step) })?,
            _ = preparation.stop().stopped() => return Err(PreparationFailure(novarocks_connector_api::connector::ConnectorMutationFailure::new(novarocks_connector_api::connector::ConnectorMutationFailureKind::Cancelled, "REST publication preparation cancelled"))),
            _ = tokio::time::sleep_until(preparation.deadline().into()) => return Err(PreparationFailure(novarocks_connector_api::connector::ConnectorMutationFailure::new(novarocks_connector_api::connector::ConnectorMutationFailureKind::DeadlineExceeded, "REST publication preparation deadline elapsed"))),
        };
        match route {
            MutationRoute::CreateView(_)
            | MutationRoute::ReplaceView(_)
            | MutationRoute::DropView(_)
            | MutationRoute::RenameView => {
                endpoints.require_view_endpoint(&session, route.endpoint())?
            }
            _ => session.require_endpoint(route.endpoint())?,
        }
        let mut headers = endpoints.request_headers(&session);
        let operation = match &route {
            MutationRoute::CommitTable(table) => {
                endpoints.object_session(&request_context, table, false)
            }
            MutationRoute::ReplaceView(view) => {
                endpoints.object_session(&request_context, view, true)
            }
            _ => None,
        };
        tokio::select! {
            result = async {
                match &operation {
                    Some(session)=>session.authorize(endpoints.owner(),&request_context,&mut headers).await,
                    None=>endpoints.owner().authorize_in(&mut headers,&request_context).await,
                }
            } => result.map_err(|failure| match failure.original { Some(original) => PreparationFailure::from(original), None => binding_failure(failure.step) })?,
            _ = preparation.stop().stopped() => return Err(PreparationFailure(novarocks_connector_api::connector::ConnectorMutationFailure::new(novarocks_connector_api::connector::ConnectorMutationFailureKind::Cancelled, "REST publication preparation cancelled"))),
            _ = tokio::time::sleep_until(preparation.deadline().into()) => return Err(PreparationFailure(novarocks_connector_api::connector::ConnectorMutationFailure::new(novarocks_connector_api::connector::ConnectorMutationFailureKind::DeadlineExceeded, "REST publication preparation deadline elapsed"))),
        }
        preparation.check_active().map_err(stopped)?;
        let (method, endpoint, has_body) = route.request(&session)?;
        let parsed = reqwest::Url::parse(&endpoint).map_err(|_| {
            Error::new(ErrorKind::DataInvalid, "Invalid prepared REST mutation URL")
        })?;
        let lifetime = match session.idempotency_capability() {
            crate::rest_protocol::configuration::IdempotencyCapability::Supported { lifetime } => {
                headers.insert(
                    "Idempotency-Key",
                    HeaderValue::from_str(&descriptor.key.to_string())
                        .expect("UUIDv7 is a valid header value"),
                );
                Some(*lifetime)
            }
            crate::rest_protocol::configuration::IdempotencyCapability::Absent
            | crate::rest_protocol::configuration::IdempotencyCapability::Invalid { .. } => None,
        };
        let request = RestRequest::new(method.clone(), endpoint.clone(), headers);
        let request = if has_body {
            if descriptor.request.is_empty() {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Prepared REST mutation requires its frozen JSON body",
                )
                .into());
            }
            request.with_encoded_json_body(descriptor.request.clone())
        } else {
            if !descriptor.request.is_empty() {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Bodyless REST mutation has unexpected frozen bytes",
                )
                .into());
            }
            request
        };
        let principal_scope = if endpoints.owner().has_deployed_oauth() {
            RecoveryPrincipalScope::Operation {
                operation: operation
                    .as_ref()
                    .map_or_else(|| Uuid::now_v7().into_bytes(), |s| s.id()),
            }
        } else if endpoints.owner().is_anonymous() {
            RecoveryPrincipalScope::Anonymous
        } else {
            // This records an exact constraint, without claiming knowledge of
            // the subject hidden behind an opaque token. Recovery must retain
            // this generation's immutable identity, never just the auth mode.
            RecoveryPrincipalScope::CatalogGeneration {
                generation: generation.to_bytes(),
            }
        };
        let warehouse = session.warehouse().map(str::to_owned);
        let domain = serde_json::to_string(&(
            parsed.origin().ascii_serialization(),
            &warehouse,
            &principal_scope,
        ))
        .map_err(|error| {
            Error::new(
                ErrorKind::DataInvalid,
                "Cannot encode REST deduplication domain",
            )
            .with_source(error)
        })?;
        let binding = RecoveryBinding {
            generation: generation.to_bytes(),
            method: method.to_string(),
            endpoint,
            warehouse,
            query: parsed
                .query_pairs()
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect(),
            principal_scope,
            deduplication_domain: domain,
            lifetime,
        };
        Ok(Self {
            request,
            binding,
            expectation,
            owner: Arc::clone(endpoints.owner()),
            keep_document,
            original: preparation.clone(),
            actor_context: request_context,
            operation,
            created: None,
        })
    }

    pub(crate) fn created_object(
        &mut self,
        endpoints: Arc<RestEndpoints>,
        table: TableIdent,
        view: bool,
    ) {
        self.created = Some((endpoints, table, view));
    }

    pub(crate) fn binding(&self) -> &RecoveryBinding {
        &self.binding
    }

    /// Reuse the selected session and immutable publication bytes for every attempt.
    pub(crate) async fn send(
        self,
        context: EvidenceContext,
        handoff: crate::catalog::publication_send::CatalogHandoff,
    ) -> Result<PreparedRestOutcome, novarocks_connector_types::ConnectorError> {
        // First publication is independent of statement cancellation after
        // send. A nested necessary publication retains its phase's own
        // stop and the deadline already bounded by the original journal.
        let stop = if self
            .original
            .necessary_finalization_deadline_cap()
            .is_some()
        {
            self.original.stop().clone()
        } else {
            novarocks_resource_api::stop::StopSource::new().view()
        };
        let original = self
            .original
            .for_existing_obligation(context.deadline(), stop);
        let request_context = RequestContext::for_mutation(&original, handoff);
        let (stage, body) = self
            .owner
            .send_operation(
                self.request,
                self.expectation.endpoint().success_statuses(),
                &request_context,
                &self.actor_context,
                crate::rest_protocol::http::RetryAuthorization::Operation(
                    self.operation.as_deref(),
                ),
                self.binding.lifetime,
            )
            .await?;
        let mut capture = self
            .created
            .as_ref()
            .map(|_| crate::rest_protocol::object_config::Capture::new());
        let (read, document) = match (self.expectation.endpoint().response_shape(), body) {
            (Some(shape), Some(body)) => {
                read_view(
                    shape,
                    &self.expectation,
                    body,
                    self.keep_document,
                    capture.as_mut(),
                )
                .await
            }
            (None, Some(body)) => (read_empty(body).await, None),
            _ => (BodyRead::NotRead, None),
        };
        let evidence = classify(&stage, read, &self.expectation);
        let document = document.filter(|_| matches!(evidence, RestEvidence::Applied { .. }));
        let finalization = match (self.created, capture, &evidence) {
            (Some((endpoints, table, view)), Some(config), RestEvidence::Applied { .. }) => {
                Some(Box::new(AuthorizeCreated {
                    endpoints,
                    table,
                    view,
                    config,
                    original: self.original,
                    actor: self.actor_context,
                })
                    as Box<
                        dyn crate::catalog::publication_send::FinalizationWork,
                    >)
            }
            _ => None,
        };
        Ok(PreparedRestOutcome {
            finalization,
            evidence,
            stage,
            document,
        })
    }
}

struct AuthorizeCreated {
    endpoints: Arc<RestEndpoints>,
    table: TableIdent,
    view: bool,
    config: crate::rest_protocol::object_config::Capture,
    original: ConnectorRequestContext,
    actor: RequestContext,
}
#[async_trait::async_trait]
impl crate::catalog::publication_send::FinalizationWork for AuthorizeCreated {
    async fn run(
        self: Box<Self>,
        context: EvidenceContext,
    ) -> novarocks_connector_api::connector::ExternalMutationFinalization {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailure, ExternalMutationFinalization,
        };
        let result = async {
            let request = context.for_io(&self.original)?;
            let io = RequestContext::from_connector(&request);
            if let Some(actor) = self.actor.actor() {
                io.record_actor(actor)
            }
            self.endpoints
                .bind_created_object(
                    &io,
                    &self.actor,
                    &self.table,
                    self.view,
                    &self.config.finish()?,
                )
                .await
        }
        .await;
        match result {
            Ok(()) => ExternalMutationFinalization::Complete,
            Err(error) => ExternalMutationFinalization::Failed(
                ConnectorMutationFailure::from_connector(error),
            ),
        }
    }
}

pub(crate) struct PreparedRestOutcome {
    pub finalization: Option<Box<dyn crate::catalog::publication_send::FinalizationWork>>,
    pub evidence: RestEvidence,
    pub stage: RestSendStage,
    pub document: Option<Vec<u8>>,
}
impl PreparedRestOutcome {
    /// Mapping is a mechanism observation, not a retryable-error inference.
    pub(crate) fn send_evidence(&self) -> CatalogSendEvidence {
        use novarocks_connector_api::connector::{
            ConnectorMutationFailure, ConnectorMutationFailureKind,
        };
        let observation = match &self.stage {
            RestSendStage::NotWritten(_) => ProtocolObservation {
                adapter: "rest",
                stage: "not-written",
                ..Default::default()
            },
            RestSendStage::WrittenNoStatus(_) => ProtocolObservation {
                adapter: "rest",
                stage: "written-no-status",
                ..Default::default()
            },
            RestSendStage::Status { code, header_names } => ProtocolObservation {
                adapter: "rest",
                stage: "status",
                status_code: Some(*code),
                header_names: header_names
                    .iter()
                    .map(|name| name.as_str().to_owned())
                    .collect(),
            },
        };
        match &self.evidence {
            RestEvidence::NotSent { kind, .. } => CatalogSendEvidence::NotSent {
                failure: ConnectorMutationFailure::new(*kind, self.evidence.message()),
            },
            RestEvidence::Rejected { .. } | RestEvidence::RejectedStagedTableExists(_) => {
                CatalogSendEvidence::Rejected {
                    failure: self
                        .evidence
                        .failure()
                        .expect("REST rejection carries a failure"),
                    observation,
                }
            }
            RestEvidence::Unknown { diagnosis } => CatalogSendEvidence::Unknown {
                failure: ConnectorMutationFailure::new(
                    if matches!(
                        diagnosis.reason,
                        super::super::evidence::UnknownReason::NoStatus(
                            super::super::evidence::NoStatusCause::DeadlineExceeded
                        ) | super::super::evidence::UnknownReason::ProtocolAnomaly(
                            super::super::evidence::AnomalyCause::Read(
                                super::super::evidence::BodyReadFailure::DeadlineExceeded
                            )
                        )
                    ) {
                        ConnectorMutationFailureKind::DeadlineExceeded
                    } else {
                        ConnectorMutationFailureKind::Unavailable
                    },
                    self.evidence.message(),
                ),
                observation,
            },
            RestEvidence::Applied { receipt } => {
                let mut proof =
                    crate::catalog::transaction::CommitProof::applied(receipt.snapshot_id);
                if let Some(uuid) = receipt.uuid {
                    proof = proof.with_table_uuid(uuid.to_string());
                }
                proof.metadata_location = receipt.metadata_location.as_deref().map(Arc::from);
                proof.metadata_predecessor = receipt.metadata_predecessor.clone();
                CatalogSendEvidence::Applied { proof }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::publication::CatalogEvidencePolicy;
    use crate::commit::publication_descriptor::AttributionPlan;
    use crate::rest_protocol::test_server::{Reply, Script, TestServer};
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_resource_api::stop::StopSource;
    use std::time::{Duration, Instant};

    async fn endpoints(server: &TestServer) -> Arc<RestEndpoints> {
        crate::catalog_runtime::build_vended_rest_generation_for_test(
            std::collections::HashMap::from([("uri".into(), server.url())]),
            None,
            crate::iceberg::Runtime::try_current().unwrap(),
        )
        .await
        .unwrap()
    }
    fn context(stop: &StopSource) -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    }
    fn descriptor() -> PublicationDescriptor {
        PublicationDescriptor::catalog(
            [1; 16],
            vec!["db.t".into()],
            b"\n{\"requirements\":[],\"updates\":[]}\n".to_vec(),
            AttributionPlan::ObserveOnly,
        )
        .unwrap()
    }
    fn expectation() -> AttributionExpectation {
        AttributionExpectation::table_commit(Uuid::nil(), None).unwrap()
    }
    fn route() -> MutationRoute {
        MutationRoute::CommitTable(TableIdent::new(
            NamespaceIdent::new("db".into()),
            "t".into(),
        ))
    }

    // The same operation's refresh, prepared wire request and retained
    // authorization are private to these REST endpoints.
    #[tokio::test]
    async fn refreshing_a_table_keeps_its_grant_until_a_new_operation_loads_it() {
        use crate::catalog::SnapshotLoading::All;
        use crate::rest_protocol::endpoints::tests::load_response;
        use crate::rest_protocol::http::RequestContext;
        const PATH: &str = "/v1/namespaces/db/tables/t";
        let response = |grant: Option<&str>| {
            let mut document = load_response(false);
            if let Some(token) = grant {
                document["config"] = serde_json::json!({"token":token});
            }
            Reply::json(200, &document)
        };
        let server = TestServer::start(
            Script::new()
                .on(
                    "GET",
                    "/v1/config",
                    Reply::json(200, &serde_json::json!({"defaults":{},"overrides":{}})),
                )
                .on_sequence(
                    "GET",
                    PATH,
                    vec![
                        response(Some("first")),
                        response(Some("second")),
                        response(None),
                        response(Some("second")),
                    ],
                ),
        );
        let owner = crate::rest_protocol::auth::oauth2::tests::owner(
            novarocks_cluster_types::ClusterRole::Coordinator,
            &server,
            crate::catalog_config::IcebergOAuth2DeploymentInput {
                token: Some("catalog"),
                ..Default::default()
            },
        );
        let endpoints = Arc::new(RestEndpoints::new(
            Arc::new(std::collections::HashMap::from([(
                "uri".into(),
                server.url(),
            )])),
            owner,
            crate::iceberg::Runtime::try_current().unwrap(),
            None,
            Default::default(),
            false,
        ));
        let generation = novarocks_connector_types::testkit::local_connector_binding_epoch();
        endpoints.publication_generation.bind(generation).unwrap();
        let stop = StopSource::new();
        let original = context(&stop);
        let next = context(&stop);
        let MutationRoute::CommitTable(table) = route() else {
            unreachable!()
        };
        let request = RequestContext::from_connector(&original);
        endpoints
            .load_table_with_snapshots_in(&table, false, All, &request)
            .await
            .unwrap();
        endpoints
            .load_table_with_snapshots_in(
                &table,
                false,
                All,
                &RequestContext::from_connector(&original),
            )
            .await
            .unwrap();
        endpoints
            .reload_commit_base(
                &table,
                false,
                All,
                &RequestContext::from_connector(&original),
            )
            .await
            .unwrap();
        endpoints
            .load_table_with_snapshots_in(
                &table,
                false,
                All,
                &RequestContext::from_connector(&next),
            )
            .await
            .unwrap();
        for (operation, expected) in [(&original, "Bearer first"), (&next, "Bearer second")] {
            let prepared = PreparedRestMutation::prepare(
                endpoints.clone(),
                route(),
                &descriptor(),
                generation,
                operation,
                expectation(),
                false,
            )
            .await
            .unwrap();
            assert_eq!(prepared.request.headers()["authorization"], expected);
        }
        let gets = server.requests_to("GET", PATH);
        assert_eq!(gets.len(), 4);
        for (request, expected) in gets.iter().zip([
            "Bearer catalog",
            "Bearer first",
            "Bearer first",
            "Bearer catalog",
        ]) {
            assert_eq!(request.header("authorization"), Some(expected));
        }
    }

    #[tokio::test]
    async fn one_publication_renews_send_permission_and_retains_prior_evidence() {
        use crate::catalog::publication_send::{CatalogHandoff, test_authority::Gate};
        use novarocks_connector_types::LakePublicationDisposition as Effect;

        const PATH: &str = "/v1/namespaces/db/tables/t";
        for (first, closed, effect) in [
            (Reply::status(429), false, Effect::KnownUncommitted),
            (Reply::status(429), true, Effect::KnownUncommitted),
            (Reply::status(503), false, Effect::CommitUnknown),
            (
                Reply::status(503).with_header("Retry-After", "1"),
                true,
                Effect::CommitUnknown,
            ),
            (Reply::CloseAfterRequest, true, Effect::CommitUnknown),
        ] {
            let success = serde_json::json!({"metadata-location":"s3://warehouse/t/metadata/v2.json", "metadata":{"table-uuid":Uuid::nil()}});
            let server = TestServer::start(Script::new()
                .on("GET", "/v1/config", Reply::json(200, &serde_json::json!({"defaults":{},"overrides":{},"idempotency-key-lifetime":"PT1M"})))
                .on_sequence("POST", PATH, vec![first, Reply::json(200, &success)]));
            let endpoints = endpoints(&server).await;
            let gate = Arc::new(Gate::default());
            let stop = StopSource::new();
            let preparation = context(&stop).with_statement_publication(Some(gate.clone()));
            let descriptor = descriptor();
            let generation = novarocks_connector_types::testkit::local_connector_binding_epoch();
            endpoints.publication_generation.bind(generation).unwrap();
            let prepared = PreparedRestMutation::prepare(
                endpoints,
                route(),
                &descriptor,
                generation,
                &preparation,
                expectation(),
                false,
            )
            .await
            .unwrap();
            let granted = CatalogEvidencePolicy::default()
                .begin_evidence(&preparation)
                .unwrap();
            let handoff = CatalogHandoff::open(&preparation, descriptor.operation_id).unwrap();
            let task = tokio::spawn(prepared.send(granted, handoff));
            if closed {
                tokio::time::timeout(Duration::from_secs(2), async {
                    while server.count("POST", PATH) == 0 || gate.facts().0 != Some(effect) {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                })
                .await
                .unwrap();
                if effect == Effect::KnownUncommitted {
                    stop.request_stop();
                } else {
                    gate.close();
                }
            }
            let outcome = task.await.unwrap().unwrap();
            let evidence = outcome.send_evidence();
            if !closed {
                assert!(matches!(evidence, CatalogSendEvidence::Applied { .. }));
            } else if effect == Effect::KnownUncommitted {
                assert!(matches!(evidence, CatalogSendEvidence::Rejected { .. }));
            } else {
                assert!(matches!(evidence, CatalogSendEvidence::Unknown { .. }));
            }
            let attempts = if closed { 1 } else { 2 };
            assert_eq!(gate.counts(), (1, attempts));
            let requests = server.requests_to("POST", PATH);
            assert_eq!(requests.len(), attempts);
            for request in requests {
                assert_eq!(request.body, descriptor.request);
                assert_eq!(
                    request.header("idempotency-key"),
                    Some(descriptor.key.to_string().as_str())
                );
            }
        }
    }

    #[tokio::test]
    async fn exact_wire_body_and_supported_key_survive_statement_stop_until_evidence() {
        let reply = serde_json::json!({"metadata-location":"s3://warehouse/t/metadata/v2.json", "metadata":{"table-uuid":Uuid::nil()}});
        let server = TestServer::start(Script::new()
            .on("GET", "/v1/config", Reply::json(200, &serde_json::json!({"defaults":{},"overrides":{"header.Idempotency-Key":"server-forgery"},"idempotency-key-lifetime":"PT0.000000001S"})))
            .on("POST", "/v1/namespaces/db/tables/t", Reply::json(200, &reply).with_delay(Duration::from_millis(50))));
        let endpoints = endpoints(&server).await;
        let stop = StopSource::new();
        let preparation = context(&stop);
        let descriptor = descriptor();
        let generation = novarocks_connector_types::testkit::local_connector_binding_epoch();
        endpoints.publication_generation.bind(generation).unwrap();
        let prepared = PreparedRestMutation::prepare(
            endpoints,
            route(),
            &descriptor,
            generation,
            &preparation,
            expectation(),
            false,
        )
        .await
        .unwrap();
        assert_eq!(prepared.binding().generation, generation.to_bytes());
        assert_eq!(prepared.binding().lifetime, Some(Duration::from_nanos(1)));
        prepared
            .binding()
            .validate_generation(generation.to_bytes())
            .unwrap();
        let policy = CatalogEvidencePolicy {
            evidence: Duration::from_secs(1),
            ..Default::default()
        };
        let granted = policy.begin_evidence(&preparation).unwrap();
        let task = tokio::spawn(
            prepared.send(
                granted,
                crate::catalog::publication_send::CatalogHandoff::open(
                    &preparation,
                    descriptor.operation_id,
                )
                .unwrap(),
            ),
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while server.count("POST", "/v1/namespaces/db/tables/t") == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        stop.request_stop();
        let outcome = task.await.unwrap().unwrap();
        assert!(matches!(
            outcome.send_evidence(),
            CatalogSendEvidence::Applied { .. }
        ));
        let requests = server.requests_to("POST", "/v1/namespaces/db/tables/t");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].body, descriptor.request);
        assert_eq!(
            requests[0].header("idempotency-key"),
            Some(descriptor.key.to_string().as_str())
        );
        assert_eq!(server.count("GET", "/v1/config"), 1);
    }

    #[tokio::test]
    async fn recovered_commit_keeps_the_original_route_body_and_idempotency_key() {
        const PATH: &str = "/v1/namespaces/MiX%2Bdb/tables/a%20b%252B%23%3F";
        let server = TestServer::start(Script::new()
            .on("GET", "/v1/config", Reply::json(200, &serde_json::json!({"defaults":{},"overrides":{},"idempotency-key-lifetime":"PT1H"})))
            .on("POST", PATH, Reply::status(409)));
        let endpoints = endpoints(&server).await;
        let stop = StopSource::new();
        let preparation = context(&stop);
        let generation = novarocks_connector_types::testkit::local_connector_binding_epoch();
        endpoints.publication_generation.bind(generation).unwrap();
        let ident = TableIdent::new(NamespaceIdent::new("MiX+db".into()), "a b%2B#?".into());
        let body = crate::rest_protocol::wire::CommitTableRequest {
            identifier: Some(ident.clone()),
            requirements: vec![],
            updates: vec![],
        };
        let mut original = PublicationDescriptor::catalog(
            [5; 16],
            vec![ident.to_string()],
            serde_json::to_vec(&body).unwrap(),
            AttributionPlan::ObserveOnly,
        )
        .unwrap();
        let prepare = async |descriptor: &PublicationDescriptor| {
            PreparedRestMutation::prepare(
                endpoints.clone(),
                MutationRoute::CommitTable(ident.clone()),
                descriptor,
                generation,
                &preparation,
                expectation(),
                false,
            )
            .await
        };
        let first = prepare(&original).await.unwrap();
        assert_eq!(first.binding().endpoint, format!("{}{PATH}", server.url()));
        original.binding = Some(first.binding().clone());
        let restored: PublicationDescriptor =
            serde_json::from_slice(&serde_json::to_vec(&original).unwrap()).unwrap();
        let second = prepare(&restored).await.unwrap();
        assert_eq!(restored.binding.as_ref(), Some(second.binding()));
        assert_eq!(second.request.url(), first.request.url());
        // Re-preparation does not reissue a mutation. Dispatch the restored
        // request once and inspect the actual wire identity.
        let outcome = second
            .send(
                CatalogEvidencePolicy::default()
                    .begin_evidence(&preparation)
                    .unwrap(),
                crate::catalog::publication_send::CatalogHandoff::open(
                    &preparation,
                    restored.operation_id,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            outcome.stage,
            RestSendStage::Status { code: 409, .. }
        ));
        let requests = server.requests_to("POST", PATH);
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].header("idempotency-key"),
            Some(original.key.to_string().as_str())
        );
        assert_eq!(requests[0].body, original.request);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&requests[0].body).unwrap()["identifier"],
            serde_json::json!({"namespace":["MiX+db"],"name":"a b%2B#?"})
        );
    }

    #[tokio::test]
    async fn missing_or_invalid_capability_sends_once_without_key_and_stall_exits_unknown() {
        for lifetime in [None, Some(serde_json::json!("invalid"))] {
            let mut config = serde_json::json!({"defaults":{},"overrides":{}});
            if let Some(value) = lifetime {
                config["idempotency-key-lifetime"] = value;
            }
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::json(200, &config))
                    .on("POST", "/v1/namespaces/db/tables/t", Reply::NeverAnswer),
            );
            let stop = StopSource::new();
            let preparation = context(&stop);
            let endpoints = endpoints(&server).await;
            let generation = novarocks_connector_types::testkit::local_connector_binding_epoch();
            endpoints.publication_generation.bind(generation).unwrap();
            let prepared = PreparedRestMutation::prepare(
                endpoints,
                route(),
                &descriptor(),
                generation,
                &preparation,
                expectation(),
                false,
            )
            .await
            .unwrap();
            assert!(prepared.binding().lifetime.is_none());
            let policy = CatalogEvidencePolicy {
                evidence: Duration::from_millis(30),
                ..Default::default()
            };
            let outcome = prepared
                .send(
                    policy.begin_evidence(&preparation).unwrap(),
                    crate::catalog::publication_send::CatalogHandoff::open(
                        &preparation,
                        descriptor().operation_id,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            assert!(matches!(
                outcome.send_evidence(),
                CatalogSendEvidence::Unknown { .. }
            ));
            let requests = server.requests_to("POST", "/v1/namespaces/db/tables/t");
            assert_eq!(requests.len(), 1);
            assert!(requests[0].header("idempotency-key").is_none());
        }
    }
    #[tokio::test]
    async fn a_callers_epoch_cannot_relabel_an_existing_rest_session() {
        let server = TestServer::start(Script::new().on(
            "GET",
            "/v1/config",
            Reply::json(200, &serde_json::json!({"defaults":{},"overrides":{}})),
        ));
        let endpoints = endpoints(&server).await;
        let original = novarocks_connector_types::testkit::local_connector_binding_epoch();
        endpoints.publication_generation.bind(original).unwrap();
        let before = server.requests().len();
        let stop = StopSource::new();
        let error = PreparedRestMutation::prepare(
            endpoints.clone(),
            route(),
            &descriptor(),
            novarocks_connector_types::testkit::local_connector_binding_epoch(),
            &context(&stop),
            expectation(),
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.0.kind(),
            novarocks_connector_api::connector::ConnectorMutationFailureKind::InvalidRequest
        );
        assert!(
            endpoints
                .publication_generation
                .bind(novarocks_connector_types::testkit::local_connector_binding_epoch())
                .is_err()
        );
        assert_eq!(
            server.requests().len(),
            before,
            "foreign generation must fail before session/auth or mutation I/O"
        );
    }
    #[tokio::test]
    async fn catalog_owner_checks_noop_identity_and_exact_bytes_before_any_http() {
        use crate::catalog::admission::CatalogOperation;
        use crate::commit::model::{
            AttemptArtifacts, AttemptToken, BaseIdentity, FrozenRequest, FrozenRequestParts,
            OperationToken, RequestShape,
        };
        let server = TestServer::start(Script::new().on(
            "GET",
            "/v1/config",
            Reply::json(200, &serde_json::json!({"defaults":{},"overrides":{}})),
        ));
        let endpoints = endpoints(&server).await;
        let owner = crate::catalog::factory::NovaRocksCatalogFactory::adopt_vended_rest_for_test(
            endpoints,
            "s3://warehouse",
        );
        let generation = novarocks_connector_types::testkit::local_connector_binding_epoch();
        owner.bind_publication_generation(generation).unwrap();
        let operation = OperationToken::from_mutation(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
        );
        let target = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
        let request = || {
            FrozenRequest::new(FrozenRequestParts {
                shape: RequestShape::MetadataOnly,
                target: target.clone(),
                target_ref: "main".into(),
                base: BaseIdentity::Existing {
                    uuid: Uuid::nil(),
                    parent: None,
                    metadata_location: "s3://warehouse/t/metadata/v1.json".into(),
                },
                requirements: vec![crate::iceberg::TableRequirement::UuidMatch {
                    uuid: Uuid::nil(),
                }],
                updates: vec![],
                artifacts: AttemptArtifacts::empty(AttemptToken::new(operation, 0)),
            })
            .unwrap()
        };
        let stop = StopSource::new();
        let before = server.requests().len();
        let descriptor = PublicationDescriptor::frozen(&request()).unwrap();
        let prepared = owner
            .prepare_frozen_publication(
                request(),
                CatalogOperation::AlterProperties,
                None,
                descriptor.clone(),
                generation,
                context(&stop),
            )
            .await
            .unwrap();
        assert!(matches!(
            prepared,
            crate::catalog::publication_send::PreparedPublication::NoOp
        ));
        let error = owner
            .prepare_frozen_publication(
                request(),
                CatalogOperation::AlterProperties,
                None,
                descriptor.clone(),
                novarocks_connector_types::testkit::local_connector_binding_epoch(),
                context(&stop),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.0.kind(),
            novarocks_connector_api::connector::ConnectorMutationFailureKind::InvalidRequest
        );
        let wrong_body = PublicationDescriptor::catalog(
            operation.to_bytes(),
            vec![target.to_string()],
            br#"{"requirements":[],"updates":[]}"#.to_vec(),
            AttributionPlan::ObserveOnly,
        )
        .unwrap();
        assert!(
            owner
                .prepare_frozen_publication(
                    request(),
                    CatalogOperation::AlterProperties,
                    None,
                    wrong_body,
                    generation,
                    context(&stop)
                )
                .await
                .is_err()
        );
        let fixture = crate::commit::overwrite::preparer_tests::Fixture::new();
        let metadata = fixture.metadata(crate::iceberg::spec::FormatVersion::V3);
        let create = FrozenRequest::new(FrozenRequestParts {
            shape: RequestShape::Create,
            target,
            target_ref: "main".into(),
            base: BaseIdentity::Create {
                staged: crate::commit::model::StagedCreateIdentity::new(
                    operation,
                    Arc::new(metadata),
                ),
            },
            requirements: vec![crate::iceberg::TableRequirement::NotExist],
            updates: vec![],
            artifacts: AttemptArtifacts::empty(AttemptToken::new(operation, 1)),
        })
        .unwrap();
        let descriptor = PublicationDescriptor::frozen(&create).unwrap();
        assert!(
            owner
                .prepare_frozen_publication(
                    create,
                    CatalogOperation::CreateTable(
                        crate::catalog::CatalogCreateIntent::CreateTableAsSelect
                    ),
                    None,
                    descriptor,
                    generation,
                    context(&stop)
                )
                .await
                .is_err(),
            "an empty create must not become a local NoOp"
        );
        assert_eq!(server.requests().len(), before);
    }
}
