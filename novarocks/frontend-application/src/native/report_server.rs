//! Frontend-owned report-only native endpoint.

use std::net::SocketAddr;
use std::sync::Arc;

use crate::topology::ClusterBackendService;
use novarocks_proto_codec::membership::{
    BackendAnnounceRejectionReason, BackendAnnounceRequest, BackendAnnounceResult,
};
use novarocks_proto_codec::{ProtocolError, ProtocolErrorKind};
use novarocks_proto_models::{catalog, filter, novarocks as proto};

use crate::query_execution::lifecycle_diagnostics::{
    QueryLifecycleConvergenceReader, QueryLifecycleConvergenceSnapshot,
    RuntimeFilterTerminalRollupSnapshot, RuntimeFilterTerminalRollupUnavailable,
};
use crate::query_execution::runtime_filter_terminal_rollup::{
    RuntimeFilterParticipantTerminalDetails, RuntimeFilterParticipantTerminalTelemetry,
    RuntimeFilterParticipantTerminalTelemetryValue, RuntimeFilterTerminalTotals,
    RuntimeFilterTerminalTotalsTelemetry, RuntimeFilterTerminalTotalsUnavailable,
};

use novarocks_native_adapter::generated::nova_rocks_grpc_server::NovaRocksGrpc;
use novarocks_native_adapter::{FrontendNativeTransport, NativeRpcListener};
use novarocks_native_trust::NativeTrust;

pub(crate) const LIFECYCLE_CONVERGENCE_DEBUG_PATH: &str = "/debug/query-lifecycle/latest";

#[derive(serde::Serialize)]
struct LifecycleConvergenceDebugSnapshot {
    execution_id: String,
    query_process_namespace: String,
    query_local_sequence: u64,
    query_attempt_id: u64,
    failure_fact: Option<Vec<u8>>,
    failure_detail: Option<String>,
    failure_site: Option<serde_json::Value>,
    worker_participations_converged: bool,
    runtime_filter: RuntimeFilterTerminalRollupDebug,
}

#[derive(serde::Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
enum RuntimeFilterTerminalRollupDebug {
    Available {
        participants: Vec<RuntimeFilterParticipantTerminalDebug>,
        totals: Box<RuntimeFilterTerminalTotalsDebug>,
    },
    Unavailable {
        reason: &'static str,
    },
}

#[derive(serde::Serialize)]
struct RuntimeFilterParticipantTerminalDebug {
    participant: RuntimeFilterParticipantDebug,
    telemetry: RuntimeFilterParticipantTelemetryDebug,
}

#[derive(serde::Serialize)]
struct RuntimeFilterParticipantDebug {
    process_id: String,
}

#[derive(serde::Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
enum RuntimeFilterParticipantTelemetryDebug {
    Available {
        channels: Vec<RuntimeFilterChannelDebug>,
        producer_streams: Vec<RuntimeFilterProducerStreamDebug>,
        transport_routes: Vec<RuntimeFilterTransportRouteDebug>,
        consumers: Vec<RuntimeFilterConsumerDebug>,
    },
    Unavailable {
        stage: String,
        code: String,
    },
}

#[derive(serde::Serialize)]
struct RuntimeFilterChannelDebug {
    channel_binding_id: u32,
    channel_id: u32,
    install_state: String,
    terminal_state: String,
    latest_published_logical_version: Option<u64>,
    published_count: u64,
    completed_count: u64,
    unavailable_count: u64,
    cancelled_count: u64,
}

#[derive(serde::Serialize)]
struct RuntimeFilterProducerStreamDebug {
    channel_binding_id: u32,
    channel_id: u32,
    producer_task_key: Option<RuntimeFilterUniqueIdDebug>,
    partition_id: u32,
    latest_accepted_sequence: Option<u64>,
    accepted_count: u64,
    duplicate_count: u64,
    stale_count: u64,
    conflict_count: u64,
    resource_limit_count: u64,
}

#[derive(serde::Serialize)]
struct RuntimeFilterTransportRouteDebug {
    channel_binding_id: u32,
    channel_id: u32,
    route_edge_id: u64,
    sent_count: u64,
    sent_bytes: u64,
    retried_count: u64,
    retried_bytes: u64,
    acked_count: u64,
    acked_bytes: u64,
    fail_open_count: u64,
    fail_open_bytes: u64,
}

#[derive(serde::Serialize)]
struct RuntimeFilterConsumerDebug {
    channel_binding_id: u32,
    channel_id: u32,
    consumer_binding_id: u32,
    task_key: Option<RuntimeFilterUniqueIdDebug>,
    latest_delivered_logical_version: Option<u64>,
    latest_applied_logical_version: Option<u64>,
    subscription_terminal: String,
    row_evaluations: u64,
    input_rows: u64,
    output_rows: u64,
}

#[derive(serde::Serialize)]
struct RuntimeFilterUniqueIdDebug {
    high: i64,
    low: i64,
}

#[derive(serde::Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
enum RuntimeFilterTerminalTotalsDebug {
    Available {
        channels: RuntimeFilterChannelTotalsDebug,
        producer_streams: RuntimeFilterProducerStreamTotalsDebug,
        transport_routes: RuntimeFilterTransportRouteTotalsDebug,
        consumers: RuntimeFilterConsumerTotalsDebug,
    },
    Unavailable {
        reason: &'static str,
    },
}

#[derive(serde::Serialize)]
struct RuntimeFilterChannelTotalsDebug {
    count: u64,
    published_count: u64,
    completed_count: u64,
    unavailable_count: u64,
    cancelled_count: u64,
}

#[derive(serde::Serialize)]
struct RuntimeFilterProducerStreamTotalsDebug {
    count: u64,
    accepted_count: u64,
    duplicate_count: u64,
    stale_count: u64,
    conflict_count: u64,
    resource_limit_count: u64,
}

#[derive(serde::Serialize)]
struct RuntimeFilterTransportRouteTotalsDebug {
    count: u64,
    sent_count: u64,
    sent_bytes: u64,
    retried_count: u64,
    retried_bytes: u64,
    acked_count: u64,
    acked_bytes: u64,
    fail_open_count: u64,
    fail_open_bytes: u64,
}

#[derive(serde::Serialize)]
struct RuntimeFilterConsumerTotalsDebug {
    count: u64,
    row_evaluations: u64,
    input_rows: u64,
    output_rows: u64,
}

pub(crate) fn lifecycle_convergence_debug_json(
    snapshot: QueryLifecycleConvergenceSnapshot,
) -> serde_json::Value {
    serde_json::to_value(lifecycle_convergence_debug_snapshot(snapshot))
        .expect("frontend lifecycle convergence debug snapshot is serializable")
}

fn lifecycle_convergence_debug_snapshot(
    snapshot: QueryLifecycleConvergenceSnapshot,
) -> LifecycleConvergenceDebugSnapshot {
    let attribution = snapshot
        .execution_id
        .query_id()
        .process_attribution()
        .expect("frontend query allocator always emits a positive local sequence");
    LifecycleConvergenceDebugSnapshot {
        execution_id: format!(
            "{}:{}:{}",
            snapshot.execution_id.query_id().high(),
            snapshot.execution_id.query_id().low(),
            snapshot.execution_id.attempt_id().get()
        ),
        query_process_namespace: attribution.namespace().to_string(),
        query_local_sequence: attribution.sequence().get(),
        query_attempt_id: snapshot.execution_id.attempt_id().get(),
        failure_fact: snapshot.failure.as_ref().map(|input| {
            prost::Message::encode_to_vec(&novarocks_task_codec::status::encode_failure_fact(
                input.fact(),
            ))
        }),
        failure_detail: snapshot
            .failure
            .as_ref()
            .map(|input| input.detail().as_str().to_owned()),
        failure_site: snapshot
            .failure
            .as_ref()
            .map(|input| failure_site_debug(input.site())),
        worker_participations_converged: snapshot.worker_participations_converged,
        runtime_filter: runtime_filter_terminal_rollup_debug(snapshot.runtime_filter),
    }
}

fn failure_site_debug(
    site: novarocks_query_application::execution_error::ExecutionFailureSite,
) -> serde_json::Value {
    use novarocks_query_application::execution_error::ExecutionFailureSite as S;
    use novarocks_task_codec::identity::{encode_participation_ref, encode_task_identity};
    use prost::Message;
    use serde_json::json;
    match site {
        S::Task { identity, phase } => {
            json!({"kind":"task", "identity":encode_task_identity(identity).encode_to_vec(), "phase":match phase { novarocks_execution_contract::TaskFailurePhase::Preparation=>"preparation", novarocks_execution_contract::TaskFailurePhase::Execution=>"execution" }})
        }
        S::TaskControl { identity } => {
            json!({"kind":"task-control", "identity":encode_task_identity(identity).encode_to_vec()})
        }
        S::Operation {
            participation,
            operation_id,
            kind,
        } => {
            json!({"kind":"operation", "participation":encode_participation_ref(participation).encode_to_vec(), "operation_id":operation_id.to_bytes(), "operation_kind":kind.as_str()})
        }
        S::RootRead { root } => {
            json!({"kind":"root-read", "root":encode_task_identity(root).encode_to_vec()})
        }
        S::Backend { process } => json!({"kind":"backend", "process":process.to_string()}),
        S::Coordinator => json!({"kind":"coordinator"}),
    }
}

fn runtime_filter_terminal_rollup_debug(
    snapshot: RuntimeFilterTerminalRollupSnapshot,
) -> RuntimeFilterTerminalRollupDebug {
    match snapshot {
        RuntimeFilterTerminalRollupSnapshot::Available(rollup) => {
            RuntimeFilterTerminalRollupDebug::Available {
                participants: rollup
                    .participants
                    .into_iter()
                    .map(runtime_filter_participant_debug)
                    .collect(),
                totals: Box::new(runtime_filter_totals_debug(rollup.totals)),
            }
        }
        RuntimeFilterTerminalRollupSnapshot::Unavailable(reason) => {
            RuntimeFilterTerminalRollupDebug::Unavailable {
                reason: runtime_filter_rollup_unavailable_reason(reason),
            }
        }
    }
}

fn runtime_filter_rollup_unavailable_reason(
    reason: RuntimeFilterTerminalRollupUnavailable,
) -> &'static str {
    match reason {
        RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete => {
            "terminal-outcomes-incomplete"
        }
    }
}

fn runtime_filter_participant_debug(
    participant: RuntimeFilterParticipantTerminalTelemetry,
) -> RuntimeFilterParticipantTerminalDebug {
    let participant_identity = RuntimeFilterParticipantDebug {
        process_id: participant.participant.process_id.to_string(),
    };
    let telemetry = match participant.telemetry {
        RuntimeFilterParticipantTerminalTelemetryValue::Available(details) => {
            runtime_filter_participant_available_debug(details)
        }
        RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(unavailable) => {
            RuntimeFilterParticipantTelemetryDebug::Unavailable {
                stage: unavailable.stage,
                code: unavailable.code,
            }
        }
    };
    RuntimeFilterParticipantTerminalDebug {
        participant: participant_identity,
        telemetry,
    }
}

fn runtime_filter_participant_available_debug(
    details: RuntimeFilterParticipantTerminalDetails,
) -> RuntimeFilterParticipantTelemetryDebug {
    RuntimeFilterParticipantTelemetryDebug::Available {
        channels: details
            .channels
            .into_iter()
            .map(|channel| RuntimeFilterChannelDebug {
                channel_binding_id: channel.channel_binding_id,
                channel_id: channel.channel_id,
                install_state: proto::QueryTerminalRuntimeFilterChannelInstallStateV1::try_from(
                    channel.install_state,
                )
                .expect("validated runtime-filter channel install state")
                .as_str_name()
                .to_owned(),
                terminal_state: proto::QueryTerminalRuntimeFilterChannelTerminalStateV1::try_from(
                    channel.terminal_state,
                )
                .expect("validated runtime-filter channel terminal state")
                .as_str_name()
                .to_owned(),
                latest_published_logical_version: channel.latest_published_logical_version,
                published_count: channel.published_count,
                completed_count: channel.completed_count,
                unavailable_count: channel.unavailable_count,
                cancelled_count: channel.cancelled_count,
            })
            .collect(),
        producer_streams: details
            .producer_streams
            .into_iter()
            .map(|stream| RuntimeFilterProducerStreamDebug {
                channel_binding_id: stream.channel_binding_id,
                channel_id: stream.channel_id,
                producer_task_key: stream.producer_task_key.map(runtime_filter_unique_id_debug),
                partition_id: stream.partition_id,
                latest_accepted_sequence: stream.latest_accepted_sequence,
                accepted_count: stream.accepted_count,
                duplicate_count: stream.duplicate_count,
                stale_count: stream.stale_count,
                conflict_count: stream.conflict_count,
                resource_limit_count: stream.resource_limit_count,
            })
            .collect(),
        transport_routes: details
            .transport_routes
            .into_iter()
            .map(|route| RuntimeFilterTransportRouteDebug {
                channel_binding_id: route.channel_binding_id,
                channel_id: route.channel_id,
                route_edge_id: route.route_edge_id,
                sent_count: route.sent_count,
                sent_bytes: route.sent_bytes,
                retried_count: route.retried_count,
                retried_bytes: route.retried_bytes,
                acked_count: route.acked_count,
                acked_bytes: route.acked_bytes,
                fail_open_count: route.fail_open_count,
                fail_open_bytes: route.fail_open_bytes,
            })
            .collect(),
        consumers: details
            .consumers
            .into_iter()
            .map(|consumer| RuntimeFilterConsumerDebug {
                channel_binding_id: consumer.channel_binding_id,
                channel_id: consumer.channel_id,
                consumer_binding_id: consumer.consumer_binding_id,
                task_key: consumer.task_key.map(runtime_filter_unique_id_debug),
                latest_delivered_logical_version: consumer.latest_delivered_logical_version,
                latest_applied_logical_version: consumer.latest_applied_logical_version,
                subscription_terminal:
                    proto::QueryTerminalRuntimeFilterSubscriptionTerminalV1::try_from(
                        consumer.subscription_terminal,
                    )
                    .expect("validated runtime-filter subscription terminal state")
                    .as_str_name()
                    .to_owned(),
                row_evaluations: consumer.row_evaluations,
                input_rows: consumer.input_rows,
                output_rows: consumer.output_rows,
            })
            .collect(),
    }
}

fn runtime_filter_unique_id_debug(
    id: novarocks_proto_models::common::UniqueId,
) -> RuntimeFilterUniqueIdDebug {
    RuntimeFilterUniqueIdDebug {
        high: id.hi,
        low: id.lo,
    }
}

fn runtime_filter_totals_debug(
    totals: RuntimeFilterTerminalTotalsTelemetry,
) -> RuntimeFilterTerminalTotalsDebug {
    match totals {
        RuntimeFilterTerminalTotalsTelemetry::Available(totals) => {
            runtime_filter_available_totals_debug(totals)
        }
        RuntimeFilterTerminalTotalsTelemetry::Unavailable(reason) => {
            RuntimeFilterTerminalTotalsDebug::Unavailable {
                reason: match reason {
                    RuntimeFilterTerminalTotalsUnavailable::ParticipantTelemetryUnavailable => {
                        "participant-telemetry-unavailable"
                    }
                    RuntimeFilterTerminalTotalsUnavailable::CounterOverflow => "counter-overflow",
                },
            }
        }
    }
}

fn runtime_filter_available_totals_debug(
    totals: RuntimeFilterTerminalTotals,
) -> RuntimeFilterTerminalTotalsDebug {
    RuntimeFilterTerminalTotalsDebug::Available {
        channels: RuntimeFilterChannelTotalsDebug {
            count: totals.channels.count,
            published_count: totals.channels.published_count,
            completed_count: totals.channels.completed_count,
            unavailable_count: totals.channels.unavailable_count,
            cancelled_count: totals.channels.cancelled_count,
        },
        producer_streams: RuntimeFilterProducerStreamTotalsDebug {
            count: totals.producer_streams.count,
            accepted_count: totals.producer_streams.accepted_count,
            duplicate_count: totals.producer_streams.duplicate_count,
            stale_count: totals.producer_streams.stale_count,
            conflict_count: totals.producer_streams.conflict_count,
            resource_limit_count: totals.producer_streams.resource_limit_count,
        },
        transport_routes: RuntimeFilterTransportRouteTotalsDebug {
            count: totals.transport_routes.count,
            sent_count: totals.transport_routes.sent_count,
            sent_bytes: totals.transport_routes.sent_bytes,
            retried_count: totals.transport_routes.retried_count,
            retried_bytes: totals.transport_routes.retried_bytes,
            acked_count: totals.transport_routes.acked_count,
            acked_bytes: totals.transport_routes.acked_bytes,
            fail_open_count: totals.transport_routes.fail_open_count,
            fail_open_bytes: totals.transport_routes.fail_open_bytes,
        },
        consumers: RuntimeFilterConsumerTotalsDebug {
            count: totals.consumers.count,
            row_evaluations: totals.consumers.row_evaluations,
            input_rows: totals.consumers.input_rows,
            output_rows: totals.consumers.output_rows,
        },
    }
}

#[derive(Clone)]
struct FrontendReportService {
    membership: Arc<ClusterBackendService>,
    deployment_id: String,
}

impl FrontendReportService {
    fn rejected(rpc_name: &str) -> tonic::Status {
        tonic::Status::failed_precondition(format!(
            "report-only NovaRocksGrpc endpoint rejects local execution RPC: {rpc_name}"
        ))
    }
}

#[tonic::async_trait]
impl NovaRocksGrpc for FrontendReportService {
    type ExchangeStream = tokio_stream::Empty<Result<proto::ExchangeResponse, tonic::Status>>;

    async fn exchange(
        &self,
        _request: tonic::Request<tonic::Streaming<proto::ExchangeRequest>>,
    ) -> Result<tonic::Response<Self::ExchangeStream>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange is retired; use DeliverExchangeUnit",
        ))
    }

    type SubscribeExchangeGrantsStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<proto::ExchangeGrantBatch, tonic::Status>>
                + Send
                + 'static,
        >,
    >;

    async fn deliver_exchange_unit(
        &self,
        _request: tonic::Request<proto::DeliverExchangeUnitRequest>,
    ) -> Result<tonic::Response<proto::DeliverExchangeUnitResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange unit delivery is not installed",
        ))
    }

    async fn register_exchange_demand(
        &self,
        _request: tonic::Request<proto::RegisterExchangeDemandRequest>,
    ) -> Result<tonic::Response<proto::RegisterExchangeDemandResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange demand registration is not installed",
        ))
    }

    async fn subscribe_exchange_grants(
        &self,
        _request: tonic::Request<proto::SubscribeExchangeGrantsRequest>,
    ) -> Result<tonic::Response<Self::SubscribeExchangeGrantsStream>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange grant subscription is not installed",
        ))
    }

    type SubscribeTaskStatusStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<proto::TaskStatusStreamEvent, tonic::Status>>
                + Send
                + 'static,
        >,
    >;

    async fn announce_backend(
        &self,
        request: tonic::Request<proto::AnnounceBackendRequest>,
    ) -> Result<tonic::Response<proto::AnnounceBackendResponse>, tonic::Status> {
        let raw = request.into_inner();
        let announce = match self.membership.required_catalog_manifest_version() {
            Some(local) => BackendAnnounceRequest::parse_for_version(raw, local),
            None => BackendAnnounceRequest::parse(raw),
        }
        .map_err(status_from_contract_error)?;
        let descriptor = announce
            .descriptor()
            .and_then(|descriptor| descriptor.to_contract())
            .map_err(status_from_contract_error)?;
        let result = if descriptor.deployment_id() != self.deployment_id {
            BackendAnnounceResult::rejected(
                BackendAnnounceRejectionReason::DeploymentMismatch,
                "backend deployment does not match frontend deployment",
            )
        } else {
            self.membership
                .record_announce(
                    descriptor,
                    announce
                        .reported_state()
                        .map_err(status_from_contract_error)?,
                )
                .map(|()| BackendAnnounceResult::accepted(self.membership.announce_lease_ttl_ms()))
                .unwrap_or_else(|error| {
                    BackendAnnounceResult::rejected(
                        BackendAnnounceRejectionReason::DescriptorConflict,
                        error,
                    )
                })
        }
        .map_err(status_from_contract_error)?;
        Ok(tonic::Response::new(result.to_proto()))
    }

    async fn transmit_runtime_filter_envelope(
        &self,
        _request: tonic::Request<filter::RuntimeFilterEnvelope>,
    ) -> Result<tonic::Response<filter::RuntimeFilterEnvelopeResponse>, tonic::Status> {
        Err(Self::rejected("TransmitRuntimeFilterEnvelope"))
    }

    async fn fetch_result(
        &self,
        _request: tonic::Request<proto::FetchResultRequest>,
    ) -> Result<tonic::Response<proto::FetchResultResponse>, tonic::Status> {
        Err(Self::rejected("FetchResult"))
    }

    async fn prune_catalogs(
        &self,
        _request: tonic::Request<catalog::PruneCatalogsRequest>,
    ) -> Result<tonic::Response<catalog::PruneCatalogsResponse>, tonic::Status> {
        Err(Self::rejected("PruneCatalogs"))
    }

    async fn fetch_catalog_manifest_page(
        &self,
        _request: tonic::Request<proto::FetchCatalogManifestPageRequest>,
    ) -> Result<tonic::Response<proto::FetchCatalogManifestPageResponse>, tonic::Status> {
        Err(Self::rejected("FetchCatalogManifestPage"))
    }

    async fn heartbeat(
        &self,
        _request: tonic::Request<proto::HeartbeatRequest>,
    ) -> Result<tonic::Response<proto::HeartbeatResponse>, tonic::Status> {
        Err(Self::rejected("Heartbeat"))
    }

    async fn apply_task_operations(
        &self,
        _request: tonic::Request<proto::ApplyTaskOperationsRequest>,
    ) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
        Err(Self::rejected("ApplyTaskOperations"))
    }

    async fn apply_task_control_operations(
        &self,
        _request: tonic::Request<proto::ApplyTaskControlOperationsRequest>,
    ) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
        Err(Self::rejected("ApplyTaskControlOperations"))
    }

    async fn subscribe_task_status(
        &self,
        _request: tonic::Request<proto::SubscribeTaskStatusRequest>,
    ) -> Result<tonic::Response<Self::SubscribeTaskStatusStream>, tonic::Status> {
        Err(Self::rejected("SubscribeTaskStatus"))
    }

    async fn fetch_task_dynamic_filters(
        &self,
        _request: tonic::Request<proto::FetchTaskDynamicFiltersRequest>,
    ) -> Result<tonic::Response<proto::FetchTaskDynamicFiltersResponse>, tonic::Status> {
        Err(Self::rejected("FetchTaskDynamicFilters"))
    }

    async fn get_final_task_info(
        &self,
        _request: tonic::Request<proto::GetFinalTaskInfoRequest>,
    ) -> Result<tonic::Response<proto::GetFinalTaskInfoResponse>, tonic::Status> {
        Err(Self::rejected("GetFinalTaskInfo"))
    }

    async fn fetch_task_result(
        &self,
        _request: tonic::Request<proto::FetchTaskResultRequest>,
    ) -> Result<tonic::Response<proto::FetchResultResponse>, tonic::Status> {
        Err(Self::rejected("FetchTaskResult"))
    }

    async fn fetch_root_result(
        &self,
        _request: tonic::Request<proto::FetchRootResultRequest>,
    ) -> Result<tonic::Response<proto::FetchRootResultResponse>, tonic::Status> {
        Err(Self::rejected("FetchRootResult"))
    }
}

fn status_from_contract_error(error: ProtocolError) -> tonic::Status {
    let detail = error.detail().to_string();
    match error.kind() {
        ProtocolErrorKind::MissingField
        | ProtocolErrorKind::InvalidEnum
        | ProtocolErrorKind::InvalidValue
        | ProtocolErrorKind::OutOfRange
        | ProtocolErrorKind::DuplicateField
        | ProtocolErrorKind::InconsistentFields
        | ProtocolErrorKind::Unsupported
        | ProtocolErrorKind::VersionMismatch => tonic::Status::invalid_argument(detail),
        ProtocolErrorKind::Conflict => tonic::Status::already_exists(detail),
        ProtocolErrorKind::Capacity => tonic::Status::resource_exhausted(detail),
        ProtocolErrorKind::Domain(source) => status_from_domain_source(source),
        ProtocolErrorKind::CompileControl(cause) => match cause {
            novarocks_type_contract::CompileControlError::Source(source) => {
                status_from_domain_source(source)
            }
            novarocks_type_contract::CompileControlError::Cancelled => {
                tonic::Status::cancelled(detail)
            }
            novarocks_type_contract::CompileControlError::DeadlineExceeded => {
                tonic::Status::deadline_exceeded(detail)
            }
            novarocks_type_contract::CompileControlError::ResourceExhausted => {
                tonic::Status::resource_exhausted(detail)
            }
        },
    }
}

fn status_from_domain_source(
    source: &novarocks_failure_contract::SharedFailureCause,
) -> tonic::Status {
    use novarocks_failure_contract::{FailureClass, FailureProjection};
    let fact = source.failure_fact();
    // The original cause is local. RPC diagnostics only publish
    // neutral facts, never the caller's arbitrary source Display.
    let detail = format!(
        "native preparation {:?} refusal (reason {})",
        fact.class(),
        fact.reason()
    );
    match fact.class() {
        FailureClass::Data => tonic::Status::invalid_argument(detail),
        FailureClass::Unsupported => tonic::Status::unimplemented(detail),
        FailureClass::Dependency => tonic::Status::unavailable(detail),
        FailureClass::Resource => tonic::Status::resource_exhausted(detail),
        FailureClass::Representation => tonic::Status::data_loss(detail),
        FailureClass::Invariant | FailureClass::Unexpected => tonic::Status::internal(detail),
        // A control observation is not necessarily this RPC caller's cancellation.
        FailureClass::Control => tonic::Status::aborted(detail),
    }
}

/// Instance-owned report listener. The host exposes only lifecycle methods,
/// never a Tonic service or a Core listener handle.
pub struct FrontendReportListener {
    inner: NativeRpcListener,
}

impl FrontendReportListener {
    pub(crate) fn start(
        address: SocketAddr,
        membership: Arc<ClusterBackendService>,
        _convergence_reader: Arc<dyn QueryLifecycleConvergenceReader>,
        native_trust: Arc<NativeTrust>,
        native_transport: FrontendNativeTransport,
        native_ingress: novarocks_native_adapter::native_server::NativeIngressConfig,
        transport_admission: novarocks_native_adapter::native_transport_admission::NativeTransportAdmission,
    ) -> Result<Self, String> {
        Self::start_at_host(
            &address.ip().to_string(),
            address.port(),
            membership,
            native_trust,
            native_transport,
            native_ingress,
            transport_admission,
        )
    }

    pub(crate) fn start_from_host(
        host: &str,
        port: u16,
        membership: Arc<ClusterBackendService>,
        _convergence_reader: Arc<dyn QueryLifecycleConvergenceReader>,
        native_trust: Arc<NativeTrust>,
        native_transport: FrontendNativeTransport,
        native_ingress: novarocks_native_adapter::native_server::NativeIngressConfig,
        transport_admission: novarocks_native_adapter::native_transport_admission::NativeTransportAdmission,
    ) -> Result<Self, String> {
        Self::start_at_host(
            host,
            port,
            membership,
            native_trust,
            native_transport,
            native_ingress,
            transport_admission,
        )
    }

    fn start_at_host(
        host: &str,
        port: u16,
        membership: Arc<ClusterBackendService>,
        native_trust: Arc<NativeTrust>,
        native_transport: FrontendNativeTransport,
        native_ingress: novarocks_native_adapter::native_server::NativeIngressConfig,
        transport_admission: novarocks_native_adapter::native_transport_admission::NativeTransportAdmission,
    ) -> Result<Self, String> {
        let deployment_id = native_trust.deployment_id().as_str().to_string();
        let inner = NativeRpcListener::start_frontend_membership(
            host,
            port,
            FrontendReportService {
                membership,
                deployment_id,
            },
            native_trust,
            native_transport.incoming_adapter(),
            "frontend report endpoint",
            "frontend-report-grpc",
            || {},
            || crate::metrics::observe_native_trust_transport_rejection("report_listener"),
            native_ingress,
            transport_admission,
        )?;
        Ok(Self { inner })
    }

    pub const fn bound_addr(&self) -> SocketAddr {
        self.inner.bound_addr()
    }

    pub fn poll_failure(&mut self) -> Result<Option<String>, String> {
        self.inner.poll_failure()
    }

    pub fn stop(&mut self) -> Result<(), String> {
        self.inner.stop()
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn domain_source_uses_neutral_transport_projection_without_publishing_private_text() {
        use novarocks_type_contract::owned_resources::layout::LayoutResourceError;
        for (original, expected) in [
            (LayoutResourceError::SourceModel, tonic::Code::Internal),
            (
                LayoutResourceError::Arithmetic,
                tonic::Code::ResourceExhausted,
            ),
        ] {
            let error = novarocks_proto_codec::ProtocolError::from_domain(
                novarocks_proto_codec::FieldPath::root("original"),
                original,
            );
            let status = super::status_from_contract_error(error);
            assert_eq!(status.code(), expected);
            assert!(status.message().contains("reason"));
            assert!(!status.message().contains("allocation"));
        }
        let error = novarocks_proto_codec::ProtocolError::from_domain(
            novarocks_proto_codec::FieldPath::root("original"),
            novarocks_spi::connector::ConnectorError::new(
                novarocks_spi::connector::ConnectorErrorKind::Cancelled,
                "private authentication token",
            ),
        );
        let status = super::status_from_contract_error(error);
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert!(!status.message().contains("private authentication token"));
    }

    #[test]
    fn caller_control_source_projects_actual_category_without_cancellation_guess() {
        use novarocks_type_contract::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        for (raw, expected) in [
            (
                CompileControlError::from_domain(LayoutResourceError::SourceModel),
                tonic::Code::Internal,
            ),
            (
                CompileControlError::from_domain(LayoutResourceError::Arithmetic),
                tonic::Code::ResourceExhausted,
            ),
            (
                CompileControlError::Source(novarocks_failure_contract::SharedFailureCause::new(
                    novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                        "private capability detail".into(),
                    ),
                )),
                tonic::Code::Unimplemented,
            ),
        ] {
            let error = novarocks_proto_codec::ProtocolError::new(
                novarocks_proto_codec::FieldPath::root("original"),
                novarocks_proto_codec::ProtocolErrorKind::CompileControl(raw),
                "Cancelled: misleading diagnostic",
            );
            let status = super::status_from_contract_error(error);
            assert_eq!(status.code(), expected);
            assert!(!status.message().contains("misleading diagnostic"));
            assert!(!status.message().contains("private capability detail"));
            assert!(status.message().contains("reason"));
        }
    }

    #[test]
    fn pure_compile_protocol_control_uses_exact_transport_status() {
        use novarocks_type_contract::CompileControlError;
        for (cause, code) in [
            (CompileControlError::Cancelled, tonic::Code::Cancelled),
            (
                CompileControlError::DeadlineExceeded,
                tonic::Code::DeadlineExceeded,
            ),
            (
                CompileControlError::ResourceExhausted,
                tonic::Code::ResourceExhausted,
            ),
        ] {
            let error = novarocks_proto_codec::ProtocolError::new(
                novarocks_proto_codec::FieldPath::root("provider_payload"),
                novarocks_proto_codec::ProtocolErrorKind::CompileControl(cause.clone()),
                cause.to_string(),
            );
            assert_eq!(super::status_from_contract_error(error).code(), code);
        }
    }
    use std::net::SocketAddr;
    use std::sync::Arc;

    use super::{FrontendReportListener, lifecycle_convergence_debug_snapshot};
    use crate::query_execution::lifecycle_diagnostics::{
        QueryLifecycleConvergenceReader, RuntimeFilterTerminalRollupSnapshot,
        RuntimeFilterTerminalRollupUnavailable,
    };
    use crate::query_execution::runtime_filter_terminal_rollup::{
        RuntimeFilterParticipantTerminalDetails, RuntimeFilterParticipantTerminalTelemetry,
        RuntimeFilterParticipantTerminalTelemetryValue, RuntimeFilterTerminalParticipant,
        RuntimeFilterTerminalRollup, RuntimeFilterTerminalTotals,
        RuntimeFilterTerminalTotalsTelemetry, RuntimeFilterTerminalTotalsUnavailable,
    };
    use crate::topology::ClusterBackendService;
    use novarocks_native_adapter::FrontendNativeTransport;
    use novarocks_native_adapter::generated::nova_rocks_grpc_client::NovaRocksGrpcClient;
    use novarocks_native_trust::{
        DeploymentId, NativeCallerSubject, NativeTransportMode, NativeTrust, ValidatedSharedSecret,
    };
    use novarocks_proto_codec::lifecycle::{AttemptId, QueryExecutionId};
    use novarocks_proto_models::novarocks as proto;
    use novarocks_secret::SecretValue;
    use novarocks_types::QueryId;

    fn test_trust() -> Arc<NativeTrust> {
        Arc::new(NativeTrust::new(
            DeploymentId::parse("frontend-report-test").expect("deployment"),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .expect("secret"),
            NativeCallerSubject::parse("be@127.0.0.1:19040").expect("subject"),
            NativeTransportMode::Disabled,
        ))
    }

    struct EmptyConvergenceReader;

    impl QueryLifecycleConvergenceReader for EmptyConvergenceReader {
        fn latest_convergence_snapshot(
            &self,
        ) -> Option<crate::query_execution::lifecycle_diagnostics::QueryLifecycleConvergenceSnapshot>
        {
            None
        }
    }

    fn debug_snapshot_with_runtime_filter(
        runtime_filter: RuntimeFilterTerminalRollupSnapshot,
    ) -> crate::query_execution::lifecycle_diagnostics::QueryLifecycleConvergenceSnapshot {
        crate::query_execution::lifecycle_diagnostics::QueryLifecycleConvergenceSnapshot {
            execution_id: QueryExecutionId::new(
                QueryId::new(51, 52),
                AttemptId::new(1).expect("nonzero attempt"),
            )
            .expect("execution id"),
            primary_error: None,
            failure: None,
            worker_participations_converged: false,
            runtime_filter,
        }
    }

    fn available_runtime_filter_rollup(
        totals: RuntimeFilterTerminalTotalsTelemetry,
    ) -> RuntimeFilterTerminalRollup {
        RuntimeFilterTerminalRollup {
            participants: vec![RuntimeFilterParticipantTerminalTelemetry {
                participant: RuntimeFilterTerminalParticipant {
                    process_id: novarocks_types::BackendProcessId::new_v7(),
                },
                telemetry: RuntimeFilterParticipantTerminalTelemetryValue::Available(
                    RuntimeFilterParticipantTerminalDetails {
                        channels: vec![proto::QueryTerminalRuntimeFilterChannelV1 {
                            channel_binding_id: 3,
                            channel_id: 5,
                            install_state:
                                proto::QueryTerminalRuntimeFilterChannelInstallStateV1::Installed
                                    as i32,
                            terminal_state:
                                proto::QueryTerminalRuntimeFilterChannelTerminalStateV1::Completed
                                    as i32,
                            latest_published_logical_version: Some(4),
                            published_count: 2,
                            completed_count: 1,
                            unavailable_count: 0,
                            cancelled_count: 0,
                        }],
                        producer_streams: vec![proto::QueryTerminalRuntimeFilterProducerStreamV1 {
                            channel_binding_id: 3,
                            channel_id: 5,
                            producer_task_key: Some(novarocks_proto_models::common::UniqueId {
                                hi: 9,
                                lo: 10,
                            }),
                            partition_id: 0,
                            latest_accepted_sequence: Some(0),
                            accepted_count: 1,
                            duplicate_count: 1,
                            stale_count: 0,
                            conflict_count: 0,
                            resource_limit_count: 0,
                        }],
                        transport_routes: vec![proto::QueryTerminalRuntimeFilterTransportRouteV1 {
                            channel_binding_id: 3,
                            channel_id: 5,
                            route_edge_id: 13,
                            sent_count: 1,
                            sent_bytes: 64,
                            retried_count: 1,
                            retried_bytes: 64,
                            acked_count: 1,
                            acked_bytes: 64,
                            fail_open_count: 0,
                            fail_open_bytes: 0,
                        }],
                        consumers: vec![proto::QueryTerminalRuntimeFilterConsumerV1 {
                            channel_binding_id: 3,
                            channel_id: 5,
                            consumer_binding_id: 8,
                            task_key: Some(novarocks_proto_models::common::UniqueId {
                                hi: 12,
                                lo: 14,
                            }),
                            latest_delivered_logical_version: Some(4),
                            latest_applied_logical_version: Some(4),
                            subscription_terminal:
                                proto::QueryTerminalRuntimeFilterSubscriptionTerminalV1::Completed
                                    as i32,
                            row_evaluations: 9,
                            input_rows: 8,
                            output_rows: 7,
                        }],
                    },
                ),
            }],
            totals,
        }
    }

    #[test]
    fn query_lifecycle_convergence_debug_exposes_runtime_filter_details_and_totals() {
        let mut totals = RuntimeFilterTerminalTotals::default();
        totals.channels.count = 1;
        totals.channels.published_count = 2;
        totals.producer_streams.duplicate_count = 1;
        totals.transport_routes.retried_count = 1;
        totals.consumers.output_rows = 7;
        let value = serde_json::to_value(lifecycle_convergence_debug_snapshot(
            debug_snapshot_with_runtime_filter(RuntimeFilterTerminalRollupSnapshot::Available(
                available_runtime_filter_rollup(RuntimeFilterTerminalTotalsTelemetry::Available(
                    totals,
                )),
            )),
        ))
        .expect("serialize debug snapshot");

        assert_eq!(value["execution_id"], "51:52:1");
        assert_eq!(value["query_process_namespace"], "0x0000000000000033");
        assert_eq!(value["query_local_sequence"], 52);
        assert_eq!(value["query_attempt_id"], 1);
        assert_eq!(value["runtime_filter"]["kind"], "available");
        assert!(
            value["runtime_filter"]["participants"][0]["participant"]["process_id"]
                .as_str()
                .is_some()
        );
        assert_eq!(
            value["runtime_filter"]["participants"][0]["telemetry"]["channels"][0]["terminal_state"],
            "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_TERMINAL_STATE_V1_COMPLETED"
        );
        assert_eq!(
            value["runtime_filter"]["participants"][0]["telemetry"]["transport_routes"][0]["retried_count"],
            1
        );
        assert_eq!(
            value["runtime_filter"]["totals"]["transport_routes"]["retried_count"],
            1
        );
        assert_eq!(
            value["runtime_filter"]["totals"]["consumers"]["output_rows"],
            7
        );
    }

    #[test]
    fn terminal_observation_projects_original_attempt_input_without_claiming_logical_acceptance() {
        use novarocks_execution_contract::failure::FailureProjection;
        use novarocks_query_application::execution_error::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };
        let mut snapshot =
            debug_snapshot_with_runtime_filter(RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            ));
        let original = ExecutionFailureInput::new(
            QueryFailureReason::BackendLost.failure_fact(),
            novarocks_execution_contract::SafeDetail::truncating("original dependency refusal"),
            ExecutionFailureSite::Coordinator,
        );
        snapshot.failure = Some(original.clone());
        snapshot.worker_participations_converged = true;
        let json = super::lifecycle_convergence_debug_json(snapshot);
        let bytes: Vec<u8> = serde_json::from_value(json["failure_fact"].clone()).unwrap();
        use prost::Message;
        let wire =
            novarocks_proto_models::novarocks::FailureFact::decode(bytes.as_slice()).unwrap();
        let actual = novarocks_task_codec::status::decode_failure_fact(
            &wire,
            novarocks_proto_codec::FieldPath::root("test_observed_fact"),
        )
        .unwrap();
        assert_eq!(actual, original.fact());
        assert_eq!(json["failure_detail"], original.detail().as_str());
        assert_eq!(
            json["failure_site"],
            serde_json::json!({"kind":"coordinator"})
        );
        assert_eq!(json["worker_participations_converged"], true);
    }

    #[test]
    fn query_lifecycle_convergence_debug_marks_incomplete_terminal_rollup_unavailable() {
        let value = serde_json::to_value(lifecycle_convergence_debug_snapshot(
            debug_snapshot_with_runtime_filter(RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            )),
        ))
        .expect("serialize debug snapshot");

        assert_eq!(value["runtime_filter"]["kind"], "unavailable");
        assert_eq!(
            value["runtime_filter"]["reason"],
            "terminal-outcomes-incomplete"
        );
    }

    #[test]
    fn query_lifecycle_convergence_debug_keeps_participant_truth_when_totals_overflow() {
        let value = serde_json::to_value(lifecycle_convergence_debug_snapshot(
            debug_snapshot_with_runtime_filter(RuntimeFilterTerminalRollupSnapshot::Available(
                available_runtime_filter_rollup(RuntimeFilterTerminalTotalsTelemetry::Unavailable(
                    RuntimeFilterTerminalTotalsUnavailable::CounterOverflow,
                )),
            )),
        ))
        .expect("serialize debug snapshot");

        assert_eq!(value["runtime_filter"]["kind"], "available");
        assert_eq!(
            value["runtime_filter"]["participants"][0]["telemetry"]["producer_streams"][0]["duplicate_count"],
            1
        );
        assert_eq!(value["runtime_filter"]["totals"]["kind"], "unavailable");
        assert_eq!(
            value["runtime_filter"]["totals"]["reason"],
            "counter-overflow"
        );
    }

    #[tokio::test]
    async fn report_listener_rejects_missing_invalid_and_duplicate_authorization_before_dispatch() {
        let trust = test_trust();
        let mut server = FrontendReportListener::start(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            Arc::new(ClusterBackendService::new_transient_for_test(1)),
            Arc::new(EmptyConvergenceReader),
            Arc::clone(&trust),
            FrontendNativeTransport::plaintext(),
            novarocks_native_adapter::native_server::NativeIngressConfig::default(),
            novarocks_native_adapter::native_transport_admission::NativeTransportAdmission::frontend(None).unwrap(),
        )
        .expect("start frontend report server");

        for (authorization, duplicate) in [
            (None, false),
            (Some("Bearer invalid"), false),
            (Some("Bearer invalid"), true),
        ] {
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://{}", server.bound_addr()))
                    .expect("report endpoint")
                    .connect()
                    .await
                    .expect("connect report client");
            let mut client = NovaRocksGrpcClient::new(channel);
            let mut request = tonic::Request::new(proto::AnnounceBackendRequest::default());
            if let Some(authorization) = authorization {
                request
                    .metadata_mut()
                    .append("authorization", authorization.parse().expect("metadata"));
            }
            if duplicate {
                request
                    .metadata_mut()
                    .append("authorization", "Bearer another".parse().expect("metadata"));
            }
            let error = client
                .announce_backend(request)
                .await
                .expect_err("listener must reject unauthenticated request");
            assert_eq!(error.code(), tonic::Code::Unauthenticated);
        }

        server.stop().expect("stop frontend report server");
    }

    #[tokio::test]
    async fn report_listener_rejects_unauthenticated_requests_without_exposing_management_metrics()
    {
        let convergence_reader: Arc<dyn QueryLifecycleConvergenceReader> =
            Arc::new(EmptyConvergenceReader);
        let trust = test_trust();
        let mut server = FrontendReportListener::start(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            Arc::new(ClusterBackendService::new_transient_for_test(1)),
            convergence_reader,
            trust,
            FrontendNativeTransport::plaintext(),
            novarocks_native_adapter::native_server::NativeIngressConfig::default(),
            novarocks_native_adapter::native_transport_admission::NativeTransportAdmission::frontend(None).unwrap(),
        )
        .expect("start frontend report server");

        let channel =
            tonic::transport::Endpoint::from_shared(format!("http://{}", server.bound_addr()))
                .expect("report endpoint")
                .connect()
                .await
                .expect("connect report client");
        let mut client = NovaRocksGrpcClient::new(channel);
        let error = client
            .announce_backend(proto::AnnounceBackendRequest::default())
            .await
            .expect_err("missing authorization must not reach the report domain");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);

        server.stop().expect("stop frontend report server");
    }
}
