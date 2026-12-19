//! Read-only projection of the original query convergence facts.

use crate::query_execution::lifecycle_diagnostics::{
    QueryLifecycleConvergenceSnapshot, RuntimeFilterTerminalRollupSnapshot,
    RuntimeFilterTerminalRollupUnavailable,
};
use crate::query_execution::runtime_filter_terminal_rollup::{
    RuntimeFilterParticipantTerminalDetails, RuntimeFilterParticipantTerminalTelemetry,
    RuntimeFilterParticipantTerminalTelemetryValue, RuntimeFilterTerminalTotals,
    RuntimeFilterTerminalTotalsTelemetry, RuntimeFilterTerminalTotalsUnavailable,
};

use novarocks_proto::novarocks as proto;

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
    worker_node_executions_converged: bool,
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
        .expect("coordinator lifecycle convergence debug snapshot is serializable")
}

fn lifecycle_convergence_debug_snapshot(
    snapshot: QueryLifecycleConvergenceSnapshot,
) -> LifecycleConvergenceDebugSnapshot {
    let attribution = snapshot
        .execution_id
        .query_id()
        .process_attribution()
        .expect("coordinator query allocator always emits a positive local sequence");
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
            prost::Message::encode_to_vec(&novarocks_rpc_codec::status::encode_failure_fact(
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
        worker_node_executions_converged: snapshot.worker_node_executions_converged,
        runtime_filter: runtime_filter_terminal_rollup_debug(snapshot.runtime_filter),
    }
}

fn failure_site_debug(
    site: novarocks_query::execution_error::ExecutionFailureSite,
) -> serde_json::Value {
    use novarocks_query::execution_error::ExecutionFailureSite as S;
    use novarocks_rpc_codec::identity::{encode_node_execution_ref, encode_task_identity};
    use prost::Message;
    use serde_json::json;
    match site {
        S::Task { identity, phase } => {
            json!({"kind":"task", "identity":encode_task_identity(identity).encode_to_vec(), "phase":match phase { novarocks_execution_types::TaskFailurePhase::Preparation=>"preparation", novarocks_execution_types::TaskFailurePhase::Execution=>"execution" }})
        }
        S::TaskControl { identity } => {
            json!({"kind":"task-control", "identity":encode_task_identity(identity).encode_to_vec()})
        }
        S::Operation {
            node_execution,
            operation_id,
            kind,
        } => {
            json!({"kind":"operation", "node_execution":encode_node_execution_ref(node_execution).encode_to_vec(), "operation_id":operation_id.to_bytes(), "operation_kind":kind.as_str()})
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
    id: novarocks_proto::common::UniqueId,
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

#[cfg(test)]
mod tests {
    use super::{lifecycle_convergence_debug_snapshot, proto};
    use crate::query_execution::lifecycle_diagnostics::{
        RuntimeFilterTerminalRollupSnapshot, RuntimeFilterTerminalRollupUnavailable,
    };
    use crate::query_execution::runtime_filter_terminal_rollup::{
        RuntimeFilterParticipantTerminalDetails, RuntimeFilterParticipantTerminalTelemetry,
        RuntimeFilterParticipantTerminalTelemetryValue, RuntimeFilterTerminalParticipant,
        RuntimeFilterTerminalRollup, RuntimeFilterTerminalTotals,
        RuntimeFilterTerminalTotalsTelemetry, RuntimeFilterTerminalTotalsUnavailable,
    };
    use novarocks_execution_types::QueryId;
    use novarocks_rpc_codec::lifecycle::{AttemptId, QueryExecutionId};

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
            worker_node_executions_converged: false,
            runtime_filter,
        }
    }

    fn available_runtime_filter_rollup(
        totals: RuntimeFilterTerminalTotalsTelemetry,
    ) -> RuntimeFilterTerminalRollup {
        RuntimeFilterTerminalRollup {
            participants: vec![RuntimeFilterParticipantTerminalTelemetry {
                participant: RuntimeFilterTerminalParticipant {
                    process_id: novarocks_cluster_types::testkit::worker_process_id(),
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
                            producer_task_key: Some(novarocks_proto::common::UniqueId {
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
                            task_key: Some(novarocks_proto::common::UniqueId { hi: 12, lo: 14 }),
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
        use novarocks_execution_types::failure::FailureProjection;
        use novarocks_query::execution_error::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };
        let mut snapshot =
            debug_snapshot_with_runtime_filter(RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            ));
        let original = ExecutionFailureInput::new(
            QueryFailureReason::BackendLost.failure_fact(),
            novarocks_execution_types::SafeDetail::truncating("original dependency refusal"),
            ExecutionFailureSite::Coordinator,
        );
        snapshot.failure = Some(original.clone());
        snapshot.worker_node_executions_converged = true;
        let json = super::lifecycle_convergence_debug_json(snapshot);
        let bytes: Vec<u8> = serde_json::from_value(json["failure_fact"].clone()).unwrap();
        use prost::Message;
        let wire = novarocks_proto::novarocks::FailureFact::decode(bytes.as_slice()).unwrap();
        let actual = novarocks_rpc_codec::status::decode_failure_fact(
            &wire,
            novarocks_rpc_codec::FieldPath::root("test_observed_fact"),
        )
        .unwrap();
        assert_eq!(actual, original.fact());
        assert_eq!(json["failure_detail"], original.detail().as_str());
        assert_eq!(
            json["failure_site"],
            serde_json::json!({"kind":"coordinator"})
        );
        assert_eq!(json["worker_node_executions_converged"], true);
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
}
