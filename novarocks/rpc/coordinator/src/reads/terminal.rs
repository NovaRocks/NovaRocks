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

//! Retain only validated diagnostic facts from the bounded final node reply.
use novarocks_coordination::diagnostics::rollup::*;
use novarocks_proto::novarocks as wire;
use novarocks_rpc_codec::lifecycle::QueryTerminalProfileContributionTelemetry;

pub fn contribution(
    telemetry: &QueryTerminalProfileContributionTelemetry,
) -> RuntimeFilterParticipantTerminalTelemetryValue {
    if let Some(contribution) = telemetry.available_ref() {
        RuntimeFilterParticipantTerminalTelemetryValue::Available(
            RuntimeFilterParticipantTerminalDetails {
                channels: contribution
                    .channels()
                    .iter()
                    .map(|entry| TerminalChannel {
                        channel_binding_id: entry.channel_binding_id,
                        channel_id: entry.channel_id,
                        install_state:
                            wire::QueryTerminalRuntimeFilterChannelInstallStateV1::try_from(
                                entry.install_state,
                            )
                            .expect("validated terminal state")
                            .as_str_name(),
                        terminal_state:
                            wire::QueryTerminalRuntimeFilterChannelTerminalStateV1::try_from(
                                entry.terminal_state,
                            )
                            .expect("validated terminal state")
                            .as_str_name(),
                        latest_published_logical_version: entry.latest_published_logical_version,
                        published_count: entry.published_count,
                        completed_count: entry.completed_count,
                        unavailable_count: entry.unavailable_count,
                        cancelled_count: entry.cancelled_count,
                    })
                    .collect(),
                producer_streams: contribution
                    .producer_streams()
                    .iter()
                    .map(|entry| TerminalProducerStream {
                        channel_binding_id: entry.channel_binding_id,
                        channel_id: entry.channel_id,
                        producer_task_key: {
                            let key = entry
                                .producer_task_key
                                .as_ref()
                                .expect("validated terminal task identity");
                            novarocks_cluster_types::UniqueId::new(key.hi, key.lo)
                        },
                        partition_id: entry.partition_id,
                        latest_accepted_sequence: entry.latest_accepted_sequence,
                        accepted_count: entry.accepted_count,
                        duplicate_count: entry.duplicate_count,
                        stale_count: entry.stale_count,
                        conflict_count: entry.conflict_count,
                        resource_limit_count: entry.resource_limit_count,
                    })
                    .collect(),
                transport_routes: contribution
                    .transport_routes()
                    .iter()
                    .map(|entry| TerminalTransportRoute {
                        channel_binding_id: entry.channel_binding_id,
                        channel_id: entry.channel_id,
                        route_edge_id: entry.route_edge_id,
                        sent_count: entry.sent_count,
                        sent_bytes: entry.sent_bytes,
                        retried_count: entry.retried_count,
                        retried_bytes: entry.retried_bytes,
                        acked_count: entry.acked_count,
                        acked_bytes: entry.acked_bytes,
                        fail_open_count: entry.fail_open_count,
                        fail_open_bytes: entry.fail_open_bytes,
                    })
                    .collect(),
                consumers: contribution
                    .consumers()
                    .iter()
                    .map(|entry| TerminalConsumer {
                        channel_binding_id: entry.channel_binding_id,
                        channel_id: entry.channel_id,
                        consumer_binding_id: entry.consumer_binding_id,
                        task_key: {
                            let key = entry
                                .task_key
                                .as_ref()
                                .expect("validated terminal task identity");
                            novarocks_cluster_types::UniqueId::new(key.hi, key.lo)
                        },
                        latest_delivered_logical_version: entry.latest_delivered_logical_version,
                        latest_applied_logical_version: entry.latest_applied_logical_version,
                        subscription_terminal:
                            wire::QueryTerminalRuntimeFilterSubscriptionTerminalV1::try_from(
                                entry.subscription_terminal,
                            )
                            .expect("validated terminal state")
                            .as_str_name(),
                        row_evaluations: entry.row_evaluations,
                        input_rows: entry.input_rows,
                        output_rows: entry.output_rows,
                    })
                    .collect(),
            },
        )
    } else {
        let unavailable = telemetry
            .unavailable()
            .expect("validated telemetry is available or unavailable");
        RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(
            RuntimeFilterTerminalUnavailable {
                stage: unavailable.stage().to_owned(),
                code: unavailable.code().to_owned(),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{
        RuntimeFilterParticipantTerminalTelemetryValue, RuntimeFilterTerminalRollup,
        RuntimeFilterTerminalTotalsTelemetry, RuntimeFilterTerminalTotalsUnavailable,
    };
    use novarocks_proto::{common, novarocks};
    use novarocks_rpc_codec::lifecycle::QueryTerminalProfileContributionTelemetry;

    /// Pairs one fixture contribution with the backend that produced it, which
    /// is exactly what the live rollup consumes.
    fn node_execution_contribution(
        participant_seed: u64,
        telemetry: QueryTerminalProfileContributionTelemetry,
    ) -> (
        novarocks_cluster_types::WorkerProcessId,
        QueryTerminalProfileContributionTelemetry,
    ) {
        let bytes: [u8; 16] = test_worker_process_id(participant_seed)
            .value
            .try_into()
            .expect("sixteen bytes");
        (
            novarocks_cluster_types::WorkerProcessId::try_from_bytes(bytes)
                .expect("a legal UUIDv7"),
            telemetry,
        )
    }

    fn rollup_of(
        participants: impl IntoIterator<Item = (u64, QueryTerminalProfileContributionTelemetry)>,
    ) -> RuntimeFilterTerminalRollup {
        let contributions = participants
            .into_iter()
            .map(|(seed, telemetry)| node_execution_contribution(seed, telemetry))
            .collect::<Vec<_>>();
        super::rollup_projected_node_execution_contributions(
            contributions
                .iter()
                .map(
                    |(id, input)| super::RuntimeFilterParticipantTerminalTelemetry {
                        participant: super::RuntimeFilterTerminalParticipant { process_id: *id },
                        telemetry: super::contribution(input),
                    },
                )
                .collect(),
        )
    }

    fn test_worker_process_id(participant_seed: u64) -> novarocks::WorkerProcessId {
        let mut value = vec![
            0x01, 0x9c, 0x98, 0xa9, 0x33, 0x90, 0x75, 0x76, 0x97, 0x7b, 0x33, 0xd1, 0x88, 0xad,
            0x1f, 0x00,
        ];
        value[15] = participant_seed as u8;
        novarocks::WorkerProcessId { value }
    }

    fn available_contribution(
        participant_seed: u64,
        channel_id: u32,
        transport_sent_count: u64,
    ) -> QueryTerminalProfileContributionTelemetry {
        QueryTerminalProfileContributionTelemetry::parse(
            novarocks::QueryTerminalProfileContributionTelemetry {
                telemetry: Some(
                    novarocks::query_terminal_profile_contribution_telemetry::Telemetry::Available(
                        novarocks::QueryTerminalProfileContributionV1 {
                            version: 1,
                            channels: vec![novarocks::QueryTerminalRuntimeFilterChannelV1 {
                                channel_binding_id: 7,
                                channel_id,
                                install_state: novarocks::QueryTerminalRuntimeFilterChannelInstallStateV1::Installed as i32,
                                terminal_state: novarocks::QueryTerminalRuntimeFilterChannelTerminalStateV1::Completed as i32,
                                latest_published_logical_version: Some(4),
                                published_count: 4,
                                completed_count: 1,
                                unavailable_count: 0,
                                cancelled_count: 0,
                            }],
                            producer_streams: vec![novarocks::QueryTerminalRuntimeFilterProducerStreamV1 {
                                channel_binding_id: 7,
                                channel_id,
                                producer_task_key: Some(common::UniqueId { hi: participant_seed as i64, lo: 41 }),
                                partition_id: 3,
                                latest_accepted_sequence: Some(0),
                                accepted_count: 1,
                                duplicate_count: 2,
                                stale_count: 3,
                                conflict_count: 4,
                                resource_limit_count: 5,
                            }],
                            transport_routes: vec![novarocks::QueryTerminalRuntimeFilterTransportRouteV1 {
                                channel_binding_id: 7,
                                channel_id,
                                route_edge_id: 9,
                                sent_count: transport_sent_count,
                                sent_bytes: 10,
                                retried_count: 1,
                                retried_bytes: 11,
                                acked_count: 1,
                                acked_bytes: 10,
                                fail_open_count: 0,
                                fail_open_bytes: 0,
                            }],
                            consumers: vec![novarocks::QueryTerminalRuntimeFilterConsumerV1 {
                                channel_binding_id: 7,
                                channel_id,
                                consumer_binding_id: 5,
                                task_key: Some(common::UniqueId { hi: participant_seed as i64, lo: 51 }),
                                latest_delivered_logical_version: Some(4),
                                latest_applied_logical_version: Some(4),
                                subscription_terminal: novarocks::QueryTerminalRuntimeFilterSubscriptionTerminalV1::Completed as i32,
                                row_evaluations: 12,
                                input_rows: 100,
                                output_rows: 20,

                            }],
                        },
                    ),
                ),
            },
        )
        .expect("terminal profile contribution")
    }

    fn unavailable_contribution(
        _participant_seed: u64,
    ) -> QueryTerminalProfileContributionTelemetry {
        QueryTerminalProfileContributionTelemetry::parse(
            novarocks::QueryTerminalProfileContributionTelemetry {
                telemetry: Some(
                    novarocks::query_terminal_profile_contribution_telemetry::Telemetry::Unavailable(
                        novarocks::TerminalTelemetryUnavailable {
                            stage: "terminal_capture".to_string(),
                            code: "BUDGET_EXHAUSTED".to_string(),
                        },
                    ),
                ),
            },
        )
        .expect("terminal profile contribution")
    }

    #[test]
    fn runtime_filter_terminal_rollup_preserves_all_sections_and_checked_totals() {
        let rollup = rollup_of([
            (1, available_contribution(1, 101, 1)),
            (2, available_contribution(2, 202, 7)),
        ]);
        assert_eq!(rollup.participants.len(), 2);
        assert_eq!(
            rollup.participants[0].participant.process_id.to_bytes()[15],
            1
        );
        assert_eq!(
            rollup.participants[1].participant.process_id.to_bytes()[15],
            2
        );
        for (participant, channel) in rollup.participants.iter().zip([101, 202]) {
            let RuntimeFilterParticipantTerminalTelemetryValue::Available(details) =
                &participant.telemetry
            else {
                panic!("fixture telemetry must be available");
            };
            assert_eq!(details.channels.len(), 1);
            assert_eq!(details.channels[0].channel_id, channel);
            assert_eq!(details.producer_streams.len(), 1);
            assert_eq!(details.transport_routes.len(), 1);
            assert_eq!(details.consumers.len(), 1);
        }
        let RuntimeFilterTerminalTotalsTelemetry::Available(totals) = rollup.totals else {
            panic!("all available participants must produce totals");
        };
        assert_eq!(
            totals,
            super::RuntimeFilterTerminalTotals {
                channels: super::RuntimeFilterTerminalChannelTotals {
                    count: 2,
                    published_count: 8,
                    completed_count: 2,
                    unavailable_count: 0,
                    cancelled_count: 0,
                },
                producer_streams: super::RuntimeFilterTerminalProducerStreamTotals {
                    count: 2,
                    accepted_count: 2,
                    duplicate_count: 4,
                    stale_count: 6,
                    conflict_count: 8,
                    resource_limit_count: 10,
                },
                transport_routes: super::RuntimeFilterTerminalTransportRouteTotals {
                    count: 2,
                    sent_count: 8,
                    sent_bytes: 20,
                    retried_count: 2,
                    retried_bytes: 22,
                    acked_count: 2,
                    acked_bytes: 20,
                    fail_open_count: 0,
                    fail_open_bytes: 0,
                },
                consumers: super::RuntimeFilterTerminalConsumerTotals {
                    count: 2,
                    row_evaluations: 24,
                    input_rows: 200,
                    output_rows: 40,
                },
            }
        );
    }

    #[test]
    fn runtime_filter_terminal_rollup_keeps_equal_local_ids_from_distinct_participants() {
        let rollup = rollup_of([
            (1, available_contribution(1, 101, 1)),
            (2, available_contribution(2, 101, 1)),
        ]);
        let mut route_prefixes = rollup
            .participants
            .iter()
            .map(|participant| {
                let RuntimeFilterParticipantTerminalTelemetryValue::Available(details) =
                    &participant.telemetry
                else {
                    panic!("fixture telemetry must be available");
                };
                assert_eq!(details.transport_routes[0].route_edge_id, 9);
                participant.participant.process_id.to_bytes()[15]
            })
            .collect::<Vec<_>>();
        route_prefixes.sort_unstable();
        assert_eq!(route_prefixes, vec![1, 2]);
    }

    #[test]
    fn runtime_filter_terminal_rollup_keeps_unavailable_participant_and_hides_partial_totals() {
        let rollup = rollup_of([
            (1, available_contribution(1, 101, 1)),
            (2, unavailable_contribution(2)),
        ]);
        let RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(unavailable) =
            &rollup.participants[1].telemetry
        else {
            panic!("second participant must retain unavailable telemetry");
        };
        assert_eq!(unavailable.stage, "terminal_capture");
        assert_eq!(unavailable.code, "BUDGET_EXHAUSTED");
        assert_eq!(
            rollup.totals,
            RuntimeFilterTerminalTotalsTelemetry::Unavailable(
                RuntimeFilterTerminalTotalsUnavailable::ParticipantTelemetryUnavailable
            )
        );
    }

    #[test]
    fn runtime_filter_terminal_rollup_marks_cross_participant_overflow_unavailable() {
        let mut first = available_contribution(1, 101, 1).as_proto().clone();
        let Some(novarocks::query_terminal_profile_contribution_telemetry::Telemetry::Available(
            contribution,
        )) = first.telemetry.as_mut()
        else {
            panic!("fixture profile contribution must be available");
        };
        contribution.channels[0].published_count = u64::MAX;
        let first = QueryTerminalProfileContributionTelemetry::parse(first)
            .expect("maximum valid terminal contribution");
        let rollup = rollup_of([(1, first), (2, available_contribution(2, 102, 1))]);
        assert_eq!(rollup.participants.len(), 2);
        assert_eq!(
            rollup.totals,
            RuntimeFilterTerminalTotalsTelemetry::Unavailable(
                RuntimeFilterTerminalTotalsUnavailable::CounterOverflow
            )
        );
    }

    #[test]
    fn runtime_filter_terminal_rollup_accepts_empty_runtime_filter_sections() {
        let empty = QueryTerminalProfileContributionTelemetry::parse(
            novarocks::QueryTerminalProfileContributionTelemetry {
                telemetry: Some(
                    novarocks::query_terminal_profile_contribution_telemetry::Telemetry::Available(
                        novarocks::QueryTerminalProfileContributionV1 {
                            version: 1,
                            ..Default::default()
                        },
                    ),
                ),
            },
        )
        .expect("empty terminal contribution");
        let rollup = rollup_of([(1, empty)]);
        let RuntimeFilterTerminalTotalsTelemetry::Available(totals) = rollup.totals else {
            panic!("empty available contribution must have zero totals");
        };
        assert_eq!(totals, Default::default());
    }
}
