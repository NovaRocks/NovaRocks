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

//! Coordinator-only Runtime Filter terminal projection.
//!
//! Participant admission and de-duplication belong to the caller.  This module
//! deliberately only reads the set it is handed: it preserves each
//! participant's validated wire facts and computes diagnostic query totals
//! without introducing another owner of participant identity.

use novarocks_cluster_types::WorkerProcessId;
use novarocks_proto::novarocks;

/// A deterministic, query-scoped projection of Runtime Filter terminal facts.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RuntimeFilterTerminalRollup {
    /// In the order the caller supplied the contributions.
    pub(crate) participants: Vec<RuntimeFilterParticipantTerminalTelemetry>,
    pub(crate) totals: RuntimeFilterTerminalTotalsTelemetry,
}

/// Participant identity prefixes every owner-local Runtime Filter detail.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct RuntimeFilterTerminalParticipant {
    pub(crate) process_id: WorkerProcessId,
}

/// The explicit P2 telemetry variant emitted by one terminal participant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RuntimeFilterTerminalUnavailable {
    pub(crate) stage: String,
    pub(crate) code: String,
}

/// One participant's complete terminal telemetry.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RuntimeFilterParticipantTerminalTelemetry {
    pub(crate) participant: RuntimeFilterTerminalParticipant,
    pub(crate) telemetry: RuntimeFilterParticipantTerminalTelemetryValue,
}

/// Available details retain the validated generated leaves; unavailable
/// telemetry never pretends that an empty contribution was observed.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum RuntimeFilterParticipantTerminalTelemetryValue {
    Available(RuntimeFilterParticipantTerminalDetails),
    Unavailable(RuntimeFilterTerminalUnavailable),
}

/// All four participant-local Runtime Filter sections.
///
/// The enclosing participant identity is the required prefix for every leaf.
/// Keeping generated values here avoids creating a second Protocol DTO for
/// terminal details.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RuntimeFilterParticipantTerminalDetails {
    pub(crate) channels: Vec<novarocks::QueryTerminalRuntimeFilterChannelV1>,
    pub(crate) producer_streams: Vec<novarocks::QueryTerminalRuntimeFilterProducerStreamV1>,
    pub(crate) transport_routes: Vec<novarocks::QueryTerminalRuntimeFilterTransportRouteV1>,
    pub(crate) consumers: Vec<novarocks::QueryTerminalRuntimeFilterConsumerV1>,
}

/// Query totals are diagnostic-only: either the complete checked sum or an
/// explicit reason why no honest total can be represented.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeFilterTerminalTotalsTelemetry {
    Available(RuntimeFilterTerminalTotals),
    Unavailable(RuntimeFilterTerminalTotalsUnavailable),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeFilterTerminalTotalsUnavailable {
    ParticipantTelemetryUnavailable,
    CounterOverflow,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct RuntimeFilterTerminalTotals {
    pub(crate) channels: RuntimeFilterTerminalChannelTotals,
    pub(crate) producer_streams: RuntimeFilterTerminalProducerStreamTotals,
    pub(crate) transport_routes: RuntimeFilterTerminalTransportRouteTotals,
    pub(crate) consumers: RuntimeFilterTerminalConsumerTotals,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct RuntimeFilterTerminalChannelTotals {
    pub(crate) count: u64,
    pub(crate) published_count: u64,
    pub(crate) completed_count: u64,
    pub(crate) unavailable_count: u64,
    pub(crate) cancelled_count: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct RuntimeFilterTerminalProducerStreamTotals {
    pub(crate) count: u64,
    pub(crate) accepted_count: u64,
    pub(crate) duplicate_count: u64,
    pub(crate) stale_count: u64,
    pub(crate) conflict_count: u64,
    pub(crate) resource_limit_count: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct RuntimeFilterTerminalTransportRouteTotals {
    pub(crate) count: u64,
    pub(crate) sent_count: u64,
    pub(crate) sent_bytes: u64,
    pub(crate) retried_count: u64,
    pub(crate) retried_bytes: u64,
    pub(crate) acked_count: u64,
    pub(crate) acked_bytes: u64,
    pub(crate) fail_open_count: u64,
    pub(crate) fail_open_bytes: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct RuntimeFilterTerminalConsumerTotals {
    pub(crate) count: u64,
    pub(crate) row_evaluations: u64,
    pub(crate) input_rows: u64,
    pub(crate) output_rows: u64,
}

/// Project the original validated short read while its paid reply is
/// borrowed. The developer observation holds only the diagnostic value.
pub(crate) fn project_node_execution_contribution(
    process_id: WorkerProcessId,
    telemetry: &novarocks_rpc_codec::lifecycle::QueryTerminalProfileContributionTelemetry,
) -> RuntimeFilterParticipantTerminalTelemetry {
    let telemetry = if let Some(contribution) = telemetry.available_ref() {
        RuntimeFilterParticipantTerminalTelemetryValue::Available(
            RuntimeFilterParticipantTerminalDetails {
                channels: contribution.channels().to_vec(),
                producer_streams: contribution.producer_streams().to_vec(),
                transport_routes: contribution.transport_routes().to_vec(),
                consumers: contribution.consumers().to_vec(),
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
    };
    RuntimeFilterParticipantTerminalTelemetry {
        participant: RuntimeFilterTerminalParticipant { process_id },
        telemetry,
    }
}

pub(crate) fn rollup_projected_node_execution_contributions(
    participants: Vec<RuntimeFilterParticipantTerminalTelemetry>,
) -> RuntimeFilterTerminalRollup {
    let mut totals = RuntimeFilterTerminalTotals::default();
    let mut unavailable = None;
    for participant in &participants {
        match &participant.telemetry {
            RuntimeFilterParticipantTerminalTelemetryValue::Available(details) => {
                if unavailable.is_none() && add_contribution_totals(&mut totals, details).is_err() {
                    unavailable = Some(RuntimeFilterTerminalTotalsUnavailable::CounterOverflow);
                }
            }
            RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(_) => {
                unavailable =
                    Some(RuntimeFilterTerminalTotalsUnavailable::ParticipantTelemetryUnavailable);
            }
        }
    }
    RuntimeFilterTerminalRollup {
        participants,
        totals: match unavailable {
            Some(reason) => RuntimeFilterTerminalTotalsTelemetry::Unavailable(reason),
            None => RuntimeFilterTerminalTotalsTelemetry::Available(totals),
        },
    }
}

/// Folds the original short-read contributions, one per backend.
///
/// The caller owns completeness: this reports exactly the participants it was
/// given, in the order it was given them, and never substitutes an empty
/// contribution for a backend whose short read did not answer.
#[cfg(test)]
pub(crate) fn rollup_from_node_execution_contributions(
    contributions: &[(
        WorkerProcessId,
        novarocks_rpc_codec::lifecycle::QueryTerminalProfileContributionTelemetry,
    )],
) -> RuntimeFilterTerminalRollup {
    rollup_projected_node_execution_contributions(
        contributions
            .iter()
            .map(|(process_id, telemetry)| {
                project_node_execution_contribution(*process_id, telemetry)
            })
            .collect(),
    )
}

fn add_contribution_totals(
    totals: &mut RuntimeFilterTerminalTotals,
    contribution: &RuntimeFilterParticipantTerminalDetails,
) -> Result<(), ()> {
    for channel in &contribution.channels {
        checked_add(&mut totals.channels.count, 1)?;
        checked_add(
            &mut totals.channels.published_count,
            channel.published_count,
        )?;
        checked_add(
            &mut totals.channels.completed_count,
            channel.completed_count,
        )?;
        checked_add(
            &mut totals.channels.unavailable_count,
            channel.unavailable_count,
        )?;
        checked_add(
            &mut totals.channels.cancelled_count,
            channel.cancelled_count,
        )?;
    }
    for stream in &contribution.producer_streams {
        checked_add(&mut totals.producer_streams.count, 1)?;
        checked_add(
            &mut totals.producer_streams.accepted_count,
            stream.accepted_count,
        )?;
        checked_add(
            &mut totals.producer_streams.duplicate_count,
            stream.duplicate_count,
        )?;
        checked_add(&mut totals.producer_streams.stale_count, stream.stale_count)?;
        checked_add(
            &mut totals.producer_streams.conflict_count,
            stream.conflict_count,
        )?;
        checked_add(
            &mut totals.producer_streams.resource_limit_count,
            stream.resource_limit_count,
        )?;
    }
    for route in &contribution.transport_routes {
        checked_add(&mut totals.transport_routes.count, 1)?;
        checked_add(&mut totals.transport_routes.sent_count, route.sent_count)?;
        checked_add(&mut totals.transport_routes.sent_bytes, route.sent_bytes)?;
        checked_add(
            &mut totals.transport_routes.retried_count,
            route.retried_count,
        )?;
        checked_add(
            &mut totals.transport_routes.retried_bytes,
            route.retried_bytes,
        )?;
        checked_add(&mut totals.transport_routes.acked_count, route.acked_count)?;
        checked_add(&mut totals.transport_routes.acked_bytes, route.acked_bytes)?;
        checked_add(
            &mut totals.transport_routes.fail_open_count,
            route.fail_open_count,
        )?;
        checked_add(
            &mut totals.transport_routes.fail_open_bytes,
            route.fail_open_bytes,
        )?;
    }
    for consumer in &contribution.consumers {
        checked_add(&mut totals.consumers.count, 1)?;
        checked_add(
            &mut totals.consumers.row_evaluations,
            consumer.row_evaluations,
        )?;
        checked_add(&mut totals.consumers.input_rows, consumer.input_rows)?;
        checked_add(&mut totals.consumers.output_rows, consumer.output_rows)?;
    }
    Ok(())
}

fn checked_add(current: &mut u64, delta: u64) -> Result<(), ()> {
    *current = current.checked_add(delta).ok_or(())?;
    Ok(())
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
        super::rollup_from_node_execution_contributions(&contributions)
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
