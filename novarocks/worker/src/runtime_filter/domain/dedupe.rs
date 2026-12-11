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

//! Backend ingress dedupe for at-least-once envelopes.

use std::collections::BTreeMap;
use std::sync::{Condvar, Mutex};

use novarocks_execution::runtime_filter::LogicalVersion;

use super::{
    BackendChannelIdentity, BackendContributionRouteIdentity, BackendDeliveryRouteIdentity,
    BackendRouteEdgeId,
};

type ContributionDigests = BTreeMap<BackendContributionRouteIdentity, [u8; 32]>;
struct DeliveryReplay {
    digest: [u8; 32],
    pending: bool,
    updates_version: bool,
}

struct DeliveryVersion {
    digest: [u8; 32],
    accepted_final: Option<bool>,
    pending: bool,
}

#[derive(Default)]
struct ChannelDeliveries {
    routes: BTreeMap<BackendDeliveryRouteIdentity, DeliveryReplay>,
    versions: BTreeMap<(BackendRouteEdgeId, LogicalVersion), DeliveryVersion>,
}

pub(crate) enum BackendDeliveryPreparation {
    Fresh,
    Duplicate,
    DuplicateNeedsCommit,
    Conflict,
    ResourceLimit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(
    dead_code,
    reason = "Retained for staged backend runtime-filter domain and materialization integration."
)]
pub enum BackendContributionAdmission {
    Fresh,
    DuplicateRetry,
    Conflict,
    ResourceLimit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendDeliveryAdmission {
    Fresh,
    Duplicate,
    Conflict,
    ResourceLimit,
}

/// Query-scoped bounded identity state. A repeated contribution is only a
/// retry when its exact content digest agrees; otherwise the caller must
/// surface the conflict instead of silently swallowing it.
pub struct BackendIngressDedupe {
    max_identities_per_channel: usize,
    state: Mutex<BackendIngressDedupeState>,
    changed: Condvar,
}

#[derive(Default)]
struct BackendIngressDedupeState {
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    contributions: BTreeMap<BackendChannelIdentity, ContributionDigests>,
    deliveries: BTreeMap<BackendChannelIdentity, ChannelDeliveries>,
}

impl BackendIngressDedupe {
    pub fn new(max_identities_per_channel: usize) -> Self {
        assert!(
            max_identities_per_channel > 0,
            "dedupe must admit one identity"
        );
        Self {
            max_identities_per_channel,
            state: Mutex::new(BackendIngressDedupeState::default()),
            changed: Condvar::new(),
        }
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn admit_contribution(
        &self,
        route: BackendContributionRouteIdentity,
        digest: [u8; 32],
    ) -> BackendContributionAdmission {
        let channel = route.stream().channel();
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let identities = state.contributions.entry(channel).or_default();
        match identities.get(&route) {
            Some(existing) if *existing == digest => BackendContributionAdmission::DuplicateRetry,
            Some(_) => BackendContributionAdmission::Conflict,
            None if identities.len() >= self.max_identities_per_channel => {
                BackendContributionAdmission::ResourceLimit
            }
            None => {
                identities.insert(route, digest);
                BackendContributionAdmission::Fresh
            }
        }
    }

    pub(crate) fn committed_replay(
        &self,
        route: BackendDeliveryRouteIdentity,
        digest: [u8; 32],
    ) -> Option<BackendDeliveryAdmission> {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let existing = state.deliveries.get(&route.channel())?.routes.get(&route)?;
        if existing.pending {
            return None;
        }
        Some(if existing.digest == digest {
            BackendDeliveryAdmission::Duplicate
        } else {
            BackendDeliveryAdmission::Conflict
        })
    }

    pub fn reserve_delivery(
        &self,
        route: BackendDeliveryRouteIdentity,
        version: Option<LogicalVersion>,
        final_artifact: bool,
        exact_digest: [u8; 32],
        content_digest: [u8; 32],
    ) -> BackendDeliveryAdmission {
        match self.prepare_delivery(route, version, final_artifact, exact_digest, content_digest) {
            BackendDeliveryPreparation::Fresh => BackendDeliveryAdmission::Fresh,
            BackendDeliveryPreparation::Duplicate => BackendDeliveryAdmission::Duplicate,
            BackendDeliveryPreparation::DuplicateNeedsCommit => {
                self.commit_delivery(route, version, final_artifact, exact_digest, content_digest);
                BackendDeliveryAdmission::Duplicate
            }
            BackendDeliveryPreparation::Conflict => BackendDeliveryAdmission::Conflict,
            BackendDeliveryPreparation::ResourceLimit => BackendDeliveryAdmission::ResourceLimit,
        }
    }

    pub(crate) fn prepare_delivery(
        &self,
        route: BackendDeliveryRouteIdentity,
        version: Option<LogicalVersion>,
        final_artifact: bool,
        exact_digest: [u8; 32],
        content_digest: [u8; 32],
    ) -> BackendDeliveryPreparation {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            let channel = state.deliveries.entry(route.channel()).or_default();
            if let Some(existing) = channel.routes.get(&route) {
                if existing.digest != exact_digest {
                    return BackendDeliveryPreparation::Conflict;
                }
                if !existing.pending {
                    return BackendDeliveryPreparation::Duplicate;
                }
                state = self
                    .changed
                    .wait(state)
                    .unwrap_or_else(|error| error.into_inner());
                continue;
            }
            if channel.routes.len() >= self.max_identities_per_channel {
                return BackendDeliveryPreparation::ResourceLimit;
            }
            let mut duplicate = false;
            if let Some(version) = version {
                let key = (route.route_edge_id(), version);
                if let Some(existing) = channel.versions.get_mut(&key) {
                    if existing.digest != content_digest {
                        return BackendDeliveryPreparation::Conflict;
                    }
                    duplicate = existing
                        .accepted_final
                        .is_some_and(|was_final| was_final || !final_artifact);
                    if !duplicate {
                        if existing.pending {
                            state = self
                                .changed
                                .wait(state)
                                .unwrap_or_else(|error| error.into_inner());
                            continue;
                        }
                        existing.pending = true;
                    }
                } else {
                    channel.versions.insert(
                        key,
                        DeliveryVersion {
                            digest: content_digest,
                            accepted_final: None,
                            pending: true,
                        },
                    );
                }
            }
            // The prepared and accepted identities share their original
            // backing. Commit only changes flags after Work settlement.
            channel.routes.insert(
                route,
                DeliveryReplay {
                    digest: exact_digest,
                    pending: true,
                    updates_version: version.is_some() && !duplicate,
                },
            );
            return if duplicate {
                BackendDeliveryPreparation::DuplicateNeedsCommit
            } else {
                BackendDeliveryPreparation::Fresh
            };
        }
    }

    pub fn commit_delivery(
        &self,
        route: BackendDeliveryRouteIdentity,
        version: Option<LogicalVersion>,
        final_artifact: bool,
        exact_digest: [u8; 32],
        content_digest: [u8; 32],
    ) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let channel = state
            .deliveries
            .get_mut(&route.channel())
            .expect("reserved channel");
        let delivery = channel.routes.get_mut(&route).expect("reserved delivery");
        debug_assert!(delivery.pending);
        debug_assert_eq!(delivery.digest, exact_digest);
        delivery.pending = false;
        if delivery.updates_version {
            let key = (route.route_edge_id(), version.expect("reserved version"));
            let entry = channel.versions.get_mut(&key).expect("reserved version");
            debug_assert!(entry.pending);
            debug_assert_eq!(entry.digest, content_digest);
            entry.accepted_final = Some(entry.accepted_final.unwrap_or(false) || final_artifact);
            entry.pending = false;
        }
        self.changed.notify_all();
    }

    pub fn abort_delivery(
        &self,
        route: BackendDeliveryRouteIdentity,
        version: Option<LogicalVersion>,
    ) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let Some(channel) = state.deliveries.get_mut(&route.channel()) else {
            return;
        };
        let Some(pending) = channel.routes.remove(&route) else {
            return;
        };
        debug_assert!(pending.pending);
        if pending.updates_version {
            let key = (route.route_edge_id(), version.expect("reserved version"));
            let entry = channel.versions.get_mut(&key).expect("reserved version");
            debug_assert!(entry.pending);
            if entry.accepted_final.is_none() {
                channel.versions.remove(&key);
            } else {
                entry.pending = false;
            }
        }
        if channel.routes.is_empty() {
            state.deliveries.remove(&route.channel());
        }
        self.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, mpsc};

    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime_filter::{
        PartitionId, RuntimeFilterBindingId, RuntimeFilterChannelId,
    };

    use super::*;
    use crate::runtime_filter::domain::{
        BackendParticipantIdentity, BackendProducerStreamIdentity, BackendTransportSequence,
    };

    fn channel() -> BackendChannelIdentity {
        BackendChannelIdentity::new(
            BackendParticipantIdentity::new(UniqueId::new(1, 2), 3),
            RuntimeFilterBindingId::new(4),
            RuntimeFilterChannelId::new(5),
        )
    }

    #[test]
    fn contribution_retry_and_conflict_remain_distinct() {
        let dedupe = BackendIngressDedupe::new(2);
        let route = BackendContributionRouteIdentity::new(
            BackendProducerStreamIdentity::new(channel(), UniqueId::new(6, 7), PartitionId::new(8)),
            BackendTransportSequence::new(9),
        );
        assert_eq!(
            dedupe.admit_contribution(route, [1; 32]),
            BackendContributionAdmission::Fresh
        );
        assert_eq!(
            dedupe.admit_contribution(route, [1; 32]),
            BackendContributionAdmission::DuplicateRetry
        );
        assert_eq!(
            dedupe.admit_contribution(route, [2; 32]),
            BackendContributionAdmission::Conflict
        );
    }

    #[test]
    fn final_artifact_is_one_allowed_logical_upgrade() {
        let dedupe = BackendIngressDedupe::new(5);
        let make = |sequence| {
            BackendDeliveryRouteIdentity::new(
                channel(),
                BackendRouteEdgeId::new(10),
                BackendTransportSequence::new(sequence),
            )
        };
        assert_eq!(
            dedupe.reserve_delivery(
                make(1),
                Some(LogicalVersion::FIRST),
                false,
                [1; 32],
                [9; 32]
            ),
            BackendDeliveryAdmission::Fresh
        );
        dedupe.commit_delivery(
            make(1),
            Some(LogicalVersion::FIRST),
            false,
            [1; 32],
            [9; 32],
        );
        assert_eq!(
            dedupe.reserve_delivery(
                make(2),
                Some(LogicalVersion::FIRST),
                false,
                [2; 32],
                [9; 32]
            ),
            BackendDeliveryAdmission::Duplicate
        );
        assert_eq!(
            dedupe.reserve_delivery(make(3), Some(LogicalVersion::FIRST), true, [3; 32], [9; 32]),
            BackendDeliveryAdmission::Fresh
        );
        assert_eq!(
            dedupe.reserve_delivery(make(3), Some(LogicalVersion::FIRST), true, [4; 32], [9; 32]),
            BackendDeliveryAdmission::Conflict
        );
        dedupe.commit_delivery(make(3), Some(LogicalVersion::FIRST), true, [3; 32], [9; 32]);
        assert_eq!(
            dedupe.reserve_delivery(make(4), Some(LogicalVersion::FIRST), true, [5; 32], [8; 32]),
            BackendDeliveryAdmission::Conflict
        );
    }

    #[test]
    fn retry_waits_for_reservation_and_retries_after_abort() {
        let dedupe = Arc::new(BackendIngressDedupe::new(2));
        let route = BackendDeliveryRouteIdentity::new(
            channel(),
            BackendRouteEdgeId::new(10),
            BackendTransportSequence::new(1),
        );
        assert_eq!(
            dedupe.reserve_delivery(route, Some(LogicalVersion::FIRST), false, [1; 32], [9; 32],),
            BackendDeliveryAdmission::Fresh
        );

        let (sent, received) = mpsc::channel();
        let retry = Arc::clone(&dedupe);
        let waiter = std::thread::spawn(move || {
            let admission =
                retry.reserve_delivery(route, Some(LogicalVersion::FIRST), false, [1; 32], [9; 32]);
            sent.send(admission).expect("report retry admission");
        });
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        dedupe.abort_delivery(route, Some(LogicalVersion::FIRST));
        assert_eq!(
            received.recv().expect("retry admission after abort"),
            BackendDeliveryAdmission::Fresh
        );
        dedupe.abort_delivery(route, Some(LogicalVersion::FIRST));
        waiter.join().expect("retry waiter");
    }

    #[test]
    fn m03b_uncommitted_delivery_alias_is_never_visible_to_exact_replay() {
        let dedupe = BackendIngressDedupe::new(2);
        let make = |sequence| {
            BackendDeliveryRouteIdentity::new(
                channel(),
                BackendRouteEdgeId::new(10),
                BackendTransportSequence::new(sequence),
            )
        };
        let version = Some(LogicalVersion::FIRST);
        let digest = [7; 32];
        assert!(matches!(
            dedupe.prepare_delivery(make(1), version, false, [1; 32], digest),
            BackendDeliveryPreparation::Fresh
        ));
        dedupe.commit_delivery(make(1), version, false, [1; 32], digest);
        assert!(matches!(
            dedupe.prepare_delivery(make(2), version, false, [2; 32], digest),
            BackendDeliveryPreparation::DuplicateNeedsCommit
        ));
        assert_eq!(dedupe.committed_replay(make(2), [2; 32]), None);
        dedupe.abort_delivery(make(2), version);
        assert_eq!(
            dedupe.committed_replay(make(1), [1; 32]),
            Some(BackendDeliveryAdmission::Duplicate)
        );
        assert!(matches!(
            dedupe.prepare_delivery(make(2), version, true, [3; 32], digest),
            BackendDeliveryPreparation::Fresh
        ));
        dedupe.commit_delivery(make(2), version, true, [3; 32], digest);
        assert_eq!(
            dedupe.committed_replay(make(2), [3; 32]),
            Some(BackendDeliveryAdmission::Duplicate)
        );
    }
}
