//! Coordinator-owned runtime-filter deployment model.
//!
//! Core exposes only sealed schedule/topology facts and carries the resulting
//! Protocol contribution.  Policy derivation, participant coverage, liveness,
//! and canonical contribution construction belong to this module and its
//! encoder.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use novarocks_proto::{common, filter};
use novarocks_query::preparation::artifact::RuntimeFilterArtifactId;

/// How long one envelope may be retried, and how often, by every participant.
const TRANSPORT_RETRY_INTERVAL_MS: u64 = 200;
/// The first send and three retries.
const TRANSPORT_MAX_ATTEMPTS: u64 = 4;
const TRANSPORT_DEADLINE_MS: u64 = 30_000;

pub(crate) const fn transport_options() -> filter::RuntimeFilterQueryLifecycleOptions {
    filter::RuntimeFilterQueryLifecycleOptions {
        transport_retry_interval_ms: TRANSPORT_RETRY_INTERVAL_MS,
        transport_max_attempts: TRANSPORT_MAX_ATTEMPTS,
        transport_deadline_ms: TRANSPORT_DEADLINE_MS,
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CoordinatorRuntimeFilterParticipant {
    worker_index: usize,
    participant_id: u32,
    install: filter::RuntimeFilterParticipantInstall,
}

impl CoordinatorRuntimeFilterParticipant {
    pub(crate) fn active(
        worker_index: usize,
        install: filter::RuntimeFilterParticipantInstall,
    ) -> Result<Self, RuntimeFilterDeploymentError> {
        let participant = Self::new(worker_index, install)?;
        if participant.install.core_channels.is_empty()
            && participant.install.routing_channels.is_empty()
        {
            return Err(RuntimeFilterDeploymentError::Invalid(format!(
                "runtime filter active participant {} has an empty install",
                participant.participant_id
            )));
        }
        Ok(participant)
    }

    /// A backend that hosts tasks but carries no filter role for this query.
    ///
    /// Its install is explicitly empty rather than absent: the backend is a
    /// real participant with real work, and the empty install says "no local
    /// producer, consumer, or aggregator" as a typed fact. This is not a
    /// participant for a backend with no tasks — those get no participant at
    /// all, because a filter role with no execution behind it is not a role.
    pub(crate) fn without_local_role(
        worker_index: usize,
    ) -> Result<Self, RuntimeFilterDeploymentError> {
        Self::new(
            worker_index,
            filter::RuntimeFilterParticipantInstall {
                core_channels: Vec::new(),
                routing_channels: Vec::new(),
            },
        )
    }

    fn new(
        worker_index: usize,
        install: filter::RuntimeFilterParticipantInstall,
    ) -> Result<Self, RuntimeFilterDeploymentError> {
        let participant_id = participant_id_for_backend(worker_index)?;
        validate_install_keys(&install, participant_id)?;
        Ok(Self {
            worker_index,
            participant_id,
            install,
        })
    }

    pub(crate) const fn worker_index(&self) -> usize {
        self.worker_index
    }

    pub(crate) const fn participant_id(&self) -> u32 {
        self.participant_id
    }

    pub(crate) fn install(&self) -> &filter::RuntimeFilterParticipantInstall {
        &self.install
    }
}

fn validate_install_keys(
    install: &filter::RuntimeFilterParticipantInstall,
    participant_id: u32,
) -> Result<(), RuntimeFilterDeploymentError> {
    let mut core_channels = BTreeSet::new();
    for channel in &install.core_channels {
        if channel.channel_id == 0 {
            return Err(RuntimeFilterDeploymentError::Invalid(format!(
                "runtime filter participant {participant_id} has core channel id zero"
            )));
        }
        if !core_channels.insert(channel.channel_id) {
            return Err(RuntimeFilterDeploymentError::Invalid(format!(
                "runtime filter participant {participant_id} repeats core channel {}",
                channel.channel_id
            )));
        }
    }
    let mut routing_channels = BTreeSet::new();
    for channel in &install.routing_channels {
        if channel.channel_id == 0 {
            return Err(RuntimeFilterDeploymentError::Invalid(format!(
                "runtime filter participant {participant_id} has routing channel id zero"
            )));
        }
        if !routing_channels.insert(channel.channel_id) {
            return Err(RuntimeFilterDeploymentError::Invalid(format!(
                "runtime filter participant {participant_id} repeats routing channel {}",
                channel.channel_id
            )));
        }
        if channel.local_roles.is_empty() {
            return Err(RuntimeFilterDeploymentError::Invalid(format!(
                "runtime filter participant {participant_id} has routing channel {} without a local role",
                channel.channel_id
            )));
        }
        // A loopback route is deliberately mirrored in both directions. The
        // Backend routing shard verifies that such cross-side duplicates are
        // byte-for-byte identical self edges; reject only duplicates within
        // either direction here.
        let mut inbound_route_edges = BTreeSet::new();
        let mut outbound_route_edges = BTreeSet::new();
        for (direction, edges, route_edges) in [
            ("inbound", &channel.inbound_edges, &mut inbound_route_edges),
            (
                "outbound",
                &channel.outbound_edges,
                &mut outbound_route_edges,
            ),
        ] {
            for edge in edges {
                if edge.route_edge_id == 0 {
                    return Err(RuntimeFilterDeploymentError::Invalid(format!(
                        "runtime filter participant {participant_id} has routing channel {} with route edge id zero",
                        channel.channel_id
                    )));
                }
                if !route_edges.insert(edge.route_edge_id) {
                    return Err(RuntimeFilterDeploymentError::Invalid(format!(
                        "runtime filter participant {participant_id} repeats {direction} route edge {} in routing channel {}",
                        edge.route_edge_id, channel.channel_id,
                    )));
                }
                let source = edge.source.as_ref().ok_or_else(|| {
                    RuntimeFilterDeploymentError::Invalid(format!(
                        "runtime filter participant {participant_id} route edge {} has no source",
                        edge.route_edge_id
                    ))
                })?;
                let target = edge.target.as_ref().ok_or_else(|| {
                    RuntimeFilterDeploymentError::Invalid(format!(
                        "runtime filter participant {participant_id} route edge {} has no target",
                        edge.route_edge_id
                    ))
                })?;
                if source.participant_id == 0 || target.participant_id == 0 {
                    return Err(RuntimeFilterDeploymentError::Invalid(format!(
                        "runtime filter participant {participant_id} route edge {} has a zero endpoint participant",
                        edge.route_edge_id
                    )));
                }
            }
        }
    }
    Ok(())
}

#[allow(
    dead_code,
    reason = "Retained for target-specific coordinator integration and regression coverage."
)]
pub(crate) struct CoordinatorRuntimeFilterDeployment {
    artifact_id: RuntimeFilterArtifactId,
    query_id: common::UniqueId,
    deployment_epoch: u64,
    participants: BTreeMap<usize, CoordinatorRuntimeFilterParticipant>,
}

#[allow(
    dead_code,
    reason = "Retained for target-specific coordinator integration and regression coverage."
)]
impl CoordinatorRuntimeFilterDeployment {
    pub(crate) fn new(
        artifact_id: RuntimeFilterArtifactId,
        query_id: common::UniqueId,
        deployment_epoch: u64,
        expected_task_hosting_backend_ids: impl IntoIterator<Item = usize>,
        participants: impl IntoIterator<Item = CoordinatorRuntimeFilterParticipant>,
    ) -> Result<Self, RuntimeFilterDeploymentError> {
        if query_id.hi == 0 && query_id.lo == 0 {
            return Err(RuntimeFilterDeploymentError::Invalid(
                "runtime filter deployment query id must be nonzero".to_string(),
            ));
        }
        if deployment_epoch == 0 {
            return Err(RuntimeFilterDeploymentError::Invalid(
                "runtime filter deployment epoch must be nonzero".to_string(),
            ));
        }

        let expected_task_hosting_backend_ids = expected_task_hosting_backend_ids
            .into_iter()
            .collect::<BTreeSet<_>>();
        let mut by_backend = BTreeMap::new();
        for participant in participants {
            let worker_index = participant.worker_index();
            if by_backend.insert(worker_index, participant).is_some() {
                return Err(RuntimeFilterDeploymentError::Invalid(format!(
                    "runtime filter deployment repeats backend {worker_index}"
                )));
            }
        }
        if !by_backend.is_empty() {
            let actual = by_backend.keys().copied().collect::<BTreeSet<_>>();
            if actual != expected_task_hosting_backend_ids {
                let missing = expected_task_hosting_backend_ids
                    .difference(&actual)
                    .copied()
                    .collect::<Vec<_>>();
                let unknown = actual
                    .difference(&expected_task_hosting_backend_ids)
                    .copied()
                    .collect::<Vec<_>>();
                return Err(RuntimeFilterDeploymentError::Invalid(format!(
                    "runtime filter deployment participant set mismatch: missing={missing:?} unknown={unknown:?}"
                )));
            }
        }
        Ok(Self {
            artifact_id,
            query_id,
            deployment_epoch,
            participants: by_backend,
        })
    }

    pub(crate) const fn artifact_id(&self) -> RuntimeFilterArtifactId {
        self.artifact_id
    }

    pub(crate) fn query_id(&self) -> common::UniqueId {
        self.query_id
    }

    pub(crate) const fn deployment_epoch(&self) -> u64 {
        self.deployment_epoch
    }

    pub(crate) fn participants(
        &self,
    ) -> impl ExactSizeIterator<Item = &CoordinatorRuntimeFilterParticipant> {
        self.participants.values()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.participants.is_empty()
    }
}

fn participant_id_for_backend(worker_index: usize) -> Result<u32, RuntimeFilterDeploymentError> {
    let ordinal = worker_index.checked_add(1).ok_or_else(|| {
        RuntimeFilterDeploymentError::Invalid(
            "runtime filter backend index overflows participant identity".to_string(),
        )
    })?;
    u32::try_from(ordinal).map_err(|_| {
        RuntimeFilterDeploymentError::Invalid(
            "runtime filter backend index exceeds participant identity width".to_string(),
        )
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeFilterDeploymentError {
    Invalid(String),
}

impl fmt::Display for RuntimeFilterDeploymentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for RuntimeFilterDeploymentError {}
