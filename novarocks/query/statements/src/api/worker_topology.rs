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

//! Query-application backend topology and lifecycle boundary.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use novarocks_execution_contract::{
    AdmissionEpochCapability, CatalogManagementMode, RuntimeEndpoint, VerifiedCatalogManifest,
    WorkerProcessDescriptor, WorkerReportedState,
};
use novarocks_types::WorkerProcessId;

/// Coordinator-owned topology and backend-management boundary consumed by core.
///
/// Core intentionally has no registry singleton, heartbeat loop, or role-aware
/// backend-management implementation. Composition roots inject this port.
pub trait WorkerTopologyPort: Send + Sync + 'static {
    fn snapshot(&self) -> Result<WorkerTopologySnapshot, WorkerTopologyError>;

    /// Subscribes to exact topology revision changes. Consumers must re-read
    /// [`Self::snapshot`] after every notification; the revision is only a
    /// wake-up hint and never a schedulable topology by itself.
    fn subscribe_changes(&self) -> tokio::sync::watch::Receiver<u64>;

    fn validate_snapshot(
        &self,
        expected: &WorkerTopologySnapshot,
    ) -> Result<(), WorkerTopologyValidationError>;

    /// Wait for a newer non-empty eligible snapshot without extending the
    /// statement's original deadline. This is used only between a fully
    /// aborted pre-ready round and its one permitted replacement round.
    fn wait_for_eligible_after(
        &self,
        revision: u64,
        deadline: Instant,
    ) -> Result<WorkerTopologySnapshot, WorkerTopologyError>;

    /// Records one successfully acknowledged Stage batch.  `fragment_count`
    /// remains separate from the batch boundary so service-only participants
    /// are visible to lifecycle accounting without inflating fragment counts.
    fn record_successful_stage(&self, backend_idx: usize, fragment_count: usize);
}

pub type WorkerTopologyService = Arc<dyn WorkerTopologyPort>;
pub type BeId = u32;

/// Narrow exact process-lifecycle evidence for active pre-ready observation
/// and residual convergence.
/// It has no snapshot, placement, or successor-scheduling capability.
pub trait WorkerProcessObservationPort: Send + Sync + 'static {
    fn subscribe_process_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        let (_, receiver) = tokio::sync::watch::channel(0);
        receiver
    }

    /// Freezes a read-only observation of the registration that presently
    /// holds this exact process and data endpoint. Ports with no registration
    /// lifetimes may provide a direct observation instead.
    fn bind_process_at_endpoint(
        &self,
        _expected_process: WorkerProcessId,
        _expected_endpoint: &RuntimeEndpoint,
    ) -> Option<Arc<dyn WorkerProcessObservationBinding>> {
        None
    }

    /// Observes the lifecycle relationship between one frozen process and the
    /// exact endpoint it owned when the attempt was prepared. A missing or
    /// heartbeat-unobservable process is not replacement evidence.
    fn observe_process_at_endpoint(
        &self,
        expected_process: WorkerProcessId,
        expected_endpoint: &RuntimeEndpoint,
    ) -> Result<WorkerProcessObservation, WorkerTopologyError>;
}

pub type WorkerProcessObservationService = Arc<dyn WorkerProcessObservationPort>;

pub trait WorkerProcessObservationBinding: std::fmt::Debug + Send + Sync + 'static {
    fn observe(&self) -> Result<WorkerProcessObservation, WorkerTopologyError>;
}

/// Exact process evidence; it does not select recovery or schedule a successor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerProcessObservation {
    /// The frozen process still owns the endpoint and is currently observable.
    Current,
    /// No exact positive lifecycle fact is available yet.
    Unobservable,
    /// An exact successor was verified in the original registration.
    Replaced { current_process: WorkerProcessId },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerTopologyError {
    DuplicateBackendId { backend_idx: usize },
    RevisionExhausted,
    Unavailable { message: String },
}

impl fmt::Display for WorkerTopologyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateBackendId { backend_idx } => {
                write!(
                    f,
                    "backend topology snapshot contains duplicate backend id {backend_idx}"
                )
            }
            Self::RevisionExhausted => write!(f, "backend topology revision space is exhausted"),
            Self::Unavailable { message } => {
                write!(f, "backend topology is unavailable: {message}")
            }
        }
    }
}

impl std::error::Error for WorkerTopologyError {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerTopologyValidationError {
    RevisionChanged {
        captured_revision: u64,
        current_revision: u64,
    },
    GenerationChanged {
        backend_idx: usize,
        captured_generation: WorkerProcessId,
        current_generation: WorkerProcessId,
        captured_revision: u64,
        current_revision: u64,
    },
    TargetMissing {
        backend_idx: usize,
        captured_generation: WorkerProcessId,
        captured_revision: u64,
        current_revision: u64,
    },
    ContentChangedWithoutRevision {
        revision: u64,
    },
    Unavailable(WorkerTopologyError),
}

impl fmt::Display for WorkerTopologyValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RevisionChanged {
                captured_revision,
                current_revision,
            } => write!(
                f,
                "backend topology changed: captured revision {captured_revision}, current revision {current_revision}"
            ),
            Self::GenerationChanged {
                backend_idx,
                captured_generation,
                current_generation,
                captured_revision,
                current_revision,
            } => write!(
                f,
                "backend {backend_idx} generation changed: captured {captured_generation} at revision {captured_revision}, current {current_generation} at revision {current_revision}"
            ),
            Self::TargetMissing {
                backend_idx,
                captured_generation,
                captured_revision,
                current_revision,
            } => write!(
                f,
                "backend {backend_idx} generation {captured_generation} from revision {captured_revision} is no longer live at revision {current_revision}"
            ),
            Self::ContentChangedWithoutRevision { revision } => write!(
                f,
                "backend topology content changed without a revision advance at revision {revision}"
            ),
            Self::Unavailable(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for WorkerTopologyValidationError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveBackendSnapshot {
    entries: Vec<(usize, SocketAddr)>,
}

impl LiveBackendSnapshot {
    pub fn new(entries: Vec<(usize, SocketAddr)>) -> Self {
        Self { entries }
    }

    pub fn from_endpoints(backends: Vec<SocketAddr>) -> Self {
        Self::new(backends.into_iter().enumerate().collect())
    }

    pub fn entries(&self) -> &[(usize, SocketAddr)] {
        &self.entries
    }
}

#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "heartbeat returns the exact descriptor inline; boxing changes the role-adapter topology contract"
)]
pub enum HeartbeatOutcome {
    Ok {
        /// The process descriptor returned from the registered control
        /// address. The topology owner checks the address and deployment.
        descriptor: WorkerProcessDescriptor,
        reported_state: WorkerReportedState,
        num_cores: u32,
        admission_epoch_capability: AdmissionEpochCapability,
        now_ms: i64,
    },
    Failed {
        err: String,
    },
}

#[derive(Clone, Debug)]
pub struct LiveWorkerTarget {
    backend_idx: usize,
    descriptor: WorkerProcessDescriptor,
    admission_epoch_capability: AdmissionEpochCapability,
    catalog_manifest: Option<Arc<VerifiedCatalogManifest>>,
}

impl LiveWorkerTarget {
    pub fn new(
        backend_idx: usize,
        descriptor: WorkerProcessDescriptor,
        admission_epoch_capability: AdmissionEpochCapability,
    ) -> Self {
        Self {
            backend_idx,
            descriptor,
            admission_epoch_capability,
            catalog_manifest: None,
        }
    }

    /// Publish only an entire manifest verified for the descriptor's exact
    /// process and root. A topology reader never sees partial page state.
    pub fn with_catalog_manifest(
        mut self,
        manifest: Arc<VerifiedCatalogManifest>,
    ) -> Result<Self, WorkerTopologyError> {
        let commitment =
            self.descriptor
                .catalog_manifest()
                .ok_or_else(|| WorkerTopologyError::Unavailable {
                    message: "backend target does not advertise a catalog manifest".into(),
                })?;
        if manifest.process_id() != self.descriptor.process_id()
            || manifest.root() != commitment.root()
        {
            return Err(WorkerTopologyError::Unavailable {
                message: "verified catalog manifest differs from the backend target".into(),
            });
        }
        if commitment.mode() == CatalogManagementMode::DevMemory && !manifest.handles().is_empty() {
            return Err(WorkerTopologyError::Unavailable {
                message: "a development backend cannot advertise startup catalog definitions"
                    .into(),
            });
        }
        if self.catalog_manifest.is_none() {
            self.catalog_manifest = Some(manifest);
        }
        Ok(self)
    }

    pub fn catalog_manifest(&self) -> Option<&VerifiedCatalogManifest> {
        self.catalog_manifest.as_deref()
    }

    pub const fn backend_idx(&self) -> usize {
        self.backend_idx
    }

    pub fn descriptor(&self) -> &WorkerProcessDescriptor {
        &self.descriptor
    }

    pub const fn admission_epoch_capability(&self) -> AdmissionEpochCapability {
        self.admission_epoch_capability
    }

    pub const fn process_id(&self) -> Result<WorkerProcessId, WorkerTopologyError> {
        Ok(self.descriptor.process_id())
    }

    /// What this target commits a frozen plan to: which slot, and exactly
    /// which process fills it.
    ///
    /// The admission capability is not part of it. It is a token this target
    /// hands out, read fresh each time and advancing as that backend's
    /// admission ledger does; a plan is not invalidated by it moving.
    pub const fn placement(&self) -> (usize, &WorkerProcessDescriptor) {
        (self.backend_idx, &self.descriptor)
    }

    pub fn endpoint(&self) -> Result<RuntimeEndpoint, WorkerTopologyError> {
        Ok(self.descriptor.endpoint().clone())
    }
}

impl PartialEq for LiveWorkerTarget {
    fn eq(&self, other: &Self) -> bool {
        self.backend_idx == other.backend_idx
            && self.descriptor == other.descriptor
            && self.admission_epoch_capability == other.admission_epoch_capability
            && self.catalog_manifest.is_some() == other.catalog_manifest.is_some()
    }
}

impl Eq for LiveWorkerTarget {}

/// An immutable, versioned view of the backend targets available when a
/// request was admitted. The owner is responsible for advancing `revision`
/// for every membership or generation change.
///
/// CLS-R2 boundary: durable membership authority is coordinator-owned
/// (`ADR-0013`) and the service that advances `revision` moves there. This
/// observed snapshot stays with the aggregate package because `connector`
/// consumes it; that consumer leaves with CLS-R5.
// Design: ADR-0011 (docs/adr/ADR-0011-immutable-request-execution-context.md)
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerTopologySnapshot {
    revision: u64,
    targets: Arc<[LiveWorkerTarget]>,
    catalog_management_mode: Option<CatalogManagementMode>,
}

impl WorkerTopologySnapshot {
    /// Whether these two snapshots commit a plan to the same work in the same
    /// places, ignoring each target's admission capability.
    ///
    /// Plain equality would also compare the capabilities, and those advance
    /// on their own many times a second on a busy backend -- so a frozen plan
    /// would look changed while nothing about where it runs had moved.
    pub fn places_the_same_work_as(&self, other: &Self) -> bool {
        self.revision == other.revision
            && self.catalog_management_mode == other.catalog_management_mode
            && self.targets.len() == other.targets.len()
            && self
                .targets
                .iter()
                .zip(other.targets.iter())
                .all(|(left, right)| {
                    left.placement() == right.placement()
                        && left.catalog_manifest.is_some() == right.catalog_manifest.is_some()
                })
    }

    pub fn try_new(
        revision: u64,
        mut targets: Vec<LiveWorkerTarget>,
    ) -> Result<Self, WorkerTopologyError> {
        targets.sort_by_key(|target| target.backend_idx());
        for pair in targets.windows(2) {
            if pair[0].backend_idx() == pair[1].backend_idx() {
                return Err(WorkerTopologyError::DuplicateBackendId {
                    backend_idx: pair[0].backend_idx(),
                });
            }
        }
        Ok(Self {
            revision,
            targets: targets.into(),
            catalog_management_mode: None,
        })
    }

    pub fn empty(revision: u64) -> Self {
        Self {
            revision,
            targets: Arc::from([]),
            catalog_management_mode: None,
        }
    }

    /// Attach the Coordinator role's frozen selection. Legacy topology
    /// producers have no role-local placement requirement to report.
    pub fn with_catalog_management_mode(
        mut self,
        mode: CatalogManagementMode,
    ) -> Result<Self, WorkerTopologyError> {
        if self
            .catalog_management_mode
            .is_some_and(|current| current != mode)
        {
            return Err(WorkerTopologyError::Unavailable {
                message: "coordinator catalog management mode is immutable".into(),
            });
        }
        self.catalog_management_mode = Some(mode);
        Ok(self)
    }

    pub const fn catalog_management_mode(&self) -> Option<CatalogManagementMode> {
        self.catalog_management_mode
    }

    pub const fn revision(&self) -> u64 {
        self.revision
    }

    pub fn targets(&self) -> &[LiveWorkerTarget] {
        &self.targets
    }

    pub fn target(&self, backend_idx: usize) -> Option<LiveWorkerTarget> {
        self.targets
            .binary_search_by_key(&backend_idx, |target| target.backend_idx())
            .ok()
            .map(|index| self.targets[index].clone())
    }
}

#[cfg(test)]
#[allow(
    dead_code,
    reason = "Retained for target-specific coordinator integration and regression coverage."
)]
pub(crate) struct NoopWorkerTopologyPort;

#[cfg(test)]
impl WorkerTopologyPort for NoopWorkerTopologyPort {
    fn snapshot(&self) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        Ok(WorkerTopologySnapshot::empty(0))
    }

    fn subscribe_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        let (_, receiver) = tokio::sync::watch::channel(0);
        receiver
    }

    fn validate_snapshot(
        &self,
        expected: &WorkerTopologySnapshot,
    ) -> Result<(), WorkerTopologyValidationError> {
        let current = self
            .snapshot()
            .map_err(WorkerTopologyValidationError::Unavailable)?;
        if current == *expected {
            Ok(())
        } else {
            Err(
                WorkerTopologyValidationError::ContentChangedWithoutRevision {
                    revision: expected.revision(),
                },
            )
        }
    }

    fn wait_for_eligible_after(
        &self,
        _revision: u64,
        _deadline: Instant,
    ) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        Err(WorkerTopologyError::Unavailable {
            message: "backend topology port is not installed".to_string(),
        })
    }

    fn record_successful_stage(&self, _backend_idx: usize, _fragment_count: usize) {}
}

#[cfg(test)]
impl WorkerProcessObservationPort for NoopWorkerTopologyPort {
    fn observe_process_at_endpoint(
        &self,
        _expected_process: WorkerProcessId,
        _expected_endpoint: &RuntimeEndpoint,
    ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
        Ok(WorkerProcessObservation::Unobservable)
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;

    use super::{LiveWorkerTarget, WorkerTopologyError, WorkerTopologySnapshot};
    use novarocks_connector_contract::{CatalogHandle, CatalogVersion, ConnectorInstanceId};
    use novarocks_execution_contract::{
        AdmissionEpochCapability, CatalogManagementMode, CatalogManifest,
        CatalogManifestCommitment, CatalogManifestProgress, CatalogManifestReader,
        CatalogManifestRoot, RuntimeEndpoint, VerifiedCatalogManifest, WorkerProcessDescriptor,
    };
    use novarocks_types::WorkerProcessId;

    fn admission_epoch() -> AdmissionEpochCapability {
        AdmissionEpochCapability::try_from_bytes([0x61; 16]).expect("nonzero epoch")
    }

    fn descriptor(endpoint: SocketAddr) -> WorkerProcessDescriptor {
        let process_id = WorkerProcessId::new_v7();
        WorkerProcessDescriptor::try_new(
            process_id,
            RuntimeEndpoint::new(endpoint.ip().to_string(), i32::from(endpoint.port()))
                .expect("valid endpoint"),
            RuntimeEndpoint::new(format!("control-{process_id}.test.invalid"), 19061)
                .expect("valid control endpoint"),
            "test-deployment",
            "test-build",
            novarocks_execution_contract::membership::NodeVersion::try_new("novarocks-test")
                .unwrap(),
            4096,
            Some(novarocks_execution_contract::InstallationNodeId::try_new("worker-test").unwrap()),
        )
        .expect("valid descriptor")
    }

    fn verify(
        process: WorkerProcessId,
        manifest: &CatalogManifest,
    ) -> Arc<VerifiedCatalogManifest> {
        let CatalogManifestProgress::Verified(verified) =
            CatalogManifestReader::new(process, manifest.root())
                .accept_page(manifest.page(process, 0, usize::MAX).unwrap())
                .unwrap()
        else {
            panic!("a complete stream must produce a verified catalog manifest");
        };
        Arc::new(verified)
    }

    #[test]
    fn topology_snapshot_sorts_targets_by_backend_id() {
        let endpoint = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9030);
        let snapshot = WorkerTopologySnapshot::try_new(
            7,
            vec![
                LiveWorkerTarget::new(9, descriptor(endpoint), admission_epoch()),
                LiveWorkerTarget::new(2, descriptor(endpoint), admission_epoch()),
            ],
        )
        .expect("distinct targets form a snapshot");

        assert_eq!(snapshot.revision(), 7);
        assert_eq!(
            snapshot
                .targets()
                .iter()
                .map(|target| target.backend_idx())
                .collect::<Vec<_>>(),
            vec![2, 9]
        );
    }

    #[test]
    fn topology_snapshot_rejects_duplicate_backend_ids() {
        let endpoint = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9030);
        assert_eq!(
            WorkerTopologySnapshot::try_new(
                7,
                vec![
                    LiveWorkerTarget::new(2, descriptor(endpoint), admission_epoch()),
                    LiveWorkerTarget::new(2, descriptor(endpoint), admission_epoch()),
                ],
            ),
            Err(WorkerTopologyError::DuplicateBackendId { backend_idx: 2 })
        );
    }

    #[test]
    fn a_verified_catalog_manifest_changes_placement_only_for_its_exact_target() {
        let endpoint = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9030);
        let uncommitted = descriptor(endpoint);
        let process = uncommitted.process_id();
        let manifest = CatalogManifest::try_from_handles([]).unwrap();
        let root = manifest.root();
        let verified = verify(process, &manifest);
        let commitment = CatalogManifestCommitment::new(CatalogManagementMode::Static, root);
        assert!(
            LiveWorkerTarget::new(0, uncommitted.clone(), admission_epoch())
                .with_catalog_manifest(verified.clone())
                .is_err()
        );
        assert!(
            LiveWorkerTarget::new(
                0,
                descriptor(endpoint)
                    .with_catalog_manifest(commitment)
                    .unwrap(),
                admission_epoch(),
            )
            .with_catalog_manifest(verified.clone())
            .is_err()
        );
        let bad_root = CatalogManifestCommitment::new(
            CatalogManagementMode::Static,
            CatalogManifestRoot::from_bytes([0; 32]),
        );
        assert!(
            LiveWorkerTarget::new(
                0,
                uncommitted.clone().with_catalog_manifest(bad_root).unwrap(),
                admission_epoch(),
            )
            .with_catalog_manifest(verified.clone())
            .is_err()
        );
        let target = LiveWorkerTarget::new(
            0,
            uncommitted.with_catalog_manifest(commitment).unwrap(),
            admission_epoch(),
        );
        let projected = target.clone().with_catalog_manifest(verified).unwrap();
        assert_eq!(projected.catalog_manifest().unwrap().root(), root);
        assert!(target.catalog_manifest().is_none());
        let pending = WorkerTopologySnapshot::try_new(7, vec![target]).unwrap();
        let ready = WorkerTopologySnapshot::try_new(7, vec![projected]).unwrap();
        assert!(!ready.places_the_same_work_as(&pending));
    }

    #[test]
    fn development_targets_advertise_empty_startup_manifests() {
        let endpoint = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9030);
        let descriptor = descriptor(endpoint);
        let empty = CatalogManifest::try_from_handles([]).unwrap();
        let installed = CatalogManifest::try_from_handles([CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical("lake").unwrap(),
            CatalogVersion::from_bytes([7; 32]),
        )])
        .unwrap();
        for (manifest, accepted) in [(&empty, true), (&installed, false)] {
            let verified = verify(descriptor.process_id(), manifest);
            let commitment =
                CatalogManifestCommitment::new(CatalogManagementMode::DevMemory, manifest.root());
            let exact = descriptor
                .clone()
                .with_catalog_manifest(commitment)
                .unwrap();
            assert_eq!(
                LiveWorkerTarget::new(0, exact, admission_epoch())
                    .with_catalog_manifest(verified)
                    .is_ok(),
                accepted,
            );
        }
    }

    #[test]
    fn a_snapshot_cannot_change_its_own_frozen_catalog_management_mode() {
        let absent = WorkerTopologySnapshot::empty(3);
        let stat = absent
            .clone()
            .with_catalog_management_mode(CatalogManagementMode::Static)
            .unwrap();
        assert_eq!(
            stat.catalog_management_mode(),
            Some(CatalogManagementMode::Static)
        );
        let dynamic = absent
            .clone()
            .with_catalog_management_mode(CatalogManagementMode::DevMemory)
            .unwrap();
        assert!(!absent.places_the_same_work_as(&stat));
        assert!(!dynamic.places_the_same_work_as(&stat));
        assert!(
            stat.clone()
                .with_catalog_management_mode(CatalogManagementMode::DevMemory)
                .is_err()
        );
        assert_eq!(
            stat.clone()
                .with_catalog_management_mode(CatalogManagementMode::Static)
                .unwrap(),
            stat
        );
    }
}
