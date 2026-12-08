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

//! Transport-neutral backend membership facts.
//!
//! RPC adapters validate and project their generated membership messages
//! into these values. Role-local topology owners and query coordination retain
//! only this immutable vocabulary, never a protobuf wrapper.

use std::fmt;
use std::sync::Arc;

use novarocks_types::WorkerProcessId;

use crate::RuntimeEndpoint;
use crate::result_support::BoundedRootSupport;

mod catalog_manifest;

pub use catalog_manifest::{
    CATALOG_MANIFEST_ROOT_BYTES, CatalogManifest, CatalogManifestError, CatalogManifestPage,
    CatalogManifestProgress, CatalogManifestReader, CatalogManifestRoot, VerifiedCatalogManifest,
};
pub use novarocks_connector_contract::CatalogManagementMode;

const MAX_DEPLOYMENT_ID_BYTES: usize = 256;
const MAX_BUILD_IDENTITY_BYTES: usize = 256;

// Design: ADR-0295 (docs/adr/ADR-0295-admit-native-backends-by-release-version.md)
/// The immutable release version a node advertises for FE placement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeVersion(Arc<str>);

impl NodeVersion {
    pub fn try_new(value: &str) -> Result<Self, EmptyNodeVersion> {
        if value.is_empty() {
            return Err(EmptyNodeVersion);
        }
        Ok(Self(Arc::from(value)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EmptyNodeVersion;

impl fmt::Display for EmptyNodeVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("node version must be non-empty")
    }
}

impl std::error::Error for EmptyNodeVersion {}

/// Installation identity from the effective Trino node configuration.
/// Independent installations may choose the same value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallationNodeId(Arc<str>);

impl InstallationNodeId {
    pub fn try_new(value: &str) -> Result<Self, InvalidInstallationNodeId> {
        if value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        {
            Ok(Self(Arc::from(value)))
        } else {
            Err(InvalidInstallationNodeId)
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for InstallationNodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidInstallationNodeId;

impl fmt::Display for InvalidInstallationNodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("expected a Trino installation ID")
    }
}

impl std::error::Error for InvalidInstallationNodeId {}

/// The only backend liveness states a membership authority may admit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerReportedState {
    Running,
    Draining,
}

/// The catalog source mode and manifest root frozen for one backend process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogManifestCommitment {
    mode: CatalogManagementMode,
    root: CatalogManifestRoot,
}

impl CatalogManifestCommitment {
    pub const fn new(mode: CatalogManagementMode, root: CatalogManifestRoot) -> Self {
        Self { mode, root }
    }

    pub const fn mode(self) -> CatalogManagementMode {
        self.mode
    }

    pub const fn root(self) -> CatalogManifestRoot {
        self.root
    }
}

/// Immutable worker process facts read from its heartbeat response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerProcessDescriptor {
    process_id: WorkerProcessId,
    node_id: Option<InstallationNodeId>,
    endpoint: RuntimeEndpoint,
    control_endpoint: RuntimeEndpoint,
    deployment_id: String,
    build_identity: String,
    node_version: NodeVersion,
    preparing_positions: usize,
    bounded_root_support: Option<BoundedRootSupport>,
    catalog_manifest: Option<CatalogManifestCommitment>,
}

impl WorkerProcessDescriptor {
    pub fn try_new(
        process_id: WorkerProcessId,
        endpoint: RuntimeEndpoint,
        control_endpoint: RuntimeEndpoint,
        deployment_id: impl Into<String>,
        build_identity: impl Into<String>,
        node_version: NodeVersion,
        preparing_positions: usize,
        node_id: Option<InstallationNodeId>,
    ) -> Result<Self, WorkerProcessDescriptorError> {
        if endpoint == control_endpoint {
            return Err(WorkerProcessDescriptorError::IndependentEndpoints);
        }
        if preparing_positions == 0 {
            return Err(WorkerProcessDescriptorError::PreparingPositions);
        }
        let deployment_id = deployment_id.into();
        validate_text(
            &deployment_id,
            MAX_DEPLOYMENT_ID_BYTES,
            WorkerProcessDescriptorError::DeploymentId,
        )?;
        let build_identity = build_identity.into();
        validate_text(
            &build_identity,
            MAX_BUILD_IDENTITY_BYTES,
            WorkerProcessDescriptorError::BuildIdentity,
        )?;
        Ok(Self {
            process_id,
            node_id,
            endpoint,
            control_endpoint,
            deployment_id,
            build_identity,
            node_version,
            preparing_positions,
            bounded_root_support: None,
            catalog_manifest: None,
        })
    }

    /// Optional root support must use this process's already-frozen control
    /// endpoint. Configuring independent endpoints does not advertise support.
    pub fn with_bounded_root_support(
        mut self,
        support: BoundedRootSupport,
    ) -> Result<Self, WorkerProcessDescriptorError> {
        if support.control_endpoint() != &self.control_endpoint {
            return Err(WorkerProcessDescriptorError::ConflictingControlEndpoint);
        }
        if self
            .bounded_root_support
            .as_ref()
            .is_some_and(|current| current != &support)
        {
            return Err(WorkerProcessDescriptorError::ConflictingRootSupport);
        }
        self.bounded_root_support = Some(support);
        Ok(self)
    }
    pub fn bounded_root_support(&self) -> Option<&BoundedRootSupport> {
        self.bounded_root_support.as_ref()
    }
    pub fn require_bounded_root_support(
        &self,
    ) -> Result<&BoundedRootSupport, WorkerProcessDescriptorError> {
        self.bounded_root_support
            .as_ref()
            .ok_or(WorkerProcessDescriptorError::MissingRootSupport)
    }

    pub fn with_catalog_manifest(
        mut self,
        manifest: CatalogManifestCommitment,
    ) -> Result<Self, WorkerProcessDescriptorError> {
        if self
            .catalog_manifest
            .is_some_and(|current| current != manifest)
        {
            return Err(WorkerProcessDescriptorError::ConflictingCatalogManifest);
        }
        self.catalog_manifest = Some(manifest);
        Ok(self)
    }

    /// The FE does not interpret this commitment for a different node version.
    pub const fn catalog_manifest(&self) -> Option<CatalogManifestCommitment> {
        self.catalog_manifest
    }

    pub const fn process_id(&self) -> WorkerProcessId {
        self.process_id
    }

    /// A foreign-version worker may omit its installation identity.
    pub fn node_id(&self) -> Option<&InstallationNodeId> {
        self.node_id.as_ref()
    }

    pub fn endpoint(&self) -> &RuntimeEndpoint {
        &self.endpoint
    }

    pub fn control_endpoint(&self) -> &RuntimeEndpoint {
        &self.control_endpoint
    }

    pub fn deployment_id(&self) -> &str {
        &self.deployment_id
    }

    pub fn build_identity(&self) -> &str {
        &self.build_identity
    }

    /// Immutable per-Context preparation positions advertised by this process.
    pub const fn preparing_positions(&self) -> usize {
        self.preparing_positions
    }

    pub fn node_version(&self) -> &NodeVersion {
        &self.node_version
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerProcessDescriptorError {
    PreparingPositions,
    IndependentEndpoints,
    ConflictingControlEndpoint,
    ConflictingRootSupport,
    MissingRootSupport,
    ConflictingCatalogManifest,
    DeploymentId,
    BuildIdentity,
}

impl fmt::Display for WorkerProcessDescriptorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IndependentEndpoints => {
                formatter.write_str("backend control and data endpoints must be distinct")
            }
            Self::ConflictingControlEndpoint => formatter
                .write_str("bounded root support must use the frozen backend control endpoint"),
            Self::ConflictingRootSupport => {
                formatter.write_str("backend root support is immutable")
            }
            Self::MissingRootSupport => {
                formatter.write_str("backend does not advertise bounded root delivery")
            }
            Self::ConflictingCatalogManifest => {
                formatter.write_str("backend catalog manifest commitment is immutable")
            }
            Self::PreparingPositions => {
                formatter.write_str("backend preparation positions must be positive")
            }
            Self::DeploymentId => {
                formatter.write_str("deployment id must be non-empty and at most 256 bytes")
            }
            Self::BuildIdentity => {
                formatter.write_str("build identity must be non-empty and at most 256 bytes")
            }
        }
    }
}

impl std::error::Error for WorkerProcessDescriptorError {}

fn validate_text(
    value: &str,
    maximum_bytes: usize,
    error: WorkerProcessDescriptorError,
) -> Result<(), WorkerProcessDescriptorError> {
    if value.trim().is_empty() || value.len() > maximum_bytes {
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        CatalogManagementMode, CatalogManifestCommitment, CatalogManifestRoot, InstallationNodeId,
        NodeVersion, WorkerProcessDescriptor, WorkerProcessDescriptorError,
    };
    use crate::RuntimeEndpoint;
    use novarocks_types::WorkerProcessId;

    #[test]
    fn a_backend_cannot_change_its_manifest_mode_or_root() {
        let descriptor = WorkerProcessDescriptor::try_new(
            WorkerProcessId::new_v7(),
            RuntimeEndpoint::new("be-0.internal", 9060).unwrap(),
            RuntimeEndpoint::new("be-0.internal", 9061).unwrap(),
            "warehouse-a",
            "build",
            NodeVersion::try_new("novarocks-00000007").unwrap(),
            4096,
            Some(InstallationNodeId::try_new("worker-test").unwrap()),
        )
        .unwrap();
        let root = CatalogManifestRoot::from_bytes([11; 32]);
        let first = CatalogManifestCommitment::new(CatalogManagementMode::Static, root);
        let installed = descriptor.clone().with_catalog_manifest(first).unwrap();
        assert_eq!(installed.catalog_manifest(), Some(first));
        assert_ne!(installed, descriptor);
        assert_eq!(
            installed.clone().with_catalog_manifest(first),
            Ok(installed.clone())
        );
        for changed in [
            CatalogManifestCommitment::new(CatalogManagementMode::DevMemory, root),
            CatalogManifestCommitment::new(
                CatalogManagementMode::Static,
                CatalogManifestRoot::from_bytes([12; 32]),
            ),
        ] {
            let independently_projected =
                descriptor.clone().with_catalog_manifest(changed).unwrap();
            assert_eq!(independently_projected.process_id(), installed.process_id());
            assert_ne!(independently_projected, installed);
            assert_eq!(
                installed.clone().with_catalog_manifest(changed),
                Err(WorkerProcessDescriptorError::ConflictingCatalogManifest)
            );
        }
    }

    #[test]
    fn descriptor_rejects_empty_or_oversized_identity_text() {
        let endpoint = RuntimeEndpoint::new("be-0.internal", 9060).expect("endpoint");
        assert_eq!(
            WorkerProcessDescriptor::try_new(
                WorkerProcessId::new_v7(),
                endpoint.clone(),
                RuntimeEndpoint::new("be-0.internal", 9061).unwrap(),
                "",
                "build",
                NodeVersion::try_new("novarocks-00000007").unwrap(),
                4096,
                Some(InstallationNodeId::try_new("worker-test").unwrap()),
            ),
            Err(WorkerProcessDescriptorError::DeploymentId)
        );
        assert_eq!(
            WorkerProcessDescriptor::try_new(
                WorkerProcessId::new_v7(),
                endpoint,
                RuntimeEndpoint::new("be-0.internal", 9061).unwrap(),
                "deployment",
                "b".repeat(257),
                NodeVersion::try_new("novarocks-00000007").unwrap(),
                4096,
                Some(InstallationNodeId::try_new("worker-test").unwrap()),
            ),
            Err(WorkerProcessDescriptorError::BuildIdentity)
        );
    }

    #[test]
    fn root_support_is_explicit_and_immutable_for_one_process() {
        use crate::result_support::BoundedRootSupport;
        use novarocks_result_types::RootProfileId;
        let base = WorkerProcessDescriptor::try_new(
            WorkerProcessId::new_v7(),
            RuntimeEndpoint::new("be", 9060).unwrap(),
            RuntimeEndpoint::new("be", 9061).unwrap(),
            "deployment",
            "build",
            NodeVersion::try_new("novarocks-00000007").unwrap(),
            4096,
            Some(InstallationNodeId::try_new("worker-test").unwrap()),
        )
        .unwrap();
        assert_eq!(
            base.require_bounded_root_support(),
            Err(WorkerProcessDescriptorError::MissingRootSupport)
        );
        assert_eq!(
            base.control_endpoint(),
            &RuntimeEndpoint::new("be", 9061).unwrap()
        );
        assert!(
            base.clone()
                .with_bounded_root_support(BoundedRootSupport::new(
                    base.endpoint().clone(),
                    RootProfileId::V1,
                ))
                .is_err()
        );
        let support =
            BoundedRootSupport::new(RuntimeEndpoint::new("be", 9061).unwrap(), RootProfileId::V1);
        let enabled = base.with_bounded_root_support(support.clone()).unwrap();
        assert_eq!(
            enabled.clone().with_bounded_root_support(support).unwrap(),
            enabled
        );
        assert_eq!(
            enabled.with_bounded_root_support(BoundedRootSupport::new(
                RuntimeEndpoint::new("be", 9062).unwrap(),
                RootProfileId::V1,
            )),
            Err(WorkerProcessDescriptorError::ConflictingControlEndpoint)
        );
    }

    #[test]
    fn mandatory_control_endpoint_is_distinct_and_part_of_exact_process_facts() {
        let process = WorkerProcessId::new_v7();
        let data = RuntimeEndpoint::new("be", 9060).unwrap();
        assert_eq!(
            WorkerProcessDescriptor::try_new(
                process,
                data.clone(),
                data.clone(),
                "deployment",
                "build",
                NodeVersion::try_new("novarocks-00000007").unwrap(),
                4096,
                Some(InstallationNodeId::try_new("worker-test").unwrap()),
            ),
            Err(WorkerProcessDescriptorError::IndependentEndpoints),
        );
        let descriptor = |port| {
            WorkerProcessDescriptor::try_new(
                process,
                data.clone(),
                RuntimeEndpoint::new("be", port).unwrap(),
                "deployment",
                "build",
                NodeVersion::try_new("novarocks-00000007").unwrap(),
                4096,
                Some(InstallationNodeId::try_new("worker-test").unwrap()),
            )
            .unwrap()
        };
        let first = descriptor(9061);
        let replacement = descriptor(9062);
        assert_eq!(first.process_id(), replacement.process_id());
        assert_eq!(first.endpoint(), replacement.endpoint());
        assert_ne!(first, replacement);
        assert!(first.bounded_root_support().is_none());
        assert_eq!(
            first.with_bounded_root_support(crate::result_support::BoundedRootSupport::new(
                RuntimeEndpoint::new("be", 9062).unwrap(),
                novarocks_result_types::RootProfileId::V1,
            )),
            Err(WorkerProcessDescriptorError::ConflictingControlEndpoint),
        );
    }
}
