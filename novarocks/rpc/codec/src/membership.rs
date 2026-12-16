//! Validated backend membership wire values.
//!
//! The generated protobuf messages remain the stored representation. This
//! module is the sole structural validation boundary for process identity,
//! descriptor, announce, and heartbeat membership carriers.

use crate::lifecycle::QueryControlEndpoint;
use crate::lifecycle::identity::{decode_worker_process_id, encode_worker_process_id};
use crate::{FieldPath, ProtocolError, ProtocolErrorKind};
use novarocks_cluster_types::WorkerProcessId as DomainWorkerProcessId;
use novarocks_cluster_types::{InstallationNodeId, NodeVersion};
use novarocks_execution_types::{
    CATALOG_MANIFEST_ROOT_BYTES, CatalogManagementMode, CatalogManifestCommitment,
    CatalogManifestRoot, RuntimeEndpoint,
    WorkerProcessDescriptor as ContractWorkerProcessDescriptor,
};
use novarocks_proto::{catalog, novarocks};

/// Validated generated backend process identity.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerProcessId {
    raw: novarocks::WorkerProcessId,
}

impl WorkerProcessId {
    pub fn from_domain(value: DomainWorkerProcessId) -> Self {
        Self {
            raw: encode_worker_process_id(value),
        }
    }

    pub fn parse(raw: novarocks::WorkerProcessId) -> Result<Self, ProtocolError> {
        domain_process_id(&raw)?;
        Ok(Self { raw })
    }

    pub fn domain(&self) -> Result<DomainWorkerProcessId, ProtocolError> {
        domain_process_id(&self.raw)
    }

    pub const fn as_proto(&self) -> &novarocks::WorkerProcessId {
        &self.raw
    }
}

/// Transport-neutral backend state validated from a generated representation.
pub use novarocks_execution_types::WorkerReportedState;

/// Validated generated backend process descriptor.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerProcessDescriptor {
    raw: novarocks::WorkerProcessDescriptor,
}

impl WorkerProcessDescriptor {
    pub fn new(
        process_id: DomainWorkerProcessId,
        endpoint: QueryControlEndpoint,
        control_endpoint: QueryControlEndpoint,
        deployment_id: impl Into<String>,
        build_identity: impl Into<String>,
        node_version: NodeVersion,
        node_id: InstallationNodeId,
    ) -> Result<Self, ProtocolError> {
        let endpoint =
            RuntimeEndpoint::new(endpoint.host(), i32::from(endpoint.port())).map_err(|error| {
                invalid(
                    FieldPath::root("worker_process_descriptor").field("endpoint"),
                    format!("backend process endpoint is invalid: {error}"),
                )
            })?;
        let control_endpoint =
            RuntimeEndpoint::new(control_endpoint.host(), i32::from(control_endpoint.port()))
                .map_err(|error| {
                    invalid(
                        FieldPath::root("worker_process_descriptor").field("control_endpoint"),
                        format!("backend control endpoint is invalid: {error}"),
                    )
                })?;
        ContractWorkerProcessDescriptor::try_new(
            process_id,
            endpoint,
            control_endpoint,
            deployment_id,
            build_identity,
            node_version,
            Some(node_id),
        )
        .map(Self::from_contract)
        .map_err(|error| {
            invalid(
                FieldPath::root("worker_process_descriptor"),
                error.to_string(),
            )
        })
    }

    pub fn parse(raw: novarocks::WorkerProcessDescriptor) -> Result<Self, ProtocolError> {
        Self::decode(&raw, None, false).map(Self::from_contract)
    }

    /// Decode the original heartbeat wire descriptor directly into its domain
    /// projection. A same-version peer must advertise its installation ID.
    /// A foreign-version peer may omit it and contributes no local
    /// interpretation of its catalog manifest.
    pub fn decode_for_heartbeat(
        raw: &novarocks::WorkerProcessDescriptor,
        local_version: &NodeVersion,
        require_catalog_manifest: bool,
    ) -> Result<ContractWorkerProcessDescriptor, ProtocolError> {
        Self::decode(raw, Some(local_version), require_catalog_manifest)
    }

    fn decode(
        raw: &novarocks::WorkerProcessDescriptor,
        local_version: Option<&NodeVersion>,
        require_catalog_manifest: bool,
    ) -> Result<ContractWorkerProcessDescriptor, ProtocolError> {
        let process_id = required_process_id(
            &raw.process_id,
            FieldPath::root("worker_process_descriptor").field("process_id"),
        )?;
        let endpoint = raw.endpoint.clone().ok_or_else(|| {
            missing(
                FieldPath::root("worker_process_descriptor").field("endpoint"),
                "backend process endpoint is required",
            )
        })?;
        let endpoint = QueryControlEndpoint::parse(endpoint).map_err(|error| {
            prefix_path(
                FieldPath::root("worker_process_descriptor").field("endpoint"),
                error,
            )
        })?;
        let node_version = required_node_version(
            raw.node_version.as_deref(),
            FieldPath::root("worker_process_descriptor").field("node_version"),
        )?;
        let path = FieldPath::root("worker_process_descriptor").field("node_id");
        let node_id = match raw.node_id.as_deref() {
            Some(id) => Some(
                InstallationNodeId::try_new(id)
                    .map_err(|error| invalid(path, error.to_string()))?,
            ),
            None if local_version == Some(&node_version) => {
                return Err(missing(
                    path,
                    "a worker with the local node version must advertise its node ID",
                ));
            }
            None => None,
        };
        let control_endpoint = raw.control_endpoint.clone().ok_or_else(|| {
            missing(
                FieldPath::root("worker_process_descriptor").field("control_endpoint"),
                "backend control endpoint is required",
            )
        })?;
        let control_endpoint = QueryControlEndpoint::parse(control_endpoint).map_err(|error| {
            prefix_path(
                FieldPath::root("worker_process_descriptor").field("control_endpoint"),
                error,
            )
        })?;
        let control_endpoint =
            RuntimeEndpoint::new(control_endpoint.host(), i32::from(control_endpoint.port()))
                .map_err(|error| {
                    invalid(
                        FieldPath::root("worker_process_descriptor").field("control_endpoint"),
                        format!("backend control endpoint is invalid: {error}"),
                    )
                })?;
        let endpoint =
            RuntimeEndpoint::new(endpoint.host(), i32::from(endpoint.port())).map_err(|error| {
                invalid(
                    FieldPath::root("worker_process_descriptor").field("endpoint"),
                    format!("backend process endpoint is invalid: {error}"),
                )
            })?;
        let descriptor = ContractWorkerProcessDescriptor::try_new(
            process_id,
            endpoint,
            control_endpoint,
            raw.deployment_id.as_str(),
            raw.build_identity.as_str(),
            node_version,
            node_id,
        )
        .map_err(|error| {
            invalid(
                FieldPath::root("worker_process_descriptor"),
                error.to_string(),
            )
        })?;
        if local_version.is_some_and(|local| local != descriptor.node_version()) {
            return Ok(descriptor);
        }
        let path = FieldPath::root("worker_process_descriptor").field("catalog_manifest");
        let Some(manifest) = raw.catalog_manifest.as_ref() else {
            if require_catalog_manifest {
                return Err(missing(
                    path,
                    "a backend with the local node version must advertise a catalog manifest",
                ));
            }
            return Ok(descriptor);
        };
        let mode = decode_catalog_management_mode(manifest.mode, path.clone().field("mode"))?;
        let root = decode_catalog_manifest_root(&manifest.root, path.clone().field("root"))?;
        descriptor
            .with_catalog_manifest(CatalogManifestCommitment::new(mode, root))
            .map_err(|error| invalid(path, error.to_string()))
    }

    pub fn from_contract(descriptor: ContractWorkerProcessDescriptor) -> Self {
        Self {
            raw: novarocks::WorkerProcessDescriptor {
                process_id: Some(WorkerProcessId::from_domain(descriptor.process_id()).raw),
                endpoint: Some(
                    QueryControlEndpoint::new(
                        descriptor.endpoint().host(),
                        descriptor.endpoint().port() as u16,
                    )
                    .expect("contract endpoint retains a valid u16 port")
                    .as_proto()
                    .clone(),
                ),
                control_endpoint: Some(
                    QueryControlEndpoint::new(
                        descriptor.control_endpoint().host(),
                        descriptor.control_endpoint().port() as u16,
                    )
                    .expect("contract control endpoint retains a valid u16 port")
                    .as_proto()
                    .clone(),
                ),
                catalog_manifest: descriptor.catalog_manifest().map(|manifest| {
                    catalog::CatalogManifestCommitment {
                        mode: encode_catalog_management_mode(manifest.mode()),
                        root: manifest.root().as_bytes().to_vec(),
                    }
                }),
                deployment_id: descriptor.deployment_id().to_string(),
                build_identity: descriptor.build_identity().to_string(),
                node_version: Some(descriptor.node_version().as_str().to_owned()),
                node_id: descriptor.node_id().map(|id| id.as_str().to_owned()),
            },
        }
    }

    pub fn to_contract(&self) -> Result<ContractWorkerProcessDescriptor, ProtocolError> {
        Self::decode(&self.raw, None, false)
    }

    pub const fn as_proto(&self) -> &novarocks::WorkerProcessDescriptor {
        &self.raw
    }

    pub fn process_id(&self) -> Result<DomainWorkerProcessId, ProtocolError> {
        required_process_id(
            &self.raw.process_id,
            FieldPath::root("worker_process_descriptor").field("process_id"),
        )
    }

    pub fn endpoint(&self) -> Result<QueryControlEndpoint, ProtocolError> {
        let endpoint = self.raw.endpoint.clone().ok_or_else(|| {
            missing(
                FieldPath::root("worker_process_descriptor").field("endpoint"),
                "backend process endpoint is required",
            )
        })?;
        QueryControlEndpoint::parse(endpoint)
    }

    pub fn control_endpoint(&self) -> Result<QueryControlEndpoint, ProtocolError> {
        let endpoint = self.raw.control_endpoint.clone().ok_or_else(|| {
            missing(
                FieldPath::root("worker_process_descriptor").field("control_endpoint"),
                "backend control endpoint is required",
            )
        })?;
        QueryControlEndpoint::parse(endpoint)
    }

    pub fn deployment_id(&self) -> &str {
        &self.raw.deployment_id
    }

    pub fn build_identity(&self) -> &str {
        &self.raw.build_identity
    }

    pub fn node_version(&self) -> Result<NodeVersion, ProtocolError> {
        required_node_version(
            self.raw.node_version.as_deref(),
            FieldPath::root("worker_process_descriptor").field("node_version"),
        )
    }
}

pub fn decode_catalog_management_mode(
    raw: i32,
    path: FieldPath,
) -> Result<CatalogManagementMode, ProtocolError> {
    match catalog::CatalogManagementMode::try_from(raw) {
        Ok(catalog::CatalogManagementMode::Static) => Ok(CatalogManagementMode::Static),
        Ok(catalog::CatalogManagementMode::DevMemory) => Ok(CatalogManagementMode::DevMemory),
        _ => Err(invalid(
            path,
            "catalog management mode must be STATIC or DEV_MEMORY",
        )),
    }
}

pub fn encode_catalog_management_mode(mode: CatalogManagementMode) -> i32 {
    match mode {
        CatalogManagementMode::Static => catalog::CatalogManagementMode::Static as i32,
        CatalogManagementMode::DevMemory => catalog::CatalogManagementMode::DevMemory as i32,
    }
}

pub fn parse_reported_state(raw: i32) -> Result<WorkerReportedState, ProtocolError> {
    match novarocks::WorkerReportedState::try_from(raw) {
        Ok(novarocks::WorkerReportedState::Running) => Ok(WorkerReportedState::Running),
        Ok(novarocks::WorkerReportedState::Draining) => Ok(WorkerReportedState::Draining),
        Ok(novarocks::WorkerReportedState::Unspecified) | Err(_) => Err(invalid(
            FieldPath::root("worker_reported_state"),
            "backend reported state must be running or draining",
        )),
    }
}

pub(crate) fn decode_catalog_manifest_root(
    raw: &[u8],
    path: FieldPath,
) -> Result<CatalogManifestRoot, ProtocolError> {
    let bytes = raw.try_into().map_err(|_| {
        invalid(
            path,
            format!("catalog manifest root must be exactly {CATALOG_MANIFEST_ROOT_BYTES} bytes"),
        )
    })?;
    Ok(CatalogManifestRoot::from_bytes(bytes))
}

pub(crate) fn required_process_id(
    raw: &Option<novarocks::WorkerProcessId>,
    path: FieldPath,
) -> Result<DomainWorkerProcessId, ProtocolError> {
    let raw = raw
        .as_ref()
        .ok_or_else(|| missing(path.clone(), "backend process id is required"))?;
    domain_process_id(raw)
}

fn required_node_version(raw: Option<&str>, path: FieldPath) -> Result<NodeVersion, ProtocolError> {
    let raw = raw.ok_or_else(|| missing(path.clone(), "node version is required"))?;
    NodeVersion::try_new(raw).map_err(|error| invalid(path, error.to_string()))
}

fn domain_process_id(
    raw: &novarocks::WorkerProcessId,
) -> Result<DomainWorkerProcessId, ProtocolError> {
    decode_worker_process_id(
        raw,
        FieldPath::root("worker_process_id"),
        "backend process id must contain exactly 16 bytes",
    )
}

fn invalid(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::InvalidValue, detail)
}

fn missing(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::MissingField, detail)
}

fn prefix_path(prefix: FieldPath, error: ProtocolError) -> ProtocolError {
    ProtocolError::new(
        prefix.append_segments(error.path().segments().iter().skip(1).cloned()),
        error.kind().clone(),
        error.detail().to_owned(),
    )
}

#[cfg(test)]
mod tests {
    use super::{WorkerProcessDescriptor, WorkerProcessId};
    use crate::lifecycle::QueryControlEndpoint;
    use novarocks_cluster_types::{InstallationNodeId, NodeVersion};
    use novarocks_execution_types::{
        CatalogManagementMode, CatalogManifestCommitment, CatalogManifestRoot,
    };
    use novarocks_proto::{catalog, novarocks};

    fn descriptor() -> WorkerProcessDescriptor {
        WorkerProcessDescriptor::new(
            novarocks_cluster_types::testkit::worker_process_id(),
            QueryControlEndpoint::new("be-0.internal", 9090).expect("endpoint"),
            QueryControlEndpoint::new("be-0.internal", 9091).expect("control endpoint"),
            "warehouse-a",
            "build-identity",
            NodeVersion::try_new("NovaRocks-β07").unwrap(),
            InstallationNodeId::try_new("worker-West_05").unwrap(),
        )
        .expect("descriptor")
    }

    #[test]
    fn process_id_requires_exact_non_nil_uuid_v7() {
        for (value, detail) in [
            (
                vec![1; 15],
                "backend process id must contain exactly 16 bytes",
            ),
            (vec![0; 16], "backend process id must not be nil"),
        ] {
            let error = WorkerProcessId::parse(novarocks::WorkerProcessId {
                value: value.clone(),
            })
            .unwrap_err();
            assert_eq!(error.path().to_string(), "worker_process_id.value");
            assert_eq!(error.detail(), detail);
            let mut raw = descriptor().raw;
            raw.process_id.as_mut().unwrap().value = value;
            raw.endpoint = None;
            assert_eq!(WorkerProcessDescriptor::parse(raw).unwrap_err(), error);
        }
        assert!(
            WorkerProcessId::parse(novarocks::WorkerProcessId {
                value: uuid::Uuid::new_v4().into_bytes().to_vec()
            })
            .is_err()
        );
        assert!(
            WorkerProcessId::parse(
                WorkerProcessId::from_domain(novarocks_cluster_types::testkit::worker_process_id())
                    .as_proto()
                    .clone()
            )
            .is_ok()
        );
    }

    #[test]
    fn the_local_version_compares_exact_manifest_facts() {
        let baseline = descriptor().to_contract().unwrap();
        let version = baseline.node_version();
        let root = CatalogManifestRoot::from_bytes([42; 32]);
        let mut projected = Vec::new();
        for mode in [
            CatalogManagementMode::Static,
            CatalogManagementMode::DevMemory,
        ] {
            let commitment = CatalogManifestCommitment::new(mode, root);
            let contract = baseline.clone().with_catalog_manifest(commitment).unwrap();
            let mut raw = WorkerProcessDescriptor::from_contract(contract.clone()).raw;
            raw.endpoint.as_mut().unwrap().host.make_ascii_uppercase();
            let heartbeat =
                WorkerProcessDescriptor::decode_for_heartbeat(&raw, version, true).unwrap();
            assert_eq!(heartbeat, contract);
            assert_eq!(heartbeat.catalog_manifest(), Some(commitment));
            projected.push(heartbeat);
        }
        assert_ne!(projected[0], projected[1]);
    }

    #[test]
    fn only_the_local_version_interprets_the_manifest_wire_fields() {
        let descriptor = descriptor();
        let matching_version = descriptor.node_version().unwrap();
        let other_version = NodeVersion::try_new("novarocks-β07").unwrap();
        let static_mode = catalog::CatalogManagementMode::Static as i32;
        for (mode, root, invalid_field) in [
            (0, vec![7; 32], "mode"),
            (i32::MAX, vec![7; 32], "mode"),
            (static_mode, vec![], "root"),
            (static_mode, vec![7; 31], "root"),
            (static_mode, vec![7; 33], "root"),
        ] {
            let mut raw = descriptor.as_proto().clone();
            raw.catalog_manifest = Some(catalog::CatalogManifestCommitment { mode, root });
            let error =
                WorkerProcessDescriptor::decode_for_heartbeat(&raw, &matching_version, true)
                    .unwrap_err();
            assert_eq!(error.kind(), &crate::ProtocolErrorKind::InvalidValue);
            assert_eq!(
                error.path().to_string(),
                format!("worker_process_descriptor.catalog_manifest.{invalid_field}")
            );
            let projected =
                WorkerProcessDescriptor::decode_for_heartbeat(&raw, &other_version, true).unwrap();
            assert_eq!(projected, descriptor.to_contract().unwrap());
        }
    }

    #[test]
    fn heartbeat_requires_installation_id_for_the_local_version() {
        let descriptor = descriptor();
        let local = descriptor.node_version().unwrap();
        let foreign = NodeVersion::try_new("not-the-local-release").unwrap();
        let mut message = descriptor.as_proto().clone();

        message.node_id = None;
        let local_error =
            WorkerProcessDescriptor::decode_for_heartbeat(&message, &local, false).unwrap_err();
        assert_eq!(local_error.kind(), &crate::ProtocolErrorKind::MissingField);
        assert_eq!(
            local_error.path().to_string(),
            "worker_process_descriptor.node_id"
        );
        let projected =
            WorkerProcessDescriptor::decode_for_heartbeat(&message, &foreign, true).unwrap();
        assert!(projected.node_id().is_none());
        assert_eq!(projected.node_version(), &local);

        for invalid in ["", "_bad_start", "has a space", "no/delimiter", "工人"] {
            message.node_id = Some(invalid.to_owned());
            for version in [&local, &foreign] {
                let error = WorkerProcessDescriptor::decode_for_heartbeat(&message, version, false)
                    .unwrap_err();
                assert_eq!(error.kind(), &crate::ProtocolErrorKind::InvalidValue);
                assert_eq!(
                    error.path().to_string(),
                    "worker_process_descriptor.node_id"
                );
            }
        }
    }

    #[test]
    fn heartbeat_keeps_the_case_and_full_length_of_an_installation_id() {
        let wrapper = descriptor();
        let mut message = wrapper.as_proto().clone();
        let installation = "Worker-West_".repeat(30);
        assert!(installation.len() > 256);
        message.node_id = Some(installation.clone());
        let descriptor = WorkerProcessDescriptor::decode_for_heartbeat(
            &message,
            &wrapper.node_version().unwrap(),
            false,
        )
        .unwrap();
        assert_eq!(descriptor.node_id().unwrap().as_str(), installation);
        assert_eq!(
            WorkerProcessDescriptor::from_contract(descriptor)
                .as_proto()
                .node_id
                .as_deref(),
            Some(installation.as_str())
        );
    }

    #[test]
    fn descriptor_requires_a_nonempty_node_version() {
        for (version, kind) in [
            (None, crate::ProtocolErrorKind::MissingField),
            (Some(String::new()), crate::ProtocolErrorKind::InvalidValue),
        ] {
            let mut raw = descriptor().as_proto().clone();
            raw.node_version = version;
            let error = WorkerProcessDescriptor::parse(raw).unwrap_err();
            assert_eq!(error.kind(), &kind);
            assert_eq!(
                error.path().to_string(),
                "worker_process_descriptor.node_version"
            );
        }

        assert_eq!(
            descriptor().node_version().unwrap().as_str(),
            "NovaRocks-β07"
        );
    }

    #[test]
    fn descriptor_requires_valid_independent_control_even_without_root_support() {
        let original = descriptor();
        let mut missing = original.as_proto().clone();
        missing.control_endpoint = None;
        let error = WorkerProcessDescriptor::parse(missing).unwrap_err();
        assert_eq!(error.kind().clone(), crate::ProtocolErrorKind::MissingField);
        assert_eq!(
            error.path().to_string(),
            "worker_process_descriptor.control_endpoint"
        );
        for (endpoint, expected_kind) in [
            (
                novarocks::QueryControlEndpoint {
                    host: "be-0.internal".into(),
                    port: 0,
                },
                crate::ProtocolErrorKind::InvalidValue,
            ),
            (
                novarocks::QueryControlEndpoint {
                    host: "be-0.internal".into(),
                    port: 65536,
                },
                crate::ProtocolErrorKind::OutOfRange,
            ),
            (
                novarocks::QueryControlEndpoint {
                    host: String::new(),
                    port: 9091,
                },
                crate::ProtocolErrorKind::InvalidValue,
            ),
        ] {
            let mut malformed = original.as_proto().clone();
            malformed.control_endpoint = Some(endpoint);
            let error = WorkerProcessDescriptor::parse(malformed).unwrap_err();
            assert_eq!(error.kind().clone(), expected_kind);
            assert!(
                error
                    .path()
                    .to_string()
                    .starts_with("worker_process_descriptor.control_endpoint")
            );
        }
        let mut shared_endpoint = original.as_proto().clone();
        shared_endpoint.control_endpoint = shared_endpoint.endpoint.clone();
        assert!(WorkerProcessDescriptor::parse(shared_endpoint).is_err());
    }

    #[test]
    fn control_endpoint_roundtrip_and_change_are_exact_membership_facts() {
        let original = descriptor();
        let contract = original.to_contract().unwrap();
        assert_eq!(contract.control_endpoint().port(), 9091);
        assert_eq!(
            WorkerProcessDescriptor::from_contract(contract.clone()),
            original
        );
        let mut raw = original.as_proto().clone();
        raw.control_endpoint = Some(
            QueryControlEndpoint::new("be-0.internal", 9092)
                .unwrap()
                .as_proto()
                .clone(),
        );
        let changed = WorkerProcessDescriptor::parse(raw).unwrap();
        let changed_contract = changed.to_contract().unwrap();
        assert_eq!(contract.process_id(), changed_contract.process_id());
        assert_eq!(contract.endpoint(), changed_contract.endpoint());
        assert_ne!(contract, changed_contract);
        assert_ne!(original, changed);
    }
}
