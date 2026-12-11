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

//! Server-owned construction of immutable RPC trust startup facts.

pub(crate) mod address;

use std::{collections::BTreeMap, fs, io, sync::Arc};

use anyhow::{Context, Result, bail};
use novarocks_cluster_types::{ClusterRole, RpcEndpoint};
use novarocks_rpc_trust::{
    AutomaticTlsMaterial, DeploymentId, PemClientTlsMaterial, PemTransportMaterial,
    RpcCallerSubject, RpcClientTransport, RpcTlsMaterial, RpcTransportMode, RpcTrust,
    ValidatedSharedSecret,
};

use crate::app_config::{NovaRocksConfig, RpcTrustConfig};
use crate::deployment_config::{Diagnostic, DiagnosticKind};

pub(crate) const PEM_CERTIFICATE_CHAIN: &str =
    "novarocks.internal-communication.tls.certificate-chain-path";
pub(crate) const PEM_PRIVATE_KEY: &str = "novarocks.internal-communication.tls.private-key-path";
pub(crate) const PEM_TRUST_ROOTS: &str = "novarocks.internal-communication.tls.trust-roots-path";

pub(crate) type PemSources = BTreeMap<&'static str, Diagnostic>;

const MAX_PEM_FILE_BYTES: u64 = 1024 * 1024;

#[derive(Clone)]
pub enum RpcTrustTransport {
    Plaintext,
    Automatic(AutomaticTlsMaterial),
    Pem(RpcTlsMaterial),
}

#[derive(Clone)]
pub struct RpcTrustSnapshot {
    trust: Arc<RpcTrust>,
    role: RoleTransport,
}

#[derive(Clone)]
enum RoleTransport {
    Coordinator(RpcClientTransport),
    Worker(WorkerRpcTrust),
}

#[derive(Clone)]
pub struct WorkerRpcTrust {
    advertised_endpoint: RpcEndpoint,
    control_advertised_endpoint: RpcEndpoint,
    transport: RpcTrustTransport,
}

impl WorkerRpcTrust {
    pub fn advertised_endpoint(&self) -> &RpcEndpoint {
        &self.advertised_endpoint
    }

    pub fn control_advertised_endpoint(&self) -> &RpcEndpoint {
        &self.control_advertised_endpoint
    }

    pub fn transport(&self) -> &RpcTrustTransport {
        &self.transport
    }
}

impl RpcTrustSnapshot {
    pub fn trust(&self) -> &Arc<RpcTrust> {
        &self.trust
    }

    pub fn worker(&self) -> Option<&WorkerRpcTrust> {
        match &self.role {
            RoleTransport::Coordinator(_) => None,
            RoleTransport::Worker(transport) => Some(transport),
        }
    }

    pub fn client_transport(&self) -> Option<&RpcClientTransport> {
        match &self.role {
            RoleTransport::Coordinator(transport) => Some(transport),
            RoleTransport::Worker(_) => None,
        }
    }
}

/// Construct trust from this role's already selected and validated endpoints.
/// The directory reader supplies the frozen deployment domain in `source`.
pub(crate) fn build_directory_rpc_trust_snapshot(
    role: ClusterRole,
    source: &RpcTrustConfig,
    worker_endpoints: Option<(RpcEndpoint, RpcEndpoint)>,
    pem_sources: &PemSources,
) -> Result<RpcTrustSnapshot> {
    let deployment_id = DeploymentId::parse(source.deployment_id.clone())
        .map_err(anyhow::Error::msg)
        .context("validate RPC trust deployment id")?;
    let shared_secret = ValidatedSharedSecret::new(source.shared_secret.clone())
        .map_err(anyhow::Error::msg)
        .context("internal-communication.shared-secret must contain at least 32 UTF-8 bytes")?;
    let role_name = match role {
        ClusterRole::Coordinator => "coordinator",
        ClusterRole::Worker => "worker",
    };
    let subject = RpcCallerSubject::parse(role_name)
        .map_err(anyhow::Error::msg)
        .context("construct caller subject")?;
    let trust = Arc::new(RpcTrust::new(
        deployment_id,
        shared_secret,
        subject,
        source.transport.mode,
    ));
    let role = match (role, worker_endpoints) {
        (ClusterRole::Coordinator, Some(_)) => bail!("The coordinator has no RPC listener"),
        (ClusterRole::Worker, None) => bail!("The worker requires Data and Control RPC endpoints"),
        (ClusterRole::Coordinator, None) => {
            RoleTransport::Coordinator(client_transport_from_source(source, &trust, pem_sources)?)
        }
        (ClusterRole::Worker, Some((data, control))) => {
            // Both listeners share TLS material. A peer verifies the same
            // reference host independently of the listener's port.
            if control.reference_host() != data.reference_host() {
                bail!("RPC data and control reference hosts must match for shared TLS material");
            }
            if control == data {
                bail!("RPC data and control advertised endpoints must differ");
            }
            RoleTransport::Worker(WorkerRpcTrust {
                transport: worker_transport_from_source(source, &trust, &data, pem_sources)?,
                advertised_endpoint: data,
                control_advertised_endpoint: control,
            })
        }
    };
    Ok(RpcTrustSnapshot { trust, role })
}

pub fn ensure_all_in_one_trust_homogeneous(
    fe: &NovaRocksConfig,
    be: &NovaRocksConfig,
) -> Result<()> {
    let fe = fe
        .native_trust
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("Coordinator missing [native_trust]"))?;
    let be = be
        .native_trust
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("Worker missing [native_trust]"))?;
    if fe.deployment_id != be.deployment_id
        || fe.shared_secret != be.shared_secret
        || fe.transport.mode != be.transport.mode
    {
        bail!(
            "all-in-one RPC trust configuration mismatch: deployment identity, shared secret, and transport mode must match"
        );
    }
    Ok(())
}

fn worker_transport_from_source(
    source: &RpcTrustConfig,
    trust: &RpcTrust,
    endpoint: &RpcEndpoint,
    pem_sources: &PemSources,
) -> Result<RpcTrustTransport> {
    match source.transport.mode {
        RpcTransportMode::Disabled => Ok(RpcTrustTransport::Plaintext),
        RpcTransportMode::Automatic => {
            AutomaticTlsMaterial::for_endpoint(trust.clone(), endpoint.clone())
                .map(RpcTrustTransport::Automatic)
                .map_err(anyhow::Error::msg)
                .context("construct automatic RPC TLS material")
        }
        RpcTransportMode::Pem => {
            let certificate_chain = read_pem(
                source.transport.certificate_chain_path.as_deref(),
                PEM_CERTIFICATE_CHAIN,
                pem_sources,
            )?;
            let private_key = read_pem(
                source.transport.private_key_path.as_deref(),
                PEM_PRIVATE_KEY,
                pem_sources,
            )?;
            let trust_roots = read_pem(
                source.transport.trust_roots_path.as_deref(),
                PEM_TRUST_ROOTS,
                pem_sources,
            )?;
            PemTransportMaterial::new(certificate_chain, private_key, trust_roots)
                .and_then(|material| material.tls_material())
                .map(RpcTrustTransport::Pem)
                .map_err(anyhow::Error::msg)
                .context("parse RPC TLS PEM material")
        }
    }
}

fn client_transport_from_source(
    source: &RpcTrustConfig,
    trust: &RpcTrust,
    pem_sources: &PemSources,
) -> Result<RpcClientTransport> {
    match source.transport.mode {
        RpcTransportMode::Disabled => Ok(RpcClientTransport::Plaintext),
        RpcTransportMode::Automatic => Ok(RpcClientTransport::Automatic(trust.clone())),
        RpcTransportMode::Pem => {
            let trust_roots = read_pem(
                source.transport.trust_roots_path.as_deref(),
                PEM_TRUST_ROOTS,
                pem_sources,
            )?;
            PemClientTlsMaterial::from_pem(&trust_roots)
                .map(RpcClientTransport::Pem)
                .map_err(anyhow::Error::msg)
                .context("parse coordinator RPC TLS trust roots")
        }
    }
}

fn read_pem(path: Option<&std::path::Path>, key: &str, sources: &PemSources) -> Result<Vec<u8>> {
    let path = path.ok_or_else(|| anyhow::anyhow!("missing required setting {key}"))?;
    let project = |error: io::Error| -> anyhow::Error {
        if let Some(source) = sources.get(key) {
            let mut diagnostic = source.clone();
            diagnostic.kind = DiagnosticKind::UnreadableFile(error.kind());
            diagnostic.into()
        } else {
            anyhow::anyhow!("Cannot read RPC TLS setting {key}: {error}")
        }
    };
    let metadata = fs::metadata(path).map_err(project)?;
    if metadata.len() > MAX_PEM_FILE_BYTES {
        if let Some(source) = sources.get(key) {
            let mut diagnostic = source.clone();
            diagnostic.kind = DiagnosticKind::InvalidValue;
            diagnostic.basis = Some("RPC TLS material exceeds the existing 1 MiB PEM input limit");
            return Err(diagnostic.into());
        }
        bail!("RPC TLS setting {key} exceeds the PEM input limit");
    }
    fs::read(path).map_err(project)
}

#[cfg(test)]
mod tests {
    use super::{DeploymentId, RpcTrustTransport, build_directory_rpc_trust_snapshot};
    use crate::app_config::{RpcTrustConfig, RpcTrustTransportConfig};
    use novarocks_cluster_types::{ClusterRole, RpcEndpoint};
    use novarocks_rpc_trust::RpcTransportMode;

    fn trust_config(mode: RpcTransportMode) -> RpcTrustConfig {
        RpcTrustConfig {
            deployment_id: "test-deployment".to_owned(),
            shared_secret: novarocks_secret::SecretValue::new(
                "0123456789abcdef0123456789abcdef".to_owned(),
            ),
            transport: RpcTrustTransportConfig {
                mode,
                certificate_chain_path: None,
                private_key_path: None,
                trust_roots_path: None,
            },
        }
    }

    #[test]
    fn worker_snapshot_keeps_exact_reference_host_and_separate_ports() {
        let mut config = trust_config(RpcTransportMode::Automatic);
        let domain = DeploymentId::from_node_environment(&"x".repeat(257)).unwrap();
        config.deployment_id = domain.to_string();
        let host = [
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61),
        ]
        .join(".");
        let data = RpcEndpoint::from_host_port(&host, 19081).unwrap();
        let control = RpcEndpoint::from_host_port(&host, 19082).unwrap();
        let snapshot = build_directory_rpc_trust_snapshot(
            ClusterRole::Worker,
            &config,
            Some((data.clone(), control.clone())),
            &Default::default(),
        )
        .unwrap();

        let worker = snapshot.worker().unwrap();
        assert_eq!(host.len(), 253);
        assert_eq!(worker.advertised_endpoint(), &data);
        assert_eq!(worker.control_advertised_endpoint(), &control);
        let RpcTrustTransport::Automatic(material) = worker.transport() else {
            panic!("selected automatic worker transport");
        };
        assert_eq!(
            material.local_endpoint().reference_host(),
            control.reference_host()
        );
        assert_eq!(snapshot.trust().local_subject().as_str(), "worker");
        assert_eq!(snapshot.trust().deployment_id(), &domain);
    }
}
