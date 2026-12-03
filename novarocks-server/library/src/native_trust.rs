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

//! Server-owned construction of immutable Native trust startup facts.

pub(crate) mod address;

use std::{collections::BTreeMap, fs, io, sync::Arc};

use anyhow::{Context, Result, bail};
use novarocks_native_trust::{
    AutomaticTlsMaterial, DeploymentId, NativeCallerSubject, NativeTlsMaterial,
    NativeTransportMode, NativeTrust, PemTransportMaterial, ValidatedSharedSecret,
};
use novarocks_types::{ClusterRole, NativeEndpoint};

use crate::app_config::{NativeTrustConfig, NovaRocksConfig};
use crate::deployment_config::{Diagnostic, DiagnosticKind};
#[cfg(test)]
use crate::network;

pub(crate) const PEM_CERTIFICATE_CHAIN: &str = "novarocks.native.tls.certificate-chain-path";
pub(crate) const PEM_PRIVATE_KEY: &str = "novarocks.native.tls.private-key-path";
pub(crate) const PEM_TRUST_ROOTS: &str = "novarocks.native.tls.trust-roots-path";

pub(crate) type PemSources = BTreeMap<&'static str, Diagnostic>;

const MAX_PEM_FILE_BYTES: u64 = 1024 * 1024;

#[derive(Clone)]
pub enum NativeTrustTransport {
    Plaintext,
    Automatic(AutomaticTlsMaterial),
    Pem(NativeTlsMaterial),
}

impl NativeTrustTransport {
    pub fn mode(&self) -> NativeTransportMode {
        match self {
            Self::Plaintext => NativeTransportMode::Disabled,
            Self::Automatic(_) => NativeTransportMode::Automatic,
            Self::Pem(_) => NativeTransportMode::Pem,
        }
    }
}

#[derive(Clone)]
pub struct NativeTrustSnapshot {
    advertised_endpoint: NativeEndpoint,
    control_advertised_endpoint: Option<NativeEndpoint>,
    trust: Arc<NativeTrust>,
    transport: NativeTrustTransport,
}

impl NativeTrustSnapshot {
    pub fn advertised_endpoint(&self) -> &NativeEndpoint {
        &self.advertised_endpoint
    }

    pub fn control_advertised_endpoint(&self) -> Option<&NativeEndpoint> {
        self.control_advertised_endpoint.as_ref()
    }

    pub fn trust(&self) -> &Arc<NativeTrust> {
        &self.trust
    }

    pub fn transport(&self) -> &NativeTrustTransport {
        &self.transport
    }
}

#[cfg(test)]
fn build_role_native_trust_snapshot(
    role: ClusterRole,
    config: &NovaRocksConfig,
) -> Result<NativeTrustSnapshot> {
    config
        .server
        .validate_for_role(role)
        .map_err(anyhow::Error::msg)?;
    if config.cluster.advertise_control_port == Some(0) {
        bail!("[cluster].advertise_control_port must be nonzero");
    }
    let source = config
        .native_trust
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing required [native_trust] configuration"))?;
    let advertised_endpoint = network::standalone_native_advertise_endpoint(
        &config.server.host,
        &config.server.priority_networks,
        &config.cluster.advertise_host,
        config.cluster.advertise_port,
        config.server.grpc_port,
    )
    .map_err(anyhow::Error::msg)
    .context("resolve native advertised endpoint")?;
    let control_advertised_endpoint = match role {
        ClusterRole::Fe => None,
        ClusterRole::Be => {
            let control_port = config.server.control_grpc_port.ok_or_else(|| {
                anyhow::anyhow!("role=be requires explicit [server].control_grpc_port")
            })?;
            let endpoint = network::standalone_native_control_advertise_endpoint(
                &config.server.host,
                &config.server.priority_networks,
                &config.cluster.advertise_host,
                config.cluster.advertise_control_port,
                control_port,
            )
            .map_err(anyhow::Error::msg)
            .context("resolve native Control advertised endpoint")?;
            Some(endpoint)
        }
    };
    build_directory_native_trust_snapshot(
        role,
        source,
        &advertised_endpoint,
        control_advertised_endpoint.as_ref(),
        &PemSources::new(),
    )
}

/// Construct trust from this role's already selected and validated endpoints.
/// The directory reader supplies the frozen Native domain in `source`.
pub(crate) fn build_directory_native_trust_snapshot(
    role: ClusterRole,
    source: &NativeTrustConfig,
    advertised_endpoint: &NativeEndpoint,
    control_advertised_endpoint: Option<&NativeEndpoint>,
    pem_sources: &PemSources,
) -> Result<NativeTrustSnapshot> {
    match (role, control_advertised_endpoint) {
        (ClusterRole::Fe, Some(_)) => bail!("role=fe must not advertise a Native Control endpoint"),
        (ClusterRole::Be, None) => bail!("role=be must advertise a Native Control endpoint"),
        (ClusterRole::Fe, None) => {}
        (ClusterRole::Be, Some(control)) => {
            // Both listeners share TLS material. A peer verifies the same
            // reference host independently of the listener's port.
            if control.reference_host() != advertised_endpoint.reference_host() {
                bail!("native Data and Control reference hosts must match for shared TLS material");
            }
            if control == advertised_endpoint {
                bail!("native Data and Control advertised endpoints must differ");
            }
        }
    }
    let deployment_id = DeploymentId::parse(source.deployment_id.clone())
        .map_err(anyhow::Error::msg)
        .context("validate native trust deployment id")?;
    let shared_secret = ValidatedSharedSecret::new(source.shared_secret.clone())
        .map_err(anyhow::Error::msg)
        .context("internal-communication.shared-secret must contain at least 32 UTF-8 bytes")?;
    let role_name = match role {
        ClusterRole::Fe => "fe",
        ClusterRole::Be => "be",
    };
    let subject = NativeCallerSubject::parse(role_name)
        .map_err(anyhow::Error::msg)
        .context("construct native caller subject")?;
    let trust = Arc::new(NativeTrust::new(
        deployment_id,
        shared_secret,
        subject,
        source.transport.mode,
    ));
    let transport =
        transport_from_source(source, trust.as_ref(), advertised_endpoint, pem_sources)?;
    Ok(NativeTrustSnapshot {
        advertised_endpoint: advertised_endpoint.clone(),
        control_advertised_endpoint: control_advertised_endpoint.cloned(),
        trust,
        transport,
    })
}

pub fn ensure_all_in_one_trust_homogeneous(
    fe: &NovaRocksConfig,
    be: &NovaRocksConfig,
) -> Result<()> {
    let fe = fe
        .native_trust
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("FE missing [native_trust]"))?;
    let be = be
        .native_trust
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("BE missing [native_trust]"))?;
    if fe.deployment_id != be.deployment_id
        || fe.shared_secret != be.shared_secret
        || fe.transport.mode != be.transport.mode
    {
        bail!(
            "all-in-one native trust configuration mismatch: deployment identity, shared secret, and transport mode must match"
        );
    }
    Ok(())
}

fn transport_from_source(
    source: &NativeTrustConfig,
    trust: &NativeTrust,
    endpoint: &NativeEndpoint,
    pem_sources: &PemSources,
) -> Result<NativeTrustTransport> {
    match source.transport.mode {
        NativeTransportMode::Disabled => Ok(NativeTrustTransport::Plaintext),
        NativeTransportMode::Automatic => {
            AutomaticTlsMaterial::for_endpoint(trust.clone(), endpoint.clone())
                .map(NativeTrustTransport::Automatic)
                .map_err(anyhow::Error::msg)
                .context("construct automatic native TLS material")
        }
        NativeTransportMode::Pem => {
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
                .map(NativeTrustTransport::Pem)
                .map_err(anyhow::Error::msg)
                .context("parse native TLS PEM material")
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
            anyhow::anyhow!("Cannot read Native TLS setting {key}: {error}")
        }
    };
    let metadata = fs::metadata(path).map_err(project)?;
    if metadata.len() > MAX_PEM_FILE_BYTES {
        if let Some(source) = sources.get(key) {
            let mut diagnostic = source.clone();
            diagnostic.kind = DiagnosticKind::InvalidValue;
            diagnostic.basis =
                Some("Native TLS material exceeds the existing 1 MiB PEM input limit");
            return Err(diagnostic.into());
        }
        bail!("Native TLS setting {key} exceeds the PEM input limit");
    }
    fs::read(path).map_err(project)
}

#[cfg(test)]
mod tests {
    use super::{NativeTrustTransport, build_role_native_trust_snapshot};
    use crate::app_config::NovaRocksConfig;
    use novarocks_types::ClusterRole;

    fn be_config(mode: &str) -> NovaRocksConfig {
        toml::from_str(&format!(
            "[native_trust]\ndeployment_id = \"test-deployment\"\nshared_secret = \"0123456789abcdef0123456789abcdef\"\n[native_trust.transport]\nmode = \"{mode}\"\n[server]\ngrpc_port = 19081\ncontrol_grpc_port = 19082\nhttp_port = 18041\n[cluster]\nrole = \"be\"\nfrontend_endpoint = \"127.0.0.1:19080\"\nadvertise_host = \"BE.Example.Internal\"\nadvertise_port = 29081\nadvertise_control_port = 29082\n"
        ))
        .expect("parse BE trust configuration")
    }

    #[test]
    fn be_snapshot_keeps_independent_nat_endpoints_and_exact_tls_reference_host() {
        for mode in ["disabled", "automatic"] {
            let config = be_config(mode);
            let snapshot = build_role_native_trust_snapshot(ClusterRole::Be, &config)
                .expect("build BE trust snapshot");
            let control = snapshot
                .control_advertised_endpoint()
                .expect("Control endpoint");
            assert_eq!(
                snapshot.advertised_endpoint().as_host_port(),
                "be.example.internal:29081"
            );
            assert_eq!(control.as_host_port(), "be.example.internal:29082");
            assert_eq!(
                control.reference_host(),
                snapshot.advertised_endpoint().reference_host()
            );
            if let NativeTrustTransport::Automatic(material) = snapshot.transport() {
                assert_eq!(
                    material.local_endpoint().reference_host(),
                    control.reference_host()
                );
            }
        }
    }

    #[test]
    fn be_snapshot_requires_control_and_rejects_colliding_advertised_ports() {
        let mut config = be_config("disabled");
        config.server.control_grpc_port = None;
        assert!(build_role_native_trust_snapshot(ClusterRole::Be, &config).is_err());
        config.server.control_grpc_port = Some(19082);
        config.cluster.advertise_control_port = Some(29081);
        assert!(build_role_native_trust_snapshot(ClusterRole::Be, &config).is_err());
        config.cluster.advertise_control_port = None;
        let snapshot = build_role_native_trust_snapshot(ClusterRole::Be, &config).unwrap();
        assert_eq!(
            snapshot.control_advertised_endpoint().unwrap().port(),
            19082
        );
    }

    #[test]
    fn fe_snapshot_has_no_control_endpoint() {
        let mut config = be_config("disabled");
        config.cluster.role = ClusterRole::Fe;
        config.cluster.frontend_endpoint = None;
        config.cluster.advertise_control_port = None;
        config.server.control_grpc_port = None;
        let snapshot = build_role_native_trust_snapshot(ClusterRole::Fe, &config).unwrap();
        assert!(snapshot.control_advertised_endpoint().is_none());
    }

    #[test]
    fn directory_snapshot_keeps_a_long_dns_reference_and_role_subject() {
        use super::{DeploymentId, build_directory_native_trust_snapshot};
        use novarocks_types::NativeEndpoint;

        let mut config = be_config("automatic").native_trust.unwrap();
        let domain = DeploymentId::from_node_environment(&"x".repeat(257)).unwrap();
        config.deployment_id = domain.to_string();
        let host = [
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61),
        ]
        .join(".");
        let data = NativeEndpoint::from_host_port(&host, 19081).unwrap();
        let control = NativeEndpoint::from_host_port(&host, 19082).unwrap();
        let snapshot = build_directory_native_trust_snapshot(
            ClusterRole::Be,
            &config,
            &data,
            Some(&control),
            &Default::default(),
        )
        .unwrap();

        assert_eq!(host.len(), 253);
        assert_eq!(snapshot.advertised_endpoint().host(), host);
        assert_eq!(snapshot.trust().local_subject().as_str(), "be");
        assert_eq!(snapshot.trust().deployment_id(), &domain);
    }
}
