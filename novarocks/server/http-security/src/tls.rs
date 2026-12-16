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

//! Primary HTTP/1.1 TLS. RPC retains its own protocols and channel rules.

use crate::files::FileTasks;
use novarocks_cluster_types::ReferenceHost;
use novarocks_rpc_trust::{AutomaticTlsMaterial, DeploymentId, ValidatedSharedSecret};
use rustls::{
    ServerConfig,
    crypto::ring::default_provider,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
    version::{TLS12, TLS13},
};
use std::{
    fmt,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use webpki::EndEntityCert;

pub const PEM_REQUIREMENTS: &str = "Expected a PEM certificate chain and matching unencrypted PKCS#1 or PKCS#8 private key; convert PKCS#12 or JKS to PEM before startup";

#[derive(Clone)]
pub struct HttpTls {
    automatic: Option<Arc<CertifiedKey>>,
    public_pem: Option<PathBuf>,
    refresh: Duration,
    active: Arc<RwLock<Arc<ServerConfig>>>,
}

impl fmt::Debug for HttpTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HttpTls(REDACTED)")
    }
}

impl HttpTls {
    pub fn prepare(
        node: Option<(&DeploymentId, &ValidatedSharedSecret, &ReferenceHost)>,
        public_pem: Option<PathBuf>,
        refresh: Duration,
    ) -> Result<Self, &'static str> {
        let automatic = node
            .map(|(domain, secret, host)| {
                AutomaticTlsMaterial::http_certificate(domain, secret, host)
                    .map(Arc::new)
                    .map_err(|_| "Cannot issue the automatic HTTP certificate for the node address")
            })
            .transpose()?;
        let active = server_config(automatic.clone(), public_pem.as_deref())?;
        Ok(Self {
            automatic,
            public_pem,
            refresh,
            active: Arc::new(RwLock::new(active)),
        })
    }

    /// As in RPC, all nodes in one deployment derive the same issuer and
    /// verification key. Each node still presents its own exact SANs.
    pub fn automatic_root(&self) -> Option<&[u8]> {
        self.automatic.as_ref().map(|key| key.cert[0].as_ref())
    }

    pub fn server_config(&self) -> Arc<ServerConfig> {
        self.active.read().expect("HTTP TLS context lock").clone()
    }

    /// Run once per role. File work belongs to the role, never to a handshake.
    pub async fn refresh_until_stopped(&self, stop: CancellationToken, files: Arc<FileTasks>) {
        let Some(path) = &self.public_pem else { return };
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = tokio::time::sleep(self.refresh) => {}
            }
            let automatic = self.automatic.clone();
            let source = path.clone();
            match files
                .run(move || server_config(automatic, Some(&source)))
                .await
            {
                Ok(Ok(candidate)) => {
                    *self.active.write().expect("HTTP TLS context lock") = candidate
                }
                Ok(Err(reason)) => tracing::warn!(
                    reason,
                    "HTTPS certificate refresh rejected; keeping the last valid certificate"
                ),
                Err(_) => return,
            }
        }
    }
}

fn read_pem(path: &Path) -> Result<Arc<CertifiedKey>, &'static str> {
    let bytes = std::fs::read(path).map_err(|_| "Cannot read HTTPS PEM file")?;
    let chain = CertificateDer::pem_slice_iter(&bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| PEM_REQUIREMENTS)?;
    let mut keys = PrivateKeyDer::pem_slice_iter(&bytes);
    let key = match keys.next() {
        Some(Ok(key @ (PrivateKeyDer::Pkcs1(_) | PrivateKeyDer::Pkcs8(_))))
            if keys.next().is_none() =>
        {
            key
        }
        _ => return Err(PEM_REQUIREMENTS),
    };
    let leaf = EndEntityCert::try_from(chain.first().ok_or(PEM_REQUIREMENTS)?)
        .map_err(|_| PEM_REQUIREMENTS)?;
    // The last provided issuer may be an intermediate. Validate the
    // supplied chain and server usage here. Clients make their own trust
    // decision, including for a leaf issued directly by an external root.
    let (issuer, intermediates) = match chain.as_slice() {
        [_, intermediates @ .., issuer] => (Some(issuer), intermediates),
        [single] if leaf.issuer() == leaf.subject() => (Some(single), &[][..]),
        _ => (None, &[][..]),
    };
    let anchor = issuer
        .map(webpki::anchor_from_trusted_cert)
        .transpose()
        .map_err(|_| PEM_REQUIREMENTS)?;
    match leaf.verify_for_usage(
        default_provider().signature_verification_algorithms.all,
        anchor.as_slice(),
        intermediates,
        UnixTime::now(),
        webpki::KeyUsage::server_auth(),
        None,
        None,
    ) {
        Ok(path) if path.intermediate_certificates().count() == intermediates.len() => {}
        // No issuer was supplied. webpki still checks leaf validity and EKU.
        Err(webpki::Error::UnknownIssuer) if issuer.is_none() => {}
        _ => return Err("Invalid HTTPS PEM certificate chain"),
    }
    let certified =
        CertifiedKey::from_der(chain, key, &default_provider()).map_err(|_| PEM_REQUIREMENTS)?;
    certified.keys_match().map_err(|_| PEM_REQUIREMENTS)?;
    Ok(Arc::new(certified))
}

fn server_config(
    automatic: Option<Arc<CertifiedKey>>,
    pem: Option<&Path>,
) -> Result<Arc<ServerConfig>, &'static str> {
    let resolver = match (automatic, pem.map(read_pem).transpose()?) {
        (None, None) => return Err(PEM_REQUIREMENTS),
        (Some(key), None) | (None, Some(key)) => Certificates::Single(key),
        (Some(node), Some(public)) => {
            let node_cert = EndEntityCert::try_from(&node.cert[0]).map_err(|_| PEM_REQUIREMENTS)?;
            let public_cert =
                EndEntityCert::try_from(&public.cert[0]).map_err(|_| PEM_REQUIREMENTS)?;
            if public_cert.valid_dns_names().next().is_none() {
                return Err("A dual-certificate HTTPS listener requires a public DNS name");
            }
            for name in node_cert.valid_dns_names() {
                let dns = ServerName::try_from(name).map_err(|_| PEM_REQUIREMENTS)?;
                let ip = novarocks_rpc_trust::decode_ip_hostname(name).map(ServerName::from);
                if std::iter::once(dns)
                    .chain(ip)
                    .any(|name| public_cert.verify_is_valid_for_subject_name(&name).is_ok())
                {
                    return Err("Public HTTPS certificate overlaps the automatic node identity");
                }
            }
            Certificates::Dual { node, public }
        }
    };
    let mut server = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(&[&TLS13, &TLS12])
        .map_err(|_| "Cannot enable TLS 1.2 and 1.3")?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(resolver));
    server.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(server))
}

#[derive(Debug)]
enum Certificates {
    Single(Arc<CertifiedKey>),
    Dual {
        node: Arc<CertifiedKey>,
        public: Arc<CertifiedKey>,
    },
}

impl ResolvesServerCert for Certificates {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        match self {
            Self::Single(key) => Some(key.clone()),
            Self::Dual { node, public } => {
                let Some(name) = hello.server_name() else {
                    return Some(node.clone());
                };
                let dns = ServerName::try_from(name).ok()?;
                [node, public]
                    .into_iter()
                    .find(|key| {
                        EndEntityCert::try_from(&key.cert[0])
                            .is_ok_and(|leaf| leaf.verify_is_valid_for_subject_name(&dns).is_ok())
                    })
                    .cloned()
            }
        }
    }
}
