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

use std::{fs, path::Path, sync::Arc, time::Duration};

use novarocks_cluster_types::{ReferenceHost, encode_ip_as_hostname};
use novarocks_http_security::{files::FileTasks, tls::HttpTls};
use novarocks_rpc_trust::{AutomaticTlsMaterial, DeploymentId, ValidatedSharedSecret};
use novarocks_secret::SecretValue;
use rustls::{
    ClientConfig, RootCertStore, ServerConfig, SupportedProtocolVersion,
    crypto::ring::default_provider,
    pki_types::{CertificateDer, ServerName},
    version::{TLS12, TLS13},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;

const SECRET: &str = "0123456789abcdef0123456789abcdef";

fn node(
    domain: &str,
    secret: &str,
    name: &str,
    pem: Option<&Path>,
) -> Result<HttpTls, &'static str> {
    HttpTls::prepare(
        Some(
            AutomaticTlsMaterial::http_certificate(
                &DeploymentId::from_node_environment(domain).unwrap(),
                &ValidatedSharedSecret::new(SecretValue::new(secret.to_owned())).unwrap(),
                &ReferenceHost::parse(name).unwrap(),
            )
            .unwrap(),
        ),
        pem.map(Path::to_owned),
        Duration::from_secs(60),
    )
}

fn issue(path: &Path, name: &str) -> Vec<u8> {
    let pair = rcgen::generate_simple_self_signed(vec![name.to_owned()]).unwrap();
    fs::write(path, pair.cert.pem() + &pair.key_pair.serialize_pem()).unwrap();
    pair.cert.der().to_vec()
}

async fn accepts(
    server: Arc<ServerConfig>,
    provisioned: &[u8],
    name: &str,
    version: &'static SupportedProtocolVersion,
) -> bool {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(provisioned.to_vec()))
        .unwrap();
    let mut client = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(&[version])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.alpn_protocols = vec![b"http/1.1".to_vec()];
    let (left, right) = tokio::io::duplex(32 * 1024);
    let connect = TlsConnector::from(Arc::new(client));
    let accept = TlsAcceptor::from(server);
    let (client, server) = tokio::join!(
        connect.connect(ServerName::try_from(name.to_owned()).unwrap(), left),
        accept.accept(right),
    );
    server.is_ok()
        && client.is_ok_and(|stream| stream.get_ref().1.alpn_protocol() == Some(b"http/1.1"))
}

#[tokio::test]
async fn worker_derives_trust_before_connecting_to_ip_or_encoded_name() {
    let worker = node("alpha", SECRET, "worker.local", None).unwrap();
    let root = worker.automatic_root().unwrap();
    for address in ["192.0.2.7", "2001:db8::7"] {
        let encoded = encode_ip_as_hostname(address.parse().unwrap());
        for host in [address, encoded.as_str()] {
            let fe = node("alpha", SECRET, host, None).unwrap();
            assert!(accepts(fe.server_config(), root, address, &TLS13).await);
            assert!(accepts(fe.server_config(), root, &encoded, &TLS12).await);
            assert!(!accepts(fe.server_config(), root, "worker.local", &TLS13).await);
        }
    }
    let name = "coordinator.example.org";
    for (deployment, secret) in [
        ("beta", SECRET),
        ("alpha", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    ] {
        let fe = node(deployment, secret, name, None).unwrap();
        assert!(!accepts(fe.server_config(), root, name, &TLS13).await);
    }
}

#[tokio::test]
async fn dual_certificate_uses_public_sni_and_keeps_automatic_names_including_no_sni() {
    let temp = tempfile::tempdir().unwrap();
    let pem = temp.path().join("fe.pem");
    let public = issue(&pem, "sql.example.org");
    let peer = node("alpha", SECRET, "worker.local", None).unwrap();
    let root = peer.automatic_root().unwrap();
    let fe = node("alpha", SECRET, "192.0.2.7", Some(&pem)).unwrap();
    assert!(accepts(fe.server_config(), &public, "sql.example.org", &TLS12).await);
    assert!(accepts(fe.server_config(), root, "192.0.2.7", &TLS13).await);
    assert!(accepts(fe.server_config(), root, "192-0-2-7.ip", &TLS13).await);
    assert!(!accepts(fe.server_config(), root, "sql.example.org", &TLS13).await);
    assert!(!accepts(fe.server_config(), &public, "192.0.2.7", &TLS13).await);
    assert!(!accepts(fe.server_config(), &public, "wrong.example.org", &TLS13).await);
    for public in ["sql.example.org", "*.example.org"] {
        issue(&pem, public);
        assert!(node("alpha", SECRET, "sql.example.org", Some(&pem)).is_err());
    }
}

#[tokio::test]
async fn invalid_initial_pem_fails_and_only_whole_valid_replacements_take_effect() {
    let temp = tempfile::tempdir().unwrap();
    let pem = temp.path().join("fe.pem");
    let name = "sql.example.org";
    let prepare = || HttpTls::prepare(None, Some(pem.clone()), Duration::from_millis(10));
    let first = rcgen::generate_simple_self_signed(vec![name.to_owned()]).unwrap();
    let second = rcgen::generate_simple_self_signed(vec![name.to_owned()]).unwrap();
    let mut expired = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
    expired.not_before = rcgen::date_time_ymd(2018, 1, 1);
    expired.not_after = rcgen::date_time_ymd(2019, 1, 1);
    let expired = expired.self_signed(&first.key_pair).unwrap();
    fs::write(&pem, expired.pem() + &first.key_pair.serialize_pem()).unwrap();
    assert!(prepare().is_err());

    let mismatch = first.cert.pem() + &second.key_pair.serialize_pem();
    for bad in ["not PEM", &first.cert.pem(), &mismatch] {
        fs::write(&pem, bad).unwrap();
        assert!(prepare().is_err());
    }
    fs::write(&pem, first.cert.pem() + &first.key_pair.serialize_pem()).unwrap();
    let fe = prepare().unwrap();
    assert!(fe.automatic_root().is_none());
    let initial = fe.server_config();
    let files = Arc::new(FileTasks::new());
    let stop = CancellationToken::new();
    fs::write(&pem, mismatch).unwrap();
    tokio::join!(
        fe.refresh_until_stopped(stop.clone(), files.clone()),
        async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(Arc::ptr_eq(&initial, &fe.server_config()));
            assert!(accepts(fe.server_config(), first.cert.der(), name, &TLS13).await);
            fs::write(&pem, second.cert.pem() + &second.key_pair.serialize_pem()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while Arc::ptr_eq(&initial, &fe.server_config()) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            stop.cancel();
        }
    );
    files.shutdown().await;
    assert!(accepts(initial, first.cert.der(), name, &TLS13).await);
    assert!(accepts(fe.server_config(), second.cert.der(), name, &TLS13).await);
    assert!(!accepts(fe.server_config(), first.cert.der(), name, &TLS13).await);
}
