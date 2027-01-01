// SPDX-License-Identifier: Apache-2.0

use super::{
    failover::{found, listener},
    *,
};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType, IsCa, KeyPair,
};
use rustls::{
    RootCertStore, ServerConfig, crypto::ring, pki_types::PrivatePkcs8KeyDer,
    server::WebPkiClientVerifier,
};
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;

const TRUST: &str = "hive.metastore.thrift.client.ssl.trust-certificate";
const KEY: &str = "hive.metastore.thrift.client.ssl.key";
const ENABLE: &str = "hive.metastore.thrift.client.ssl.enabled";
const PASSWORD: &str = "hive.metastore.thrift.client.ssl.key-password";

struct Authority {
    key: KeyPair,
    cert: Certificate,
    files: tempfile::TempDir,
}
impl Authority {
    fn new() -> Self {
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, "HMS test issuer");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        Self {
            key,
            cert,
            files: tempfile::tempdir().unwrap(),
        }
    }
    fn sign(&self, host: &str) -> (Certificate, KeyPair) {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec![host.to_owned()])
            .unwrap()
            .signed_by(&key, &self.cert, &self.key)
            .unwrap();
        (cert, key)
    }
    fn write(&self, name: &str, contents: &str) -> String {
        let path = self.files.path().join(name);
        std::fs::write(&path, contents).unwrap();
        path.to_str().unwrap().to_owned()
    }
    fn acceptor(&self, name: &str, mutual: bool) -> TlsAcceptor {
        let provider = Arc::new(ring::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap();
        let builder = if mutual {
            let mut roots = RootCertStore::empty();
            roots.add(self.cert.der().clone()).unwrap();
            builder.with_client_cert_verifier(
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                    .build()
                    .unwrap(),
            )
        } else {
            builder.with_no_client_auth()
        };
        let (server, key) = self.sign(name);
        TlsAcceptor::from(Arc::new(
            builder
                .with_single_cert(
                    vec![server.der().clone()],
                    PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                )
                .unwrap(),
        ))
    }
}

fn install(
    uri: &str,
    trust: Option<&str>,
    identity: Option<&str>,
    password: Option<&str>,
) -> Result<Client, novarocks_hive_metastore::ConfigurationError> {
    Client::from_properties(|key| match key {
        "hive.metastore.uri" => Some(uri),
        "hive.metastore.thrift.catalog-name" => Some("warehouse"),
        "hive.metastore.thrift.client.max-retries" => Some("0"),
        ENABLE => Some("true"),
        TRUST => trust,
        KEY => identity,
        PASSWORD => password,
        _ => None,
    })
}

async fn handshake(
    acceptor: TlsAcceptor,
    host: &str,
    trust: &str,
    identity: Option<&str>,
    expected: bool,
) {
    let (peer, uri) = listener().await;
    let uri = uri.replace("127.0.0.1", host);
    let client = install(&uri, Some(trust), identity, Some("pass")).unwrap();
    let ctx = request(&StopSource::new());
    let server = async {
        let (socket, _) = tokio::time::timeout(Duration::from_secs(5), peer.accept())
            .await
            .unwrap()
            .unwrap();
        let answer = acceptor.accept(socket).await;
        if !expected {
            assert!(answer.is_err());
            return;
        }
        let mut stream = answer.unwrap();
        let certs = stream.get_ref().1.peer_certificates();
        assert_eq!(certs.is_some(), identity.is_some());
        let rpc = found();
        receive(&mut stream, rpc.method, 1, rpc.args).await;
        stream
            .write_all(&[header(rpc.method, 2, 1), rpc.response].concat())
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
    };
    let (r, ()) = tokio::join!(client.table(&ctx, "sales", "orders"), server);
    if expected {
        assert!(r.unwrap().is_some());
    } else {
        assert!(r.is_err());
    }
}

#[tokio::test]
async fn only_the_configured_issuer_and_requested_dns_or_ip_are_accepted() {
    let ca = Authority::new();
    let trust = ca.write("ca.pem", &ca.cert.pem());
    let other = Authority::new();
    for host in ["localhost", "127.0.0.1"] {
        handshake(ca.acceptor(host, false), host, &trust, None, true).await;
        handshake(
            ca.acceptor("wrong.example", false),
            host,
            &trust,
            None,
            false,
        )
        .await;
    }
    handshake(
        other.acceptor("localhost", false),
        "localhost",
        &trust,
        None,
        false,
    )
    .await;
}

#[tokio::test]
async fn mutual_tls_checks_encrypted_client_key_and_never_downgrades() {
    let ca = Authority::new();
    let trust = ca.write("ca.pem", &ca.cert.pem());
    let host = "127.0.0.1";
    let uri = "thrift://127.0.0.1:9083";
    let (cert, key) = ca.sign("reader");
    let encrypted = pkcs8::PrivateKeyInfoRef::try_from(key.serialize_der().as_slice())
        .unwrap()
        .encrypt("pass")
        .unwrap();
    let block = pem::encode(&pem::Pem::new(
        "ENCRYPTED PRIVATE KEY",
        encrypted.as_bytes(),
    ));
    let identity = ca.write(
        "identity.pem",
        &format!("{}{block}{}", ca.cert.pem(), cert.pem()),
    );
    let mismatch = ca.write(
        "mismatch.pem",
        &format!("{}{}", cert.pem(), ca.key.serialize_pem()),
    );
    for (store, key, password, property) in [
        (None, None, None, TRUST),
        (
            Some(trust.as_str()),
            Some(identity.as_str()),
            None,
            PASSWORD,
        ),
        (Some(&trust), Some(&identity), Some("wrong-password"), KEY),
        (Some(&trust), Some(&mismatch), None, KEY),
    ] {
        let error = install(uri, store, key, password).err().unwrap();
        assert_eq!(error.property, property);
        assert!(!format!("{error:?}").contains("wrong-password"));
        assert!(!error.to_string().contains(&identity));
    }
    handshake(ca.acceptor(host, true), host, &trust, None, false).await;
    handshake(ca.acceptor(host, true), host, &trust, Some(&identity), true).await;
}
