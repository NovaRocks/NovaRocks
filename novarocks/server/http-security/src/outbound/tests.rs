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

use super::*;
use rustls::{
    CertificateError, ClientConnection, Connection, Error, ServerConfig, ServerConnection,
    pki_types::{PrivateKeyDer, ServerName},
    server::WebPkiClientVerifier,
};
use std::path::PathBuf;

const PASSWORD: &str = "store-secret";
const CA: &[u8] = include_bytes!("testdata/ca.pem");
const CLIENT: &[u8] = include_bytes!("testdata/client.pem");
const ENCRYPTED: &[u8] = include_bytes!("testdata/encrypted.pem");
const JKS: &[u8] = include_bytes!("testdata/java.jks");
const JAVA_P12: &[u8] = include_bytes!("testdata/java.p12");
const OPENSSL_P12: &[u8] = include_bytes!("testdata/openssl.p12");
const LEGACY_P12: &[u8] = include_bytes!("testdata/openssl-legacy.p12");
const UNTRUSTED_P12: &[u8] = include_bytes!("testdata/untrusted.p12");
const UNENCRYPTED_P12: &[u8] = include_bytes!("testdata/unencrypted.p12");
const SELF_SIGNED: &[u8] = include_bytes!("testdata/self-signed.pem");
const EXPIRED_SERVER: &[u8] = include_bytes!("testdata/expired-server.pem");
const CN_ONLY: &[u8] = include_bytes!("testdata/cn-only.pem");
const ISSUED: &[u8] = include_bytes!("testdata/issued.pem");

fn certificate(pem: &[u8]) -> CertificateDer<'static> {
    CertificateDer::from_pem_slice(pem).unwrap()
}

fn subjects<'a>(
    certificates: impl IntoIterator<Item = &'a CertificateDer<'static>>,
) -> Vec<String> {
    let mut names: Vec<_> = certificates
        .into_iter()
        .map(|der| {
            let (_, cert) = x509_parser::parse_x509_certificate(der).unwrap();
            cert.subject().to_string()
        })
        .collect();
    names.sort();
    names
}

fn trusted(bytes: &[u8], password: Option<&str>) -> Vec<String> {
    subjects(&stores::trust(bytes, password).unwrap())
}

/// Files stand in for the configured paths.
struct Files(tempfile::TempDir);

impl Files {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn write(&self, bytes: &[u8]) -> PathBuf {
        let count = std::fs::read_dir(self.0.path()).unwrap().count();
        let path = self.0.path().join(count.to_string());
        std::fs::write(&path, bytes).unwrap();
        path
    }

    fn tls(
        &self,
        trust: Option<(&[u8], Option<&str>)>,
        identity: Option<(&[u8], Option<&str>)>,
    ) -> Result<ClientConfig, DirectoryTlsError> {
        let configure = |(bytes, password): (&[u8], Option<&str>)| {
            (self.write(bytes), password.map(SecretValue::new))
        };
        let (trust, identity) = (trust.map(configure), identity.map(configure));
        directory_tls(
            trust.as_ref().map(|item| Store {
                path: &item.0,
                password: item.1.as_ref(),
            }),
            identity.as_ref().map(|item| Store {
                path: &item.0,
                password: item.1.as_ref(),
            }),
        )
    }
}

/// Present `server` and request client certificates issued by `clients`.
fn server(server: &[u8], clients: &[CertificateDer<'static>]) -> ServerConfig {
    let provider = Arc::new(ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap();
    let builder = if clients.is_empty() {
        builder.with_no_client_auth()
    } else {
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(clients.iter().cloned());
        builder.with_client_cert_verifier(
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .allow_unauthenticated()
                .build()
                .unwrap(),
        )
    };
    let key = PrivateKeyDer::from_pem_slice(server).unwrap();
    builder
        .with_single_cert(vec![certificate(server)], key)
        .unwrap()
}

/// Complete a handshake in memory and return the client certificate the server saw.
fn connect(
    client: &ClientConfig,
    server: ServerConfig,
    host: &str,
) -> Result<Option<CertificateDer<'static>>, Error> {
    let name = ServerName::try_from(host.to_owned()).unwrap();
    let mut client: Connection = ClientConnection::new(Arc::new(client.clone()), name)?.into();
    let mut server: Connection = ServerConnection::new(Arc::new(server))?.into();
    while client.is_handshaking() || server.is_handshaking() {
        transfer(&mut client, &mut server)?;
        transfer(&mut server, &mut client)?;
    }
    Ok(server.peer_certificates().map(|chain| chain[0].clone()))
}

fn transfer(from: &mut Connection, to: &mut Connection) -> Result<(), Error> {
    let mut bytes = Vec::new();
    while from.wants_write() {
        from.write_tls(&mut bytes).unwrap();
    }
    let mut bytes = bytes.as_slice();
    while !bytes.is_empty() {
        to.read_tls(&mut bytes).unwrap();
        to.process_new_packets()?;
    }
    Ok(())
}

#[test]
fn trust_stores_follow_java_format_and_password_rules() {
    let bundle = [CLIENT, CA].concat();
    for password in [None, Some("ignored")] {
        assert_eq!(trusted(&bundle, password), ["CN=client", "CN=test-ca"]);
    }
    let java = ["CN=java-ec", "CN=java-rsa", "CN=test-ca"];
    for password in [None, Some(PASSWORD)] {
        assert_eq!(trusted(JKS, password), java);
        assert_eq!(trusted(UNENCRYPTED_P12, password), ["CN=test-ca"]);
    }
    assert_eq!(trusted(JAVA_P12, Some(PASSWORD)), java);
    // A key still contributes its certificate, but an unmarked one is ignored.
    for store in [OPENSSL_P12, LEGACY_P12] {
        assert_eq!(trusted(store, Some(PASSWORD)), ["CN=client"]);
    }
    assert!(trusted(UNTRUSTED_P12, Some(PASSWORD)).is_empty());
    // Java loads these stores, but cannot see their encrypted certificates.
    for store in [JAVA_P12, OPENSSL_P12, LEGACY_P12, UNTRUSTED_P12] {
        assert!(trusted(store, None).is_empty());
    }
    let key_only = pem::encode(&pem::Pem::new("PRIVATE KEY", [0; 3]));
    for bad in [&b""[..], b"text", key_only.as_bytes(), &JAVA_P12[..900]] {
        for password in [None, Some(PASSWORD)] {
            assert!(stores::trust(bad, password).is_err());
        }
    }
    for store in [JKS, JAVA_P12, OPENSSL_P12, LEGACY_P12, UNTRUSTED_P12] {
        assert!(stores::trust(store, Some("wrong")).is_err());
    }
}

#[test]
fn key_stores_follow_java_format_and_password_rules() {
    let subjects = |bytes, password| {
        let identity = stores::identity(bytes, password).unwrap();
        (
            subjects(identity.keys.iter().map(|key| &key.cert[0])),
            subjects(&identity.trusted),
        )
    };
    let client = (vec!["CN=client".to_owned()], vec!["CN=client".to_owned()]);
    for password in [None, Some("ignored")] {
        assert_eq!(subjects(CLIENT, password), client);
    }
    for store in [ENCRYPTED, OPENSSL_P12, LEGACY_P12] {
        assert_eq!(subjects(store, Some(PASSWORD)), client);
    }
    for store in [JKS, JAVA_P12] {
        let (keys, trusted) = subjects(store, Some(PASSWORD));
        assert_eq!(keys, ["CN=java-ec", "CN=java-rsa"]);
        assert_eq!(trusted, ["CN=java-ec", "CN=java-rsa", "CN=test-ca"]);
    }
    for store in [ENCRYPTED, JKS, JAVA_P12, OPENSSL_P12, LEGACY_P12] {
        assert_eq!(
            stores::identity(store, None).err(),
            Some("The private key requires a password")
        );
        assert!(stores::identity(store, Some("wrong")).is_err());
    }
    for bad in [&b"text"[..], CA.split_at(20).0, &JAVA_P12[..900]] {
        assert!(stores::identity(bad, Some(PASSWORD)).is_err());
    }
}

#[test]
fn unusable_client_certificates_fail_without_private_details() {
    let files = Files::new();
    let unsupported = "The private key does not match its certificate or its type is unsupported";
    let stranger = [
        CA.split(|b| *b == b'-').next().unwrap(),
        pem::encode(&pem::parse(CA).unwrap()).as_bytes(),
        pem::encode(&pem::parse_many(CLIENT).unwrap()[1]).as_bytes(),
    ]
    .concat();
    for (store, password, reason) in [
        (
            &include_bytes!("testdata/expired-client.pem")[..],
            None,
            "The client certificate has expired",
        ),
        (
            include_bytes!("testdata/future-client.pem"),
            None,
            "The client certificate is not yet valid",
        ),
        (include_bytes!("testdata/p521.pem"), None, unsupported),
        (&stranger, None, unsupported),
        (
            include_bytes!("testdata/legacy-encrypted.pem"),
            Some(PASSWORD),
            "The PEM private key password is incorrect or its encryption is unsupported. \
             Encrypt the key again with openssl pkcs8 -topk8",
        ),
    ] {
        let error = files.tls(None, Some((store, password))).unwrap_err();
        assert_eq!(error, DirectoryTlsError::KeyStore(reason));
    }
    let root = files.0.path().to_str().unwrap();
    for (trust, identity) in [
        (Some((JKS, Some("hunter2"))), None),
        (Some((JAVA_P12, Some("hunter2"))), None),
        (None, Some((JAVA_P12, Some("hunter2")))),
        (None, Some((ENCRYPTED, Some("hunter2")))),
    ] {
        let error = files.tls(trust, identity).unwrap_err();
        assert_eq!(
            matches!(error, DirectoryTlsError::TrustStore(_)),
            trust.is_some()
        );
        let text = format!("{error:?}");
        assert!(!text.contains("hunter2") && !text.contains(root), "{text}");
    }
    let missing = Store {
        path: Path::new("/missing/store"),
        password: None,
    };
    assert_eq!(
        directory_tls(Some(missing), None).unwrap_err(),
        DirectoryTlsError::TrustStore("Cannot read the file")
    );
}

#[test]
fn damaged_jks_lengths_are_rejected_without_trusting_them() {
    for len in 0..JKS.len() {
        assert!(jks::read(&JKS[..len], None).is_err(), "{len}");
    }
    // Entry count, then the first entry's alias, key and chain lengths.
    let alias = usize::from(u16::from_be_bytes([JKS[16], JKS[17]]));
    for offset in [8, 16, 26 + alias] {
        let mut bytes = JKS.to_vec();
        bytes[offset..offset + 4].fill(0xff);
        assert!(jks::read(&bytes, None).is_err());
    }
    let mut changed = JKS.to_vec();
    changed[20] ^= 1;
    assert!(jks::read(&changed, None).is_ok());
    assert!(jks::read(&changed, Some(PASSWORD)).is_err());
}

#[test]
fn every_store_signs_and_the_directory_selects_the_key() {
    let files = Files::new();
    let named = |store: &[u8], name: &str| {
        let identity = stores::identity(store, Some(PASSWORD)).unwrap();
        identity
            .trusted
            .into_iter()
            .find(|cert| subjects([cert]) == [name])
            .unwrap()
    };
    // The elliptic curve keys of the Java and encrypted stores omit the public key.
    for (store, name) in [
        (CLIENT, "CN=client"),
        (ENCRYPTED, "CN=client"),
        (OPENSSL_P12, "CN=client"),
        (LEGACY_P12, "CN=client"),
        (JKS, "CN=java-ec"),
        (JKS, "CN=java-rsa"),
        (JAVA_P12, "CN=java-ec"),
        (JAVA_P12, "CN=java-rsa"),
    ] {
        let client = files
            .tls(Some((SELF_SIGNED, None)), Some((store, Some(PASSWORD))))
            .unwrap();
        let accepted = named(store, name);
        let seen = connect(
            &client,
            server(SELF_SIGNED, std::slice::from_ref(&accepted)),
            "directory.test",
        );
        assert_eq!(seen, Ok(Some(accepted)), "{name}");
        // No key has this issuer, so none is offered.
        let seen = connect(
            &client,
            server(SELF_SIGNED, &[certificate(ISSUED)]),
            "directory.test",
        );
        assert_eq!(seen, Ok(None));
    }
}

#[test]
fn listed_certificates_need_only_a_matching_host() {
    let files = Files::new();
    let trust = [SELF_SIGNED, EXPIRED_SERVER, CN_ONLY].concat();
    let client = files.tls(Some((&trust, None)), None).unwrap();
    let try_host = |certificate, host| connect(&client, server(certificate, &[]), host);
    for certificate in [SELF_SIGNED, EXPIRED_SERVER] {
        assert_eq!(try_host(certificate, "directory.test"), Ok(None));
        assert!(matches!(
            try_host(certificate, "other.test"),
            Err(Error::InvalidCertificate(
                CertificateError::NotValidForNameContext { .. }
            ))
        ));
    }
    assert!(matches!(
        try_host(CN_ONLY, "directory.test"),
        Err(Error::InvalidCertificate(
            CertificateError::NotValidForNameContext { .. }
        ))
    ));
    // An unlisted certificate still needs a valid path.
    assert!(try_host(ISSUED, "directory.test").is_err());
}

#[test]
fn configured_stores_replace_the_other_trust_sources() {
    let files = Files::new();
    let reach = |trust, identity, certificate| {
        let client = files.tls(trust, identity).unwrap();
        connect(&client, server(certificate, &[]), "directory.test").is_ok()
    };
    // Path validation through a configured issuer.
    assert!(reach(Some((CA, None)), None, ISSUED));
    // A key store trusts its marked certificates and its own first certificates.
    let java = Some((JAVA_P12, Some(PASSWORD)));
    assert!(reach(None, java, ISSUED));
    assert!(reach(None, Some((SELF_SIGNED, None)), SELF_SIGNED));
    assert!(!reach(None, Some((SELF_SIGNED, None)), ISSUED));
    // A trust store wins over the key store.
    assert!(!reach(Some((SELF_SIGNED, None)), java, ISSUED));
    // Unmarked or unreadable certificates leave nothing to trust.
    for password in [None, Some(PASSWORD)] {
        assert!(!reach(Some((UNTRUSTED_P12, password)), None, ISSUED));
    }
    assert!(!reach(Some((JAVA_P12, None)), None, ISSUED));
    // Without either file, only the system roots remain.
    let system = directory_tls(None, None).unwrap();
    assert!(connect(&system, server(ISSUED, &[]), "directory.test").is_err());
}
