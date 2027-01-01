// SPDX-License-Identifier: Apache-2.0

//! Build a role-local rustls client once, before any socket is opened.
//! The shared HMS contract accepts PEM stores only.

// Design: ADR-0482 (docs/adr/ADR-0482-separate-hive-metastore-connection-failover-from-read-retries.md)
use crate::settings::ConfigurationError;
use rustls::{
    ClientConfig, RootCertStore,
    crypto::ring,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};
use std::{path::Path, sync::Arc};
use x509_parser::parse_x509_certificate;

const ENABLED: &str = "hive.metastore.thrift.client.ssl.enabled";
const TRUST: &str = "hive.metastore.thrift.client.ssl.trust-certificate";
const KEY: &str = "hive.metastore.thrift.client.ssl.key";
const PASSWORD: &str = "hive.metastore.thrift.client.ssl.key-password";

fn store(path: &str, property: &'static str) -> Result<Vec<pem::Pem>, ConfigurationError> {
    let bytes = std::fs::read(path)
        .map_err(|_| ConfigurationError::new(property, "cannot read PEM file"))?;
    pem::parse_many(bytes).map_err(|_| ConfigurationError::new(property, "invalid PEM file"))
}

fn certificates(blocks: &[pem::Pem]) -> Vec<CertificateDer<'static>> {
    blocks
        .iter()
        .filter(|item| item.tag() == "CERTIFICATE")
        .map(|item| CertificateDer::from(item.contents().to_vec()))
        .collect()
}

fn private_key(
    blocks: &[pem::Pem],
    password: Option<&str>,
) -> Result<PrivateKeyDer<'static>, ConfigurationError> {
    let missing = ConfigurationError::new(KEY, "expected a client private key in the PEM file");
    let block = blocks
        .iter()
        .find(|block| block.tag().ends_with("PRIVATE KEY"))
        .ok_or(missing)?;
    let bytes = block.contents();
    match block.tag() {
        "ENCRYPTED PRIVATE KEY" => {
            let password = password.ok_or(ConfigurationError::new(
                PASSWORD,
                "encrypted key requires a password",
            ))?;
            let key = pkcs8::EncryptedPrivateKeyInfoRef::try_from(bytes)
                .ok()
                .and_then(|encrypted| encrypted.decrypt(password).ok())
                .ok_or(ConfigurationError::new(
                    KEY,
                    "cannot decrypt PKCS#8 private key",
                ))?;
            Ok(PrivatePkcs8KeyDer::from(key.as_bytes().to_vec()).into())
        }
        "PRIVATE KEY" | "RSA PRIVATE KEY" | "EC PRIVATE KEY" => {
            PrivateKeyDer::try_from(bytes.to_vec()).map_err(|_| missing)
        }
        _ => Err(missing),
    }
}

pub(crate) fn enabled<'a>(
    get: &impl Fn(&str) -> Option<&'a str>,
) -> Result<bool, ConfigurationError> {
    novarocks_config_value::parse_boolean(get(ENABLED).unwrap_or("false"))
        .map_err(|_| ConfigurationError::new(ENABLED, "expected a boolean"))
}

pub(crate) fn prepare<'a>(
    get: &impl Fn(&str) -> Option<&'a str>,
) -> Result<Option<Arc<ClientConfig>>, ConfigurationError> {
    let enabled = enabled(get)?;
    let trust = get(TRUST);
    let identity = get(KEY);
    for (property, path) in [(TRUST, trust), (KEY, identity)] {
        if path.is_some_and(|p| !Path::new(p).is_file()) {
            return Err(ConfigurationError::new(
                property,
                "expected a readable PEM file",
            ));
        }
    }
    if !enabled {
        return Ok(None);
    }
    // ThriftMetastoreConfig requires an explicit trust store. PEM trust
    // certificates are public; SslUtils only uses a password for other formats.
    let path = trust.ok_or(ConfigurationError::new(
        TRUST,
        "a trust certificate is required for TLS",
    ))?;
    let mut roots = RootCertStore::empty();
    for cert in certificates(&store(path, TRUST)?) {
        roots
            .add(cert)
            .map_err(|_| ConfigurationError::new(TRUST, "invalid trust certificate"))?;
    }
    if roots.is_empty() {
        return Err(ConfigurationError::new(
            TRUST,
            "missing PEM trust certificates",
        ));
    }
    let config = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|_| ConfigurationError::new(ENABLED, "cannot select TLS versions"))?
        .with_root_certificates(roots);
    let config = if let Some(path) = identity {
        let blocks = store(path, KEY)?;
        let key = private_key(&blocks, get(PASSWORD))?;
        let mut chain = certificates(&blocks);
        // Airlift accepts a combined PEM with the leaf after an issuer.
        // Match the public key before passing the chain to rustls.
        let invalid =
            ConfigurationError::new(KEY, "expected matching client certificate and private key");
        let signer = ring::sign::any_supported_type(&key).map_err(|_| invalid)?;
        let public = signer.public_key().ok_or(invalid)?;
        let mut found = None;
        for (index, cert) in chain.iter().enumerate() {
            let (_, parsed) = parse_x509_certificate(cert.as_ref()).map_err(|_| invalid)?;
            if parsed.public_key().raw == public.as_ref() {
                if !parsed.validity().is_valid() {
                    return Err(ConfigurationError::new(
                        KEY,
                        "client certificate is not currently valid",
                    ));
                }
                found = Some(index);
                break;
            }
        }
        chain.swap(0, found.ok_or(invalid)?);
        config
            .with_client_auth_cert(chain, key)
            .map_err(|_| invalid)?
    } else {
        config.with_no_client_auth()
    };
    Ok(Some(Arc::new(config)))
}
