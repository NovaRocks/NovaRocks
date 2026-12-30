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

//! Certificate stores as Trino 484 reads them: PEM first, then a binary store
//! identified by its content. Reasons never contain a path or a password.

use super::jks;
use p12_keystore::{KeyStore, KeyStoreEntry, Pkcs12ImportPolicy};
use rustls::{
    crypto::ring::default_provider,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, PrivateSec1KeyDer},
    sign::CertifiedKey,
};
use spki::der::{Any, Encode, Reader, SliceReader};
use std::sync::Arc;
use x509_parser::{prelude::X509Certificate, time::ASN1Time};

const PASSWORD_REQUIRED: &str = "The private key requires a password";
const ENCRYPTED_KEY: &str = "The PEM private key password is incorrect or its encryption is unsupported. Encrypt the key again with openssl pkcs8 -topk8";
const UNSUPPORTED_KEY: &str =
    "The private key does not match its certificate or its type is unsupported";
const PKCS12: &str = "Expected a PEM, JKS or PKCS#12 file. The file is damaged or unsupported, or its password is incorrect";

type Certificate = CertificateDer<'static>;

/// The client certificates of a key store, and what it trusts by itself.
#[derive(Default)]
pub(super) struct Identity {
    pub keys: Vec<Arc<CertifiedKey>>,
    pub trusted: Vec<Certificate>,
}

fn parse(der: &[u8]) -> Option<(X509Certificate<'_>, Certificate)> {
    let (rest, parsed) = x509_parser::parse_x509_certificate(der).ok()?;
    let certificate = der[..der.len() - rest.len()].to_vec().into();
    Some((parsed, certificate))
}

fn certificate(der: &[u8]) -> Result<Certificate, &'static str> {
    parse(der)
        .map(|(_, certificate)| certificate)
        .ok_or("The file contains an invalid certificate")
}

/// `None` when the bytes are not PEM or hold no certificate.
fn pem(bytes: &[u8]) -> Option<(Vec<Certificate>, Vec<pem::Pem>)> {
    let blocks = pem::parse_many(bytes).ok()?;
    let certificates = blocks
        .iter()
        .filter(|block| block.tag().ends_with("CERTIFICATE"))
        .map(|block| parse(block.contents()).map(|(_, certificate)| certificate))
        .collect::<Option<Vec<_>>>()?;
    (!certificates.is_empty()).then_some((certificates, blocks))
}

pub(super) fn trust(
    bytes: &[u8],
    password: Option<&str>,
) -> Result<Vec<Certificate>, &'static str> {
    if let Some((certificates, _)) = pem(bytes) {
        return Ok(certificates);
    }
    if bytes.starts_with(&jks::MAGIC) {
        return jks::read(bytes, password)?
            .into_iter()
            .filter_map(|entry| match entry {
                jks::Entry::Trusted(der) => Some(der),
                jks::Entry::Key { chain, .. } => chain.first().copied(),
            })
            .map(certificate)
            .collect();
    }
    let store = match password {
        Some(password) => pkcs12(bytes, password)?,
        // Java skips the integrity check and every encrypted part. Such a store
        // loads, but trusts nothing it could not read.
        None => match pkcs12(&without_mac(bytes).ok_or(PKCS12)?, "") {
            Ok(store) => store,
            Err(_) => return Ok(Vec::new()),
        },
    };
    store
        .entries()
        .filter_map(|(_, entry)| match entry {
            KeyStoreEntry::Certificate(trusted) => Some(trusted),
            KeyStoreEntry::PrivateKeyChain(chain) => chain.certs().first(),
            KeyStoreEntry::Secret(_) => None,
        })
        .map(|found| certificate(found.as_der()))
        .collect()
}

pub(super) fn identity(bytes: &[u8], password: Option<&str>) -> Result<Identity, &'static str> {
    if let Some((certificates, blocks)) = pem(bytes) {
        return pem_identity(certificates, &blocks, password);
    }
    let required = || password.ok_or(PASSWORD_REQUIRED);
    let mut identity = Identity::default();
    if bytes.starts_with(&jks::MAGIC) {
        let password = required()?;
        for entry in jks::read(bytes, Some(password))? {
            match entry {
                jks::Entry::Trusted(der) => identity.trusted.push(certificate(der)?),
                jks::Entry::Key { protected, chain } => {
                    let key = jks::unprotect(protected, password)?;
                    identity.push(chain, PrivatePkcs8KeyDer::from(key).into())?;
                }
            }
        }
        return Ok(identity);
    }
    without_mac(bytes).ok_or(PKCS12)?;
    for (_, entry) in pkcs12(bytes, required()?)?.entries() {
        match entry {
            KeyStoreEntry::Certificate(trusted) => {
                identity.trusted.push(certificate(trusted.as_der())?);
            }
            KeyStoreEntry::PrivateKeyChain(chain) => {
                let key = PrivatePkcs8KeyDer::from(chain.key().as_der().to_vec());
                let certificates = chain.certs().iter().map(|found| found.as_der());
                identity.push(certificates, key.into())?;
            }
            KeyStoreEntry::Secret(_) => {}
        }
    }
    Ok(identity)
}

/// One private key and every certificate, with the key's own certificate first.
fn pem_identity(
    mut chain: Vec<Certificate>,
    blocks: &[pem::Pem],
    password: Option<&str>,
) -> Result<Identity, &'static str> {
    let block = blocks
        .iter()
        .find(|block| block.tag().ends_with("PRIVATE KEY"))
        .ok_or("The PEM file has no private key")?;
    let der = block.contents().to_vec();
    let key = match block.tag() {
        "PRIVATE KEY" => PrivatePkcs8KeyDer::from(der).into(),
        "RSA PRIVATE KEY" => PrivateKeyDer::Pkcs1(der.into()),
        "EC PRIVATE KEY" => PrivateSec1KeyDer::from(der).into(),
        "ENCRYPTED PRIVATE KEY" => {
            let password = password.ok_or(PASSWORD_REQUIRED)?;
            // Legacy PKCS#12 algorithms already fail to parse here.
            let key = pkcs8::EncryptedPrivateKeyInfoRef::try_from(der.as_slice())
                .ok()
                .and_then(|key| key.decrypt(password).ok())
                .ok_or(ENCRYPTED_KEY)?;
            PrivatePkcs8KeyDer::from(key.as_bytes().to_vec()).into()
        }
        _ => return Err(UNSUPPORTED_KEY),
    };
    let signer = signer(key)?;
    let public = signer.public_key();
    let own = chain.iter().position(|found| {
        parse(found).is_some_and(|(cert, _)| {
            public
                .as_ref()
                .is_some_and(|public| cert.public_key().raw == public.as_ref())
        })
    });
    chain.swap(0, own.ok_or(UNSUPPORTED_KEY)?);
    let mut identity = Identity::default();
    identity.add(chain, signer)?;
    Ok(identity)
}

impl Identity {
    fn push<'a>(
        &mut self,
        chain: impl IntoIterator<Item = &'a [u8]>,
        key: PrivateKeyDer<'static>,
    ) -> Result<(), &'static str> {
        let chain = chain
            .into_iter()
            .map(certificate)
            .collect::<Result<_, _>>()?;
        self.add(chain, signer(key)?)
    }

    fn add(
        &mut self,
        chain: Vec<Certificate>,
        key: Arc<dyn rustls::sign::SigningKey>,
    ) -> Result<(), &'static str> {
        let Some(own) = chain.first() else {
            return Ok(());
        };
        let (parsed, _) = parse(own).expect("parsed certificate");
        let now = ASN1Time::now();
        if now > parsed.validity().not_after {
            return Err("The client certificate has expired");
        }
        if now < parsed.validity().not_before {
            return Err("The client certificate is not yet valid");
        }
        self.trusted.push(own.clone());
        let key = CertifiedKey::new(chain, key);
        key.keys_match().map_err(|_| UNSUPPORTED_KEY)?;
        self.keys.push(Arc::new(key));
        Ok(())
    }
}

/// rustls requires the public key inside an elliptic curve key. Java and
/// `openssl ec -no_public` omit it, so encode these keys again.
fn signer(key: PrivateKeyDer<'static>) -> Result<Arc<dyn rustls::sign::SigningKey>, &'static str> {
    use p256::pkcs8::{DecodePrivateKey, EncodePrivateKey};
    let encoded = match &key {
        PrivateKeyDer::Pkcs8(key) => {
            let der = key.secret_pkcs8_der();
            p256::SecretKey::from_pkcs8_der(der)
                .and_then(|key| key.to_pkcs8_der())
                .or_else(|_| {
                    p384::SecretKey::from_pkcs8_der(der).and_then(|key| key.to_pkcs8_der())
                })
                .ok()
        }
        PrivateKeyDer::Sec1(key) => {
            let der = key.secret_sec1_der();
            p256::SecretKey::from_sec1_der(der)
                .ok()
                .and_then(|key| key.to_pkcs8_der().ok())
                .or_else(|| {
                    p384::SecretKey::from_sec1_der(der)
                        .ok()?
                        .to_pkcs8_der()
                        .ok()
                })
        }
        _ => None,
    };
    let key = encoded.map_or(key, |encoded| {
        PrivatePkcs8KeyDer::from(encoded.as_bytes().to_vec()).into()
    });
    default_provider()
        .key_provider
        .load_private_key(key)
        .map_err(|_| UNSUPPORTED_KEY)
}

/// Strict import links each key to its chain and keeps only the certificates
/// carrying Java's trust attribute.
fn pkcs12(bytes: &[u8], password: &str) -> Result<KeyStore, &'static str> {
    KeyStore::from_pkcs12(bytes, password, Pkcs12ImportPolicy::Strict).map_err(|_| PKCS12)
}

/// The same PFX without its optional integrity check, or `None` for other data.
fn without_mac(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut reader = SliceReader::new(bytes).ok()?;
    let (version, contents) = reader
        .sequence(|pfx| {
            let version: u8 = pfx.decode()?;
            let contents: Any = pfx.decode()?;
            let _mac: Option<Any> = pfx.decode()?;
            Ok::<_, spki::der::Error>((version, contents))
        })
        .ok()?;
    if version != 3 {
        return None;
    }
    let mut body = version.to_der().ok()?;
    contents.encode_to_vec(&mut body).ok()?;
    Any::new(spki::der::Tag::Sequence, body)
        .and_then(|pfx| pfx.to_der())
        .ok()
}
