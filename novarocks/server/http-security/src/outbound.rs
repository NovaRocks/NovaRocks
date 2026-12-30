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

//! Client trust is explicit and independent of membership TLS and Cargo feature unification.
use novarocks_secret::SecretValue;
use rustls::{
    ClientConfig, ConfigBuilder, RootCertStore, WantsVerifier,
    crypto::{CryptoProvider, ring},
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{path::Path, sync::Arc};

mod jks;
mod stores;
mod verifier;

/// A directory certificate file: PEM, JKS or PKCS#12, recognized by its content.
#[derive(Clone, Copy)]
pub struct Store<'a> {
    pub path: &'a Path,
    pub password: Option<&'a SecretValue>,
}

impl Store<'_> {
    fn load<T>(
        self,
        parse: impl FnOnce(&[u8], Option<&str>) -> Result<T, &'static str>,
    ) -> Result<T, &'static str> {
        let bytes = std::fs::read(self.path).map_err(|_| "Cannot read the file")?;
        parse(&bytes, self.password.map(SecretValue::expose_secret))
    }
}

/// Which source prevented directory TLS. Reasons contain no path or password.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DirectoryTlsError {
    TrustStore(&'static str),
    KeyStore(&'static str),
    System(&'static str),
}

fn system_roots() -> Result<RootCertStore, &'static str> {
    let mut roots = RootCertStore::empty();
    let explicit =
        std::env::var_os("SSL_CERT_FILE").is_some() || std::env::var_os("SSL_CERT_DIR").is_some();
    let native = rustls_native_certs::load_native_certs();
    let (_, ignored) = roots.add_parsable_certificates(native.certs);
    if roots.is_empty() || (explicit && (!native.errors.is_empty() || ignored != 0)) {
        return Err("Cannot load configured system TLS roots");
    }
    Ok(roots)
}

fn builder(
    provider: Arc<CryptoProvider>,
) -> Result<ConfigBuilder<ClientConfig, WantsVerifier>, &'static str> {
    ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| "Cannot configure TLS protocol versions")
}

/// TLS for directory connections, with the trust rules of Trino 484. A trust
/// store is the only source of trust. Otherwise the key store is, and the system
/// roots serve only a directory without either file.
pub fn directory_tls(
    truststore: Option<Store<'_>>,
    keystore: Option<Store<'_>>,
) -> Result<ClientConfig, DirectoryTlsError> {
    use DirectoryTlsError::{KeyStore, System, TrustStore};
    let identity = keystore
        .map(|store| store.load(stores::identity))
        .transpose()
        .map_err(KeyStore)?;
    let trusted = truststore
        .map(|store| store.load(stores::trust))
        .transpose()
        .map_err(TrustStore)?;
    let source = if trusted.is_some() {
        TrustStore
    } else {
        KeyStore
    };
    let (keys, own) = identity.map_or((None, None), |identity| {
        (Some(identity.keys), Some(identity.trusted))
    });
    let provider = Arc::new(ring::default_provider());
    let builder = builder(provider.clone()).map_err(System)?;
    let builder = match trusted.or(own) {
        Some(trusted) => {
            let verifier = verifier::Verifier::new(trusted, provider).map_err(source)?;
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
        }
        None => builder.with_root_certificates(system_roots().map_err(System)?),
    };
    Ok(match keys {
        Some(keys) => builder.with_client_cert_resolver(Arc::new(verifier::ClientKeys(keys))),
        None => builder.with_no_client_auth(),
    })
}

pub const LDAP_PEM: &str = "Use PEM certificates and an unencrypted client private key. Convert JKS or PKCS#12 to PEM before startup";

pub const LDAP_IDENTITY: &str = "Expected a PEM client certificate chain and one matching unencrypted private key. Convert JKS or PKCS#12 to PEM before startup";

pub fn client_tls(
    ca: Option<&Path>,
    identity: Option<&Path>,
) -> Result<ClientConfig, &'static str> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = ca {
        for cert in CertificateDer::pem_file_iter(path).map_err(|_| LDAP_PEM)? {
            roots
                .add(cert.map_err(|_| LDAP_PEM)?)
                .map_err(|_| LDAP_PEM)?;
        }
        if roots.is_empty() {
            return Err(LDAP_PEM);
        }
    } else {
        roots = system_roots()?;
    }
    let builder = builder(Arc::new(ring::default_provider()))?.with_root_certificates(roots);
    let Some(path) = identity else {
        return Ok(builder.with_no_client_auth());
    };
    let bytes = std::fs::read(path).map_err(|_| LDAP_IDENTITY)?;
    let certs = CertificateDer::pem_slice_iter(&bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| LDAP_IDENTITY)?;
    let mut keys = PrivateKeyDer::pem_slice_iter(&bytes);
    let key = keys
        .next()
        .ok_or(LDAP_IDENTITY)?
        .map_err(|_| LDAP_IDENTITY)?;
    if keys.next().is_some() {
        return Err(LDAP_IDENTITY);
    }
    builder
        .with_client_auth_cert(certs, key)
        .map_err(|_| LDAP_IDENTITY)
}

#[cfg(test)]
mod tests;
