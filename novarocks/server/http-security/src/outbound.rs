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
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{path::Path, sync::Arc};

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
        let explicit = std::env::var_os("SSL_CERT_FILE").is_some()
            || std::env::var_os("SSL_CERT_DIR").is_some();
        let native = rustls_native_certs::load_native_certs();
        let (_, ignored) = roots.add_parsable_certificates(native.certs);
        if roots.is_empty() || (explicit && (!native.errors.is_empty() || ignored != 0)) {
            return Err("Cannot load configured system TLS roots");
        }
    }
    let builder =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|_| "Cannot configure TLS protocol versions")?
            .with_root_certificates(roots);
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
