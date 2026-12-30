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

//! Scenario-local, independent credential sources. Secrets live only in temporary
//! files or memory. Each listener owns its connection tasks through shutdown.
use anyhow::{Context, Result, ensure};
use rcgen::{BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair};
use rustls::{
    RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
    server::WebPkiClientVerifier,
};
use std::{fs, future::Future, net::SocketAddr, path::Path, sync::Arc, thread};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    sync::oneshot,
    task::JoinSet,
};
use tokio_rustls::TlsAcceptor;

mod directory;
mod docker;
mod issuer;
#[cfg(test)]
mod tests;

pub(crate) use directory::{BASE, Directory, LOOKUP_PASSWORD, LdapProxy, PEOPLE};
pub(crate) use docker::{
    KEY_PASSWORD, ReferenceTrino, TRUST_PASSWORD, java_stores, jdbc, submit_labelled,
};
pub(crate) use issuer::{Algorithm, Issuer, SigningKey};

pub(crate) struct TlsFixture {
    ca: CertificateDer<'static>,
    server: CertificateDer<'static>,
    key: PrivatePkcs8KeyDer<'static>,
}

impl TlsFixture {
    pub(crate) fn new(dir: &Path) -> Result<Self> {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, "Directory test CA");
        let key = KeyPair::generate()?;
        let ca = params.self_signed(&key)?;
        fs::write(dir.join("ca.pem"), ca.pem())?;
        let leaf = |name: &str, hosts: &[&str], usage| -> Result<_> {
            let hosts: Vec<_> = hosts.iter().map(|&host| host.to_owned()).collect();
            let mut params = CertificateParams::new(hosts)?;
            params.distinguished_name.push(DnType::CommonName, name);
            params.extended_key_usages = vec![usage];
            let identity = KeyPair::generate()?;
            let cert = params.signed_by(&identity, &ca, &key)?;
            fs::write(
                dir.join(format!("{name}.pem")),
                format!("{}{}{}", cert.pem(), ca.pem(), identity.serialize_pem()),
            )?;
            Ok((
                cert.der().clone(),
                PrivatePkcs8KeyDer::from(identity.serialize_der()),
            ))
        };
        // Primary HTTPS reserves the node IP for its automatic identity.
        leaf(
            "server",
            &["auth.test"],
            ExtendedKeyUsagePurpose::ServerAuth,
        )?;
        leaf(
            "client",
            &["client.test"],
            ExtendedKeyUsagePurpose::ClientAuth,
        )?;
        // Roles reach a source on loopback and reference containers through the host.
        let (server, key) = leaf(
            "source",
            &["127.0.0.1", "auth.test"],
            ExtendedKeyUsagePurpose::ServerAuth,
        )?;
        Ok(Self {
            ca: ca.der().clone(),
            server,
            key,
        })
    }

    fn acceptor(&self, client: bool) -> Result<TlsAcceptor> {
        let crypto = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(crypto.clone())
            .with_safe_default_protocol_versions()?;
        let builder = if client {
            let mut roots = RootCertStore::empty();
            roots.add(self.ca.clone())?;
            builder.with_client_cert_verifier(
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), crypto).build()?,
            )
        } else {
            builder.with_no_client_auth()
        };
        let config =
            builder.with_single_cert(vec![self.server.clone()], self.key.clone_key().into())?;
        Ok(TlsAcceptor::from(Arc::new(config)))
    }
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
type Connection = Box<dyn Stream>;

struct Listener {
    address: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    handle: Option<thread::JoinHandle<Result<()>>>,
}

impl Listener {
    fn start<F, Fut>(tls: Option<&TlsFixture>, client: bool, serve: F) -> Result<Self>
    where
        F: Fn(Connection) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        ensure!(!client || tls.is_some(), "Client certificates require TLS");
        let acceptor = tls.map(|t| t.acceptor(client)).transpose()?;
        let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
        socket.set_nonblocking(true)?;
        let address = socket.local_addr()?;
        let (stop, mut stopped) = oneshot::channel();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let handle = thread::Builder::new()
            .name("auth-source".into())
            .spawn(move || {
                rt.block_on(async move {
                    let listener = TcpListener::from_std(socket)?;
                    let mut clients = JoinSet::new();
                    let serve = Arc::new(serve);
                    loop {
                        tokio::select! {
                            _ = &mut stopped => break,
                            Some(result) = clients.join_next(), if !clients.is_empty() => result?,
                            result = listener.accept() => {
                                let (stream, _) = result?;
                                let acceptor = acceptor.clone();
                                let serve = serve.clone();
                                clients.spawn(async move {
                                    let connection: Connection = if let Some(acceptor) = acceptor {
                                        let Ok(tls) = acceptor.accept(stream).await else { return };
                                        Box::new(tls)
                                    } else {
                                        Box::new(stream)
                                    };
                                    // Disconnects and deliberate transport failures end just this client.
                                    let _ = serve(connection).await;
                                });
                            }
                        }
                    }
                    clients.shutdown().await;
                    Ok(())
                })
            })?;
        Ok(Self {
            address,
            stop: Some(stop),
            handle: Some(handle),
        })
    }

    fn close(&mut self) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle
                .join()
                .ok()
                .context("Credential listener panicked")??;
        }
        Ok(())
    }
}
impl Drop for Listener {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
