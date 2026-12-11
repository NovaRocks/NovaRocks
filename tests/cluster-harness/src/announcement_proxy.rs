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

//! A test-owned HTTPS terminator for the coordinator's worker announcement route.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::BufReader;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use axum::body::{Body, to_bytes};
use http::{Request, Response, StatusCode, header};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use novarocks_rpc_trust::INTERNAL_ANNOUNCE_BEARER_HEADER;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;

use super::RpcTrustPemPaths;

const ANNOUNCE_PATH: &str = "/novarocks/v1/announce";
const PREFIX: &str = "/analytics";

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct AnnouncementObservation {
    pub accepted: u64,
    pub refused_by_proxy: u64,
    pub last_status: Option<u16>,
    #[serde(skip)]
    pub last_accepted_request_at: Option<Instant>,
}

#[derive(Default)]
struct State {
    blocked: bool,
    endpoints: BTreeMap<String, AnnouncementObservation>,
}

pub(crate) struct AnnouncementProxy {
    port: u16,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<Result<()>>>,
    state: Arc<Mutex<State>>,
}

impl AnnouncementProxy {
    pub(crate) fn start(upstream: u16, pem: &RpcTrustPemPaths) -> Result<Self> {
        let chain =
            CertificateDer::pem_reader_iter(BufReader::new(File::open(&pem.certificate_chain)?))
                .collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_file(&pem.private_key)?;
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(chain, key)?;
        let acceptor = TlsAcceptor::from(Arc::new(tls));
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let port = listener.local_addr()?.port();
        let target = format!("http://127.0.0.1:{upstream}{ANNOUNCE_PATH}");
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(4))
            .build()?;
        let (stop, mut stopped) = oneshot::channel();
        let state = Arc::new(Mutex::new(State::default()));
        let thread_state = Arc::clone(&state);
        let thread = std::thread::Builder::new()
            .name("test-announcement-proxy".to_owned())
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
                    let listener = tokio::net::TcpListener::from_std(listener)?;
                    let mut connections = JoinSet::new();
                    loop {
                        tokio::select! {
                            _ = &mut stopped => break,
                            result = listener.accept() => {
                                let (socket, peer) = result?;
                                let acceptor = acceptor.clone();
                                let client = client.clone();
                                let target = target.clone();
                                let state = Arc::clone(&thread_state);
                                connections.spawn(async move {
                                    let Ok(socket) = acceptor.accept(socket).await else { return };
                                    let _ = http1::Builder::new().serve_connection(TokioIo::new(socket), service_fn(move |request| {
                                        forward(request, client.clone(), target.clone(), peer.ip(), Arc::clone(&state))
                                    })).await;
                                });
                            }
                            Some(_) = connections.join_next(), if !connections.is_empty() => {}
                        }
                    }
                    connections.shutdown().await;
                    Ok(())
                })
            })?;
        Ok(Self {
            port,
            stop: Some(stop),
            thread: Some(thread),
            state,
        })
    }

    pub(crate) fn discovery_uri(&self) -> String {
        format!("https://127.0.0.1:{}{PREFIX}", self.port)
    }

    pub(crate) fn set_blocked(&self, blocked: bool) {
        self.state
            .lock()
            .expect("announcement observation lock")
            .blocked = blocked;
    }

    pub(crate) fn observations(&self) -> BTreeMap<String, AnnouncementObservation> {
        self.state
            .lock()
            .expect("announcement observation lock")
            .endpoints
            .clone()
    }

    pub(crate) fn stop(&mut self) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|_| anyhow!("announcement proxy thread panicked"))??;
        }
        Ok(())
    }
}

impl Drop for AnnouncementProxy {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

async fn forward(
    request: Request<Incoming>,
    client: reqwest::Client,
    target: String,
    peer: std::net::IpAddr,
    state: Arc<Mutex<State>>,
) -> Result<Response<Body>, std::convert::Infallible> {
    let (parts, body) = request.into_parts();
    let status = if parts.uri.path().strip_prefix(PREFIX) != Some(ANNOUNCE_PATH) {
        StatusCode::NOT_FOUND
    } else {
        match to_bytes(Body::new(body), 259).await {
            Ok(body) => {
                let endpoint = std::str::from_utf8(&body)
                    .ok()
                    .and_then(|body| body.parse::<novarocks_cluster_types::RpcEndpoint>().ok())
                    .map(|endpoint| endpoint.to_string());
                let blocked = state.lock().expect("announcement observation lock").blocked;
                let mut request = client
                    .request(parts.method, target)
                    .header("x-forwarded-for", peer.to_string())
                    .body(body);
                for key in [
                    header::CONTENT_TYPE.as_str(),
                    INTERNAL_ANNOUNCE_BEARER_HEADER,
                ] {
                    for value in parts.headers.get_all(key) {
                        request = request.header(key, value);
                    }
                }
                let started = Instant::now();
                let status = if blocked {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    request
                        .send()
                        .await
                        .map(|response| response.status())
                        .unwrap_or(StatusCode::BAD_GATEWAY)
                };
                if let Some(endpoint) = endpoint {
                    let mut state = state.lock().expect("announcement observation lock");
                    let observation = state.endpoints.entry(endpoint).or_default();
                    observation.last_status = Some(status.as_u16());
                    if status == StatusCode::NO_CONTENT {
                        observation.accepted += 1;
                        observation.last_accepted_request_at = Some(started);
                    } else if blocked {
                        observation.refused_by_proxy += 1;
                    }
                }
                status
            }
            Err(_) => StatusCode::BAD_REQUEST,
        }
    };
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    Ok(response)
}
