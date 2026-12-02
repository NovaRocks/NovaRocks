// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Transparent private REST forwarding with a bounded, credential-free audit.
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::StatusCode,
    response::Response,
};
use serde::Serialize;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct RecordedRestRequest {
    pub method: String,
    pub path_and_query: String,
}
#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RestTransportFailure {
    Timeout,
    Connect,
    Body,
    Decode,
    Request,
    Other,
}

impl RestTransportFailure {
    /// Project only safe categories. HTTP client errors can contain URLs.
    pub fn classify(error: &reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Timeout
        } else if error.is_connect() {
            Self::Connect
        } else if error.is_body() {
            Self::Body
        } else if error.is_decode() {
            Self::Decode
        } else if error.is_request() || error.is_builder() || error.is_redirect() {
            Self::Request
        } else {
            Self::Other
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(tag = "stage", rename_all = "snake_case")]
pub enum RestForwardingOutcome {
    Pending,
    RequestBodyRejected,
    UpstreamSendFailed {
        elapsed_ms: u64,
        failure: RestTransportFailure,
    },
    UpstreamBodyFailed {
        upstream_status: u16,
        headers_ms: u64,
        elapsed_ms: u64,
        failure: RestTransportFailure,
    },
    UpstreamCompleted {
        upstream_status: u16,
        headers_ms: u64,
        elapsed_ms: u64,
    },
}

/// Safe diagnostic projection. The ordinal joins the separate local request
/// audit without copying its route, query, headers, or either payload.
#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
pub struct RecordedRestForwarding {
    pub request_ordinal: usize,
    pub outcome: RestForwardingOutcome,
}

struct AuditedRequest {
    request: RecordedRestRequest,
    outcome: RestForwardingOutcome,
}

#[derive(Default)]
struct Audit {
    requests: Vec<AuditedRequest>,
    overflow: bool,
}
struct ProxyState {
    upstream: String,
    client: reqwest::Client,
    audit: Mutex<Audit>,
}
pub struct RecordingRestCatalog {
    uri: String,
    state: Arc<ProxyState>,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<Result<()>>>,
}
impl RecordingRestCatalog {
    pub fn start(upstream: &str) -> Result<Self> {
        ensure!(
            upstream.starts_with("http://127.0.0.1:") || upstream.starts_with("http://localhost:"),
            "recording REST proxy requires a private loopback upstream"
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let uri = format!("http://{}", listener.local_addr()?);
        let state = Arc::new(ProxyState {
            upstream: upstream.trim_end_matches('/').into(),
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(30))
                .build()?,
            audit: Mutex::new(Audit::default()),
        });
        let (stop, closed) = oneshot::channel();
        let serving = state.clone();
        let thread = std::thread::Builder::new()
            .name("recording-rest-catalog".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()?;
                runtime.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)?;
                    axum::serve(
                        listener,
                        Router::new().fallback(forward).with_state(serving),
                    )
                    .with_graceful_shutdown(async {
                        let _ = closed.await;
                    })
                    .await
                    .context("serve recording REST proxy")
                })
            })?;
        Ok(Self {
            uri,
            state,
            stop: Some(stop),
            thread: Some(thread),
        })
    }
    pub fn uri(&self) -> &str {
        &self.uri
    }
    pub fn requests(&self) -> Result<Vec<RecordedRestRequest>> {
        let audit = self
            .state
            .audit
            .lock()
            .map_err(|_| anyhow::anyhow!("REST audit lock poisoned"))?;
        ensure!(
            !audit.overflow,
            "REST request audit exceeded its declared bound"
        );
        Ok(audit
            .requests
            .iter()
            .map(|entry| entry.request.clone())
            .collect())
    }

    pub fn forwarding_observations(&self) -> Result<Vec<RecordedRestForwarding>> {
        let audit = self
            .state
            .audit
            .lock()
            .map_err(|_| anyhow::anyhow!("REST audit lock poisoned"))?;
        ensure!(
            !audit.overflow,
            "REST request audit exceeded its declared bound"
        );
        Ok(audit
            .requests
            .iter()
            .enumerate()
            .map(|(request_ordinal, entry)| RecordedRestForwarding {
                request_ordinal,
                outcome: entry.outcome,
            })
            .collect())
    }
    pub fn shutdown(&mut self) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|_| anyhow::anyhow!("recording REST proxy panicked"))??;
        }
        Ok(())
    }
}
impl Drop for RecordingRestCatalog {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}
async fn forward(
    State(state): State<Arc<ProxyState>>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (parts, body) = request.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map(|v| v.as_str())
        .unwrap_or("/");
    let ordinal = {
        let mut audit = state
            .audit
            .lock()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if audit.requests.len() < 32768 && path.len() <= 4096 {
            let index = audit.requests.len();
            audit.requests.push(AuditedRequest {
                request: RecordedRestRequest {
                    method: parts.method.to_string(),
                    path_and_query: path.into(),
                },
                outcome: RestForwardingOutcome::Pending,
            });
            Some(index)
        } else {
            audit.overflow = true;
            None
        }
    };
    let bytes = to_bytes(body, 16 * 1024 * 1024).await.map_err(|_| {
        record_outcome(&state, ordinal, RestForwardingOutcome::RequestBodyRejected);
        StatusCode::PAYLOAD_TOO_LARGE
    })?;
    let mut outgoing = state
        .client
        .request(parts.method, format!("{}{path}", state.upstream));
    for (name, value) in &parts.headers {
        if !matches!(
            name.as_str(),
            "host" | "connection" | "transfer-encoding" | "content-length"
        ) {
            outgoing = outgoing.header(name, value);
        }
    }
    let started = Instant::now();
    let upstream = outgoing.body(bytes).send().await.map_err(|error| {
        record_outcome(
            &state,
            ordinal,
            RestForwardingOutcome::UpstreamSendFailed {
                elapsed_ms: elapsed_millis(started),
                failure: RestTransportFailure::classify(&error),
            },
        );
        StatusCode::BAD_GATEWAY
    })?;
    let status = upstream.status();
    let headers_ms = elapsed_millis(started);
    let headers = upstream.headers().clone();
    let body = upstream.bytes().await.map_err(|error| {
        record_outcome(
            &state,
            ordinal,
            RestForwardingOutcome::UpstreamBodyFailed {
                upstream_status: status.as_u16(),
                headers_ms,
                elapsed_ms: elapsed_millis(started),
                failure: RestTransportFailure::classify(&error),
            },
        );
        StatusCode::BAD_GATEWAY
    })?;
    record_outcome(
        &state,
        ordinal,
        RestForwardingOutcome::UpstreamCompleted {
            upstream_status: status.as_u16(),
            headers_ms,
            elapsed_ms: elapsed_millis(started),
        },
    );
    let mut response = Response::builder().status(status);
    for (name, value) in &headers {
        if !matches!(
            name.as_str(),
            "connection" | "transfer-encoding" | "content-length"
        ) {
            response = response.header(name, value);
        }
    }
    response
        .body(Body::from(body))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

fn elapsed_millis(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn record_outcome(state: &ProxyState, ordinal: Option<usize>, outcome: RestForwardingOutcome) {
    // A poison remains a typed audit failure at the read API. Evidence
    // recording must not change an already observed HTTP response.
    if let Some(ordinal) = ordinal
        && let Ok(mut audit) = state.audit.lock()
    {
        audit.requests[ordinal].outcome = outcome;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    type Probe = (
        StatusCode,
        String,
        Vec<RecordedRestRequest>,
        Vec<RecordedRestForwarding>,
    );

    fn forwarding_probe(reply: &'static [u8]) -> Result<Probe> {
        use std::io::{Read, Write};
        let upstream = std::net::TcpListener::bind("127.0.0.1:0")?;
        upstream.set_nonblocking(true)?;
        let uri = format!("http://{}", upstream.local_addr()?);
        let worker = std::thread::spawn(move || -> Result<()> {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            let mut stream = loop {
                match upstream.accept() {
                    Ok((stream, _)) => break stream,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        ensure!(
                            std::time::Instant::now() < deadline,
                            "upstream never accepted a proxy request"
                        );
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(e) => return Err(e.into()),
                }
            };
            stream.set_nonblocking(false)?;
            stream.set_read_timeout(Some(Duration::from_secs(3)))?;
            stream.set_write_timeout(Some(Duration::from_secs(3)))?;
            let mut request = Vec::new();
            let mut byte = [0];
            while !request.ends_with(b"\r\n\r\n") {
                ensure!(request.len() < 8192, "upstream headers exceed test bound");
                stream.read_exact(&mut byte)?;
                request.push(byte[0]);
            }
            ensure!(
                String::from_utf8(request)?
                    .starts_with("POST /v1/namespaces/ns/tables/mv?snapshots=refs HTTP/1.1"),
                "proxy changed original method or query"
            );
            let mut body = [0; 2];
            stream.read_exact(&mut body)?;
            ensure!(&body == b"{}", "proxy changed request body");
            stream.write_all(reply)?;
            Ok(())
        });
        let mut proxy = None;
        let primary = (|| -> Result<_> {
            proxy = Some(RecordingRestCatalog::start(&uri)?);
            let current = proxy.as_ref().context("proxy missing")?;
            let response = reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()?
                .post(format!(
                    "{}/v1/namespaces/ns/tables/mv?snapshots=refs",
                    current.uri()
                ))
                .body("{}")
                .send()?;
            Ok((
                response.status(),
                response.text()?,
                current.requests()?,
                current.forwarding_observations()?,
            ))
        })();
        let cleanup = proxy
            .as_mut()
            .map(RecordingRestCatalog::shutdown)
            .transpose();
        let joined = worker
            .join()
            .map_err(|_| anyhow::anyhow!("recording upstream actor panicked"));
        // Join the bounded original actor on failure as well as success.
        cleanup?;
        joined??;
        primary
    }

    #[test]
    fn rest_recording_retains_query_and_forwards_original_method_body_and_status() -> Result<()> {
        let (status, body, audit, forwarding) = forwarding_probe(
            b"HTTP/1.1 201 Created\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        )?;
        ensure!(
            status.as_u16() == 201 && body == "{}",
            "proxy changed upstream response"
        );
        assert_eq!(
            audit,
            vec![RecordedRestRequest {
                method: "POST".into(),
                path_and_query: "/v1/namespaces/ns/tables/mv?snapshots=refs".into()
            }]
        );
        assert!(matches!(forwarding.as_slice(), [RecordedRestForwarding {
            request_ordinal: 0,
            outcome: RestForwardingOutcome::UpstreamCompleted { upstream_status: 201, headers_ms, elapsed_ms },
        }] if headers_ms <= elapsed_ms));
        Ok(())
    }

    #[test]
    fn real_upstream_502_and_synthetic_body_502_have_distinct_audits() -> Result<()> {
        let (status, _, _, genuine) = forwarding_probe(
            b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )?;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(matches!(
            genuine.as_slice(),
            [RecordedRestForwarding {
                request_ordinal: 0,
                outcome: RestForwardingOutcome::UpstreamCompleted {
                    upstream_status: 502,
                    ..
                },
            }]
        ));
        let (status, _, _, truncated) = forwarding_probe(
            b"HTTP/1.1 201 Created\r\nContent-Length: 20\r\nConnection: close\r\n\r\n{}",
        )?;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(matches!(truncated.as_slice(), [RecordedRestForwarding {
            request_ordinal: 0,
            outcome: RestForwardingOutcome::UpstreamBodyFailed { upstream_status: 201, headers_ms, elapsed_ms, .. },
        }] if headers_ms <= elapsed_ms));
        Ok(())
    }

    #[test]
    fn upstream_send_failure_audit_does_not_copy_the_url() -> Result<()> {
        let mut proxy = RecordingRestCatalog::start("http://127.0.0.1:invalid-port")?;
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()?;
        let response = client
            .get(format!("{}/private?test-token=do-not-copy", proxy.uri()))
            .send()?;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let observations = proxy.forwarding_observations()?;
        assert!(matches!(
            observations.as_slice(),
            [RecordedRestForwarding {
                request_ordinal: 0,
                outcome: RestForwardingOutcome::UpstreamSendFailed {
                    failure: RestTransportFailure::Request,
                    ..
                },
            }]
        ));
        let serialized = serde_json::to_string(&observations)?;
        assert!(!serialized.contains("private"));
        assert!(!serialized.contains("invalid-port"));
        assert!(!serialized.contains("do-not-copy"));
        proxy.shutdown()
    }
}
