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

//! Loopback transport fault for the actual signed object write. The selected
//! successful operation exits upstream before its downstream connection is
//! dropped, so any retry or HTTP refusal still belongs to the real clients.

use anyhow::{Context, Result, ensure};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use reqwest::{Client, Url};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io;
use std::net::{Ipv4Addr, TcpListener};
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context as PollContext, Poll};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinSet;
use tokio_stream::{Stream, StreamExt};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum S3Operation {
    Put,
    Initiate,
    Part,
    Complete,
    Abort,
    DeleteObjects,
    Delete,
    Head,
    Get,
    Other,
}

#[derive(Clone, Debug)]
pub enum AckTarget {
    Object(String),
    /// Select one path from a private table's data prefix on first receipt.
    /// All subsequent matching is against that exact path.
    NextObjectUnder(String),
}

struct AckLoss {
    operation: S3Operation,
    target: AckTarget,
    dropped: bool,
    every_put: bool,
    omit_readback_etag: bool,
    readback_etag: Option<HeaderValue>,
    pause: Option<(ReadbackPause, Arc<PausedResponse>)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadbackPause {
    BeforeHead,
    AfterHead,
}

#[derive(Default)]
struct PausedResponse {
    reached: Mutex<Option<String>>,
    observed: Condvar,
    resumed: Notify,
}

pub struct S3WritePause(Arc<PausedResponse>);

impl S3WritePause {
    pub fn wait_for_object(&self, timeout: Duration) -> Result<String> {
        let reached = self.0.reached.lock().expect("S3 response pause lock");
        let (reached, _) = self
            .0
            .observed
            .wait_timeout_while(reached, timeout, |path| path.is_none())
            .expect("S3 response pause lock");
        reached
            .clone()
            .context("exact MinIO write did not reach its selected response pause")
    }
}

impl Drop for S3WritePause {
    fn drop(&mut self) {
        self.0.resumed.notify_one();
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct S3WriteEvent {
    pub object_path: String,
    pub operation: S3Operation,
    pub upload_id_sha256: Option<String>,
    pub part_number: Option<u32>,
    pub condition_if_none_match_star: bool,
    pub write_length: Option<u64>,
    pub write_sha256: Option<String>,
    pub readback_length: Option<u64>,
    pub readback_sha256: Option<String>,
    pub readback_if_match: Option<String>,
    pub readback_head_etag: Option<String>,
    pub readback_matches_head_etag: bool,
    pub attempt: u64,
    pub status: Option<u16>,
    pub xml_code: Option<String>,
    pub upstream_response_complete: bool,
    pub downstream_response_dropped: bool,
    /// Exact warehouse locations from path-style and virtual-host DeleteObjects.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub delete_objects: Vec<String>,
    pub refused_before_forwarding: bool,
    pub response_pause: Option<ReadbackPause>,
}

impl S3WriteEvent {
    /// Convert the observed HTTP path to a warehouse location. The storage
    /// client will encode the literal object key again when signing a request.
    pub fn object_location(path: &str) -> Result<String> {
        let raw = path.strip_prefix('/').context("missing bucket path")?;
        let key = percent_encoding::percent_decode_str(raw).decode_utf8()?;
        Ok(format!("s3://{key}"))
    }

    /// Matches the request's exact path-style S3 object, before considering its outcome.
    pub fn requested_get_for(&self, location: &str) -> bool {
        let Some(object) = location.strip_prefix("s3://") else {
            return false;
        };
        self.operation == S3Operation::Get
            && self
                .object_path
                .strip_prefix('/')
                .is_some_and(|path| percent_encoding::percent_decode_str(path).eq(object.bytes()))
    }

    /// Matches an Iceberg data location against a completed path-style S3 read.
    pub fn completed_get_for(&self, location: &str) -> bool {
        self.requested_get_for(location)
            && self.upstream_response_complete
            && !self.downstream_response_dropped
            && self
                .status
                .is_some_and(|status| (200..300).contains(&status))
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct S3WriteProxyExit {
    pub accepted_connections: u64,
    pub exited_connections: u64,
    pub events: Vec<S3WriteEvent>,
}

type AttemptKey = (S3Operation, String, Option<String>, Option<u32>);

struct RecordedRequest {
    shared: Arc<Shared>,
    event: Option<S3WriteEvent>,
}

impl Drop for RecordedRequest {
    fn drop(&mut self) {
        if let Some(event) = self.event.take() {
            self.shared
                .observations
                .lock()
                .expect("S3 write observation lock")
                .events
                .push(event);
        }
    }
}

/// Observe the body while forwarding it. Hyper may stop polling after a
/// successful fixed-length response, so count that framing boundary too.
struct ObservedReadBody {
    upstream: Pin<Box<dyn Stream<Item = std::result::Result<Bytes, reqwest::Error>> + Send>>,
    recorded: RecordedRequest,
    length: Option<u64>,
    size: u64,
    digest: Sha256,
}

impl ObservedReadBody {
    fn record_complete(&mut self) {
        if let Some(event) = self.recorded.event.as_mut() {
            event.upstream_response_complete = true;
            event.readback_length = Some(self.size);
            event.readback_sha256 = Some(format!("{:x}", self.digest.clone().finalize()));
        }
    }
}

impl Stream for ObservedReadBody {
    type Item = std::result::Result<Bytes, reqwest::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut PollContext<'_>) -> Poll<Option<Self::Item>> {
        let result = self.upstream.as_mut().poll_next(cx);
        match &result {
            Poll::Ready(Some(Ok(chunk))) => {
                self.size += chunk.len() as u64;
                self.digest.update(chunk);
                if self.length == Some(self.size) {
                    self.record_complete();
                }
            }
            Poll::Ready(None) if self.length.is_none_or(|length| length == self.size) => {
                self.record_complete();
            }
            Poll::Ready(Some(Err(_))) => {
                if let Some(event) = self.recorded.event.as_mut() {
                    event.upstream_response_complete = false;
                    event.readback_length = None;
                    event.readback_sha256 = None;
                }
            }
            _ => {}
        }
        result
    }
}

#[derive(Default)]
struct Observations {
    ack_loss: Option<AckLoss>,
    deny_delete: Option<std::collections::BTreeSet<String>>,
    attempts: BTreeMap<AttemptKey, u64>,
    events: Vec<S3WriteEvent>,
}

struct Shared {
    upstream: Url,
    oss_bucket: Option<String>,
    client: Client,
    observations: Mutex<Observations>,
}

pub struct S3WriteFault {
    endpoint: String,
    shared: Arc<Shared>,
    stop: Option<oneshot::Sender<()>>,
    worker: Option<JoinHandle<Result<(u64, u64)>>>,
}

impl S3WriteFault {
    pub fn start(upstream: &str, timeout: Duration) -> Result<Self> {
        let upstream =
            Url::parse(upstream).map_err(|_| anyhow::anyhow!("invalid MinIO endpoint"))?;
        ensure!(
            upstream.scheme() == "http"
                && matches!(upstream.host_str(), Some("127.0.0.1" | "localhost"))
                && upstream.username().is_empty()
                && upstream.password().is_none()
                && upstream.path() == "/"
                && upstream.query().is_none()
                && upstream.fragment().is_none(),
            "S3 write proxy requires the original loopback HTTP endpoint"
        );
        Self::bind(upstream, None, timeout)
    }

    /// The original role signs virtual-host requests. Only the loopback hop
    /// uses HTTP. Forward the original authority and target over HTTPS.
    pub fn start_oss(bucket: &str, region: &str, timeout: Duration) -> Result<Self> {
        let origin = oss_origin(bucket, region)?;
        Self::bind(origin, Some(bucket.to_owned()), timeout)
    }

    fn bind(upstream: Url, oss_bucket: Option<String>, timeout: Duration) -> Result<Self> {
        ensure!(
            !timeout.is_zero(),
            "S3 write proxy requires a positive timeout"
        );
        let shared = Arc::new(Shared {
            upstream,
            oss_bucket,
            client: Client::builder()
                .http1_only()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .no_gzip()
                .no_brotli()
                .no_deflate()
                .no_zstd()
                .timeout(timeout)
                .build()
                .context("build S3 write proxy HTTP client")?,
            observations: Mutex::new(Observations::default()),
        });
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (stop, stopped) = oneshot::channel();
        let owner = shared.clone();
        let worker = thread::Builder::new()
            .name("minio-write-fault-proxy".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(run(listener, owner, stopped))
            })
            .context("start MinIO write proxy listener owner")?;
        Ok(Self {
            endpoint,
            shared,
            stop: Some(stop),
            worker: Some(worker),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn arm_ack_loss(&self, operation: S3Operation, target: AckTarget) -> Result<()> {
        self.arm(operation, target, false, false, None)
    }

    pub fn arm_repeated_put_ack_loss(
        &self,
        target: AckTarget,
        pause: Option<ReadbackPause>,
        omit_readback_etag: bool,
    ) -> Result<Option<S3WritePause>> {
        let pause = pause.map(|phase| (phase, Arc::new(PausedResponse::default())));
        self.arm(
            S3Operation::Put,
            target,
            true,
            omit_readback_etag,
            pause.clone(),
        )?;
        Ok(pause.map(|(_, handle)| S3WritePause(handle)))
    }

    fn arm(
        &self,
        operation: S3Operation,
        target: AckTarget,
        every_put: bool,
        omit_readback_etag: bool,
        pause: Option<(ReadbackPause, Arc<PausedResponse>)>,
    ) -> Result<()> {
        ensure!(
            matches!(operation, S3Operation::Put | S3Operation::Complete),
            "only single PUT and multipart Complete acknowledge creation"
        );
        let mut observed = self
            .shared
            .observations
            .lock()
            .expect("S3 write observation lock");
        ensure!(
            observed.ack_loss.as_ref().is_none_or(|fault| fault.dropped),
            "the prior S3 ACK fault is still armed"
        );
        observed.ack_loss = Some(AckLoss {
            operation,
            target,
            dropped: false,
            every_put,
            omit_readback_etag,
            readback_etag: None,
            pause,
        });
        Ok(())
    }

    /// Refuse just one real batch containing at least two preselected objects.
    pub fn deny_delete_batch(&self, locations: std::collections::BTreeSet<String>) -> Result<()> {
        ensure!(
            locations.len() >= 2 && locations.iter().all(|s| s.starts_with("s3://")),
            "select at least two exact S3 locations"
        );
        let mut observed = self
            .shared
            .observations
            .lock()
            .expect("S3 write observation lock");
        ensure!(
            observed.deny_delete.is_none(),
            "a delete fault is already armed"
        );
        observed.deny_delete = Some(locations);
        Ok(())
    }

    pub fn clear_delete_fault(&self) {
        self.shared
            .observations
            .lock()
            .expect("S3 write observation lock")
            .deny_delete = None;
    }

    pub fn events(&self) -> Vec<S3WriteEvent> {
        self.shared
            .observations
            .lock()
            .expect("S3 write observation lock")
            .events
            .clone()
    }

    pub fn shutdown(&mut self) -> Result<S3WriteProxyExit> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let worker = self
            .worker
            .take()
            .context("S3 write proxy already exited")?;
        let (accepted_connections, exited_connections) = worker
            .join()
            .map_err(|_| anyhow::anyhow!("S3 write proxy worker panicked"))??;
        ensure!(
            accepted_connections == exited_connections,
            "S3 write proxy retained a connection after shutdown"
        );
        Ok(S3WriteProxyExit {
            accepted_connections,
            exited_connections,
            events: self.events(),
        })
    }
}

impl Drop for S3WriteFault {
    fn drop(&mut self) {
        if self.worker.is_some() {
            let _ = self.shutdown();
        }
    }
}

async fn run(
    listener: TcpListener,
    shared: Arc<Shared>,
    mut stop: oneshot::Receiver<()>,
) -> Result<(u64, u64)> {
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let (closing, _) = watch::channel(false);
    let mut connections = JoinSet::new();
    let mut accepted = 0;
    let mut exited = 0;
    loop {
        tokio::select! {
            biased;
            _ = &mut stop => break,
            result = connections.join_next(), if !connections.is_empty() => {
                result.expect("nonempty connection set").context("S3 write proxy connection panicked")?;
                exited += 1;
            }
            result = listener.accept() => {
                let (stream, _) = result?;
                accepted += 1;
                let shared = shared.clone();
                let mut shutdown = closing.subscribe();
                connections.spawn(async move {
                    let service = service_fn(move |request| forward(shared.clone(), request));
                    let connection = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service);
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => {}
                        _ = shutdown.changed() => {}
                    }
                });
            }
        }
    }
    drop(listener);
    let _ = closing.send(true);
    while let Some(result) = connections.join_next().await {
        result.context("S3 write proxy connection panicked during shutdown")?;
        exited += 1;
    }
    Ok((accepted, exited))
}

fn classify(method: &Method, url: &Url) -> (S3Operation, Option<String>, Option<u32>) {
    let mut uploads = false;
    let mut delete = false;
    let mut upload = None;
    let mut part = None;
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "uploads" => uploads = true,
            "delete" if value.is_empty() => delete = true,
            "uploadId" => upload = Some(hash_upload(&value)),
            "partNumber" => part = value.parse().ok(),
            _ => {}
        }
    }
    let operation = match (method, uploads, upload.is_some(), part.is_some()) {
        (&Method::PUT, _, true, true) => S3Operation::Part,
        (&Method::PUT, _, _, _) => S3Operation::Put,
        (&Method::POST, true, _, _) => S3Operation::Initiate,
        (&Method::POST, _, true, _) => S3Operation::Complete,
        (&Method::POST, false, false, false) if delete => S3Operation::DeleteObjects,
        (&Method::DELETE, _, true, _) => S3Operation::Abort,
        (&Method::DELETE, _, _, _) => S3Operation::Delete,
        (&Method::HEAD, _, _, _) => S3Operation::Head,
        (&Method::GET, _, _, _) => S3Operation::Get,
        _ => S3Operation::Other,
    };
    (operation, upload, part)
}

fn hash_upload(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

fn xml_value<'a>(bytes: &'a [u8], name: &str) -> Option<&'a str> {
    let text = std::str::from_utf8(bytes).ok()?;
    let (_, tail) = text.split_once(&format!("<{name}>"))?;
    let (value, _) = tail.split_once(&format!("</{name}>"))?;
    Some(value)
}

fn remove_hop_headers(headers: &mut HeaderMap) {
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "transfer-encoding",
        "te",
        "trailer",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

fn transport_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionAborted,
        "S3 write proxy response unavailable",
    )
}

async fn pause_response(
    event: &mut S3WriteEvent,
    phase: ReadbackPause,
    pause: Arc<PausedResponse>,
) {
    event.response_pause = Some(phase);
    *pause.reached.lock().expect("S3 response pause lock") = Some(event.object_path.clone());
    pause.observed.notify_all();
    pause.resumed.notified().await;
}

pub(crate) fn oss_origin(bucket: &str, region: &str) -> Result<Url> {
    ensure!(
        [bucket, region].iter().all(|s| !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')),
        "invalid OSS bucket or region"
    );
    Ok(Url::parse(&format!(
        "https://{bucket}.oss-{region}-internal.aliyuncs.com"
    ))?)
}

pub(crate) fn observed_path(
    upstream: &Url,
    oss_bucket: Option<&str>,
    uri: &http::Uri,
    headers: &HeaderMap,
) -> io::Result<String> {
    let Some(bucket) = oss_bucket else {
        return Ok(uri.path().to_owned());
    };
    let host = upstream.host_str().ok_or_else(transport_error)?;
    if uri.authority().map(|value| value.as_str()) != Some(host)
        || headers.get(header::HOST).and_then(|h| h.to_str().ok()) != Some(host)
    {
        return Err(transport_error());
    }
    // Only the event uses path-style addressing. Forward the signed URI unchanged.
    Ok(format!("/{bucket}{}", uri.path()))
}

async fn forward(shared: Arc<Shared>, request: Request<Incoming>) -> io::Result<Response<Body>> {
    let (mut parts, incoming) = request.into_parts();
    let path = observed_path(
        &shared.upstream,
        shared.oss_bucket.as_deref(),
        &parts.uri,
        &parts.headers,
    )?;
    let origin = shared.upstream.as_str().trim_end_matches('/');
    let url = Url::parse(&format!(
        "{origin}{}",
        parts.uri.path_and_query().ok_or_else(transport_error)?
    ))
    .map_err(|_| transport_error())?;
    let (operation, upload, part) = classify(&parts.method, &url);
    let conditional = parts
        .headers
        .get(header::IF_NONE_MATCH)
        .is_some_and(|value| value == "*");
    let (attempt, readback_matches_head_etag, pause_before_head) = {
        let mut observed = shared
            .observations
            .lock()
            .expect("S3 write observation lock");
        if let Some(fault) = &mut observed.ack_loss
            && fault.operation == operation
            && matches!(&fault.target, AckTarget::NextObjectUnder(prefix) if path.starts_with(prefix))
        {
            fault.target = AckTarget::Object(path.clone());
        }
        let readback_matches_head_etag = operation == S3Operation::Get
            && observed.ack_loss.as_ref().is_some_and(|fault| {
                matches!(&fault.target, AckTarget::Object(target) if *target == path)
                    && fault
                        .readback_etag
                        .as_ref()
                        .is_some_and(|etag| parts.headers.get(header::IF_MATCH) == Some(etag))
            });
        let pause = observed.ack_loss.as_mut().and_then(|fault| {
            if operation == S3Operation::Head
                && fault.dropped
                && matches!(&fault.target, AckTarget::Object(target) if *target == path)
                && matches!(&fault.pause, Some((ReadbackPause::BeforeHead, _)))
            {
                fault.pause.take()
            } else {
                None
            }
        });
        let attempt = observed
            .attempts
            .entry((operation, path.clone(), upload.clone(), part))
            .or_default();
        *attempt += 1;
        (*attempt, readback_matches_head_etag, pause)
    };
    let mut recorded = RecordedRequest {
        shared: Arc::clone(&shared),
        event: Some(S3WriteEvent {
            object_path: path,
            operation,
            upload_id_sha256: upload,
            part_number: part,
            condition_if_none_match_star: conditional,
            write_length: None,
            write_sha256: None,
            readback_length: None,
            readback_sha256: None,
            readback_if_match: parts
                .headers
                .get(header::IF_MATCH)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
            readback_head_etag: None,
            readback_matches_head_etag,
            attempt,
            status: None,
            xml_code: None,
            upstream_response_complete: false,
            downstream_response_dropped: false,
            delete_objects: Vec::new(),
            refused_before_forwarding: false,
            response_pause: None,
        }),
    };
    if let Some((phase, pause)) = pause_before_head {
        pause_response(
            recorded.event.as_mut().expect("S3 request event is owned"),
            phase,
            pause,
        )
        .await;
    }
    let has_body = parts.headers.contains_key(header::TRANSFER_ENCODING)
        || parts
            .headers
            .get(header::CONTENT_LENGTH)
            .is_some_and(|length| length != "0");
    remove_hop_headers(&mut parts.headers);
    let mut upstream = shared
        .client
        .request(parts.method, url)
        .headers(parts.headers);
    let payload = Arc::new(Mutex::new((0_u64, Sha256::new())));
    if operation == S3Operation::DeleteObjects {
        // The connector sends at most 1,000 keys of 1,024 bytes each.
        // Allow XML entity expansion and per-object tags in this fixture.
        let bytes = axum::body::to_bytes(Body::new(incoming), 1000 * (6 * 1024 + 128))
            .await
            .map_err(|_| transport_error())?;
        let event = recorded.event.as_mut().expect("S3 request event is owned");
        // observed_path has already bound virtual-host OSS requests to their
        // signed bucket. Only the event path is normalized.
        let bucket = event.object_path.trim_matches('/');
        if bucket.is_empty() || bucket.contains('/') {
            return Err(transport_error());
        }
        let xml = std::str::from_utf8(&bytes).map_err(|_| transport_error())?;
        for item in xml.split("<Key>").skip(1) {
            let (key, _) = item.split_once("</Key>").ok_or_else(transport_error)?;
            let key = key
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&quot;", "\"")
                .replace("&apos;", "'")
                .replace("&amp;", "&");
            event.delete_objects.push(format!("s3://{bucket}/{key}"));
        }
        let mut observed = shared
            .observations
            .lock()
            .expect("S3 write observation lock");
        if observed.deny_delete.as_ref().is_some_and(|targets| {
            targets
                .iter()
                .filter(|key| event.delete_objects.contains(key))
                .take(2)
                .count()
                == 2
        }) {
            observed.deny_delete = None;
            event.refused_before_forwarding = true;
            event.status = Some(403);
            event.xml_code = Some("AccessDenied".into());
            return Response::builder()
                .status(StatusCode::FORBIDDEN)
                .header(header::CONTENT_TYPE, "application/xml")
                .body(Body::from(
                    "<Error><Code>AccessDenied</Code><Message>Delete denied</Message></Error>",
                ))
                .map_err(|_| transport_error());
        }
        upstream = upstream.body(bytes);
    } else if has_body {
        let observe_payload = matches!(operation, S3Operation::Put | S3Operation::Part);
        let observed = Arc::clone(&payload);
        upstream = upstream.body(reqwest::Body::wrap_stream(
            Body::new(incoming).into_data_stream().map(move |chunk| {
                if observe_payload && let Ok(chunk) = &chunk {
                    let mut observed = observed.lock().expect("S3 request body observation lock");
                    observed.0 += chunk.len() as u64;
                    observed.1.update(chunk);
                }
                chunk
            }),
        ));
    }
    let sent = upstream.send().await;
    match sent {
        Ok(response) => {
            if response.status().is_success()
                && matches!(operation, S3Operation::Put | S3Operation::Part)
            {
                let payload = payload.lock().expect("S3 request body observation lock");
                let event = recorded.event.as_mut().expect("S3 request event is owned");
                event.write_length = Some(payload.0);
                event.write_sha256 = Some(format!("{:x}", payload.1.clone().finalize()));
            }
            finish_upstream(recorded, response).await
        }
        Err(_) => Err(transport_error()),
    }
}

async fn finish_upstream(
    mut recorded: RecordedRequest,
    upstream: reqwest::Response,
) -> io::Result<Response<Body>> {
    let event = recorded.event.as_mut().expect("S3 request event is owned");
    let status = upstream.status();
    event.status = Some(status.as_u16());
    let mut headers = upstream.headers().clone();
    remove_hop_headers(&mut headers);
    let body = if status.is_success() && matches!(event.operation, S3Operation::Get) {
        let length = upstream.content_length();
        Body::from_stream(ObservedReadBody {
            upstream: Box::pin(upstream.bytes_stream()),
            recorded,
            length,
            size: 0,
            digest: Sha256::new(),
        })
    } else {
        let bytes = upstream.bytes().await.map_err(|_| transport_error())?;
        event.upstream_response_complete = true;
        if !status.is_success() || event.operation == S3Operation::Complete {
            event.xml_code = xml_value(&bytes, "Code")
                .filter(|code| code.bytes().all(|byte| byte.is_ascii_alphanumeric()))
                .map(str::to_owned);
        }
        if status.is_success() && event.operation == S3Operation::Initiate {
            event.upload_id_sha256 = xml_value(&bytes, "UploadId").map(hash_upload);
        }
        let successful_write = status.is_success()
            && match event.operation {
                S3Operation::Put => true,
                S3Operation::Complete => {
                    event.xml_code.is_none()
                        && bytes
                            .windows(b"<CompleteMultipartUploadResult".len())
                            .any(|prefix| prefix == b"<CompleteMultipartUploadResult")
                }
                _ => false,
            };
        let (drop_response, pause) = {
            let mut observed = recorded
                .shared
                .observations
                .lock()
                .expect("S3 write observation lock");
            let mut drop_response = false;
            let mut pause = None;
            if let Some(fault) = &mut observed.ack_loss
                && matches!(&fault.target, AckTarget::Object(path) if *path == event.object_path)
            {
                let phase = if event.operation == fault.operation
                    && successful_write
                    && (!fault.dropped || fault.every_put)
                {
                    drop_response = true;
                    fault.dropped = true;
                    None
                } else if event.operation == S3Operation::Head
                    && fault.dropped
                    && status.is_success()
                {
                    if fault.omit_readback_etag {
                        headers.remove(header::ETAG);
                    }
                    fault.readback_etag = headers.get(header::ETAG).cloned();
                    event.readback_head_etag = fault
                        .readback_etag
                        .as_ref()
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    Some(ReadbackPause::AfterHead)
                } else {
                    None
                };
                if fault
                    .pause
                    .as_ref()
                    .is_some_and(|(configured, _)| Some(*configured) == phase)
                {
                    pause = fault.pause.take();
                }
            }
            (drop_response, pause)
        };
        if let Some((phase, pause)) = pause {
            pause_response(event, phase, pause).await;
        }
        if drop_response {
            event.downstream_response_dropped = true;
            // Hyper closes the HTTP connection on service error before it
            // sends headers or body to the original production caller.
            return Err(transport_error());
        }
        Body::from(bytes)
    };
    let mut response = Response::new(body);
    *response.status_mut() =
        StatusCode::from_u16(status.as_u16()).map_err(|_| transport_error())?;
    *response.headers_mut() = headers;
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};

    #[test]
    fn oss_events_use_the_original_signed_bucket_and_encoded_path() {
        let origin = Url::parse("https://bucket.oss-cn-beijing-internal.aliyuncs.com").unwrap();
        let host = origin.host_str().unwrap();
        let uri = format!("http://{host}/table/id%3D1/data?partNumber=2")
            .parse()
            .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, host.parse().unwrap());
        assert_eq!(
            observed_path(&origin, Some("bucket"), &uri, &headers).unwrap(),
            "/bucket/table/id%3D1/data"
        );
        let other = "http://other.example/table/data".parse().unwrap();
        assert!(observed_path(&origin, Some("bucket"), &other, &headers).is_err());
        headers.insert(header::HOST, HeaderValue::from_static("other.example"));
        assert!(observed_path(&origin, Some("bucket"), &uri, &headers).is_err());
    }

    #[test]
    fn matches_partition_object_gets_independent_of_the_response() {
        let location = "s3://bucket/path/region=west/object.parquet";
        let mut event = S3WriteEvent {
            object_path: "/bucket/path/region%3Dwest/object.parquet".into(),
            operation: S3Operation::Get,
            upload_id_sha256: None,
            part_number: None,
            condition_if_none_match_star: false,
            write_length: None,
            write_sha256: None,
            readback_length: None,
            readback_sha256: None,
            readback_if_match: None,
            readback_head_etag: None,
            readback_matches_head_etag: false,
            attempt: 1,
            status: Some(404),
            xml_code: Some("NoSuchKey".into()),
            upstream_response_complete: true,
            downstream_response_dropped: false,
            delete_objects: Vec::new(),
            refused_before_forwarding: false,
            response_pause: None,
        };
        assert!(event.requested_get_for(location));
        assert!(!event.completed_get_for(location));
        assert_eq!(
            S3WriteEvent::object_location(&event.object_path).unwrap(),
            location
        );

        event.status = Some(206);
        event.xml_code = None;
        assert!(event.completed_get_for(location));
        event.downstream_response_dropped = true;
        assert!(event.requested_get_for(location));
        assert!(!event.completed_get_for(location));

        assert!(!event.requested_get_for("s3://bucket/path/region=east/object.parquet"));
        event.object_path = "/bucket/path/region%253Dwest/object.parquet".into();
        assert!(!event.requested_get_for(location));
        let literal = "s3://bucket/path/region%3Dwest/object.parquet";
        assert!(event.requested_get_for(literal));
        assert_eq!(
            S3WriteEvent::object_location(&event.object_path).unwrap(),
            literal
        );
    }

    #[test]
    fn intercepts_the_signed_virtual_host_delete_without_reaching_oss() {
        let host = "127.0.0.1";
        let mut proxy = S3WriteFault::bind(
            Url::parse("http://127.0.0.1").unwrap(),
            Some("bucket".to_owned()),
            Duration::from_secs(5),
        )
        .unwrap();
        proxy
            .deny_delete_batch(["s3://bucket/a".into(), "s3://bucket/b".into()].into())
            .unwrap();
        let client = reqwest::blocking::Client::builder()
            .proxy(reqwest::Proxy::http(proxy.endpoint()).unwrap())
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let response=client.post(format!("http://{host}/?delete"))
            .body("<Delete><Quiet>false</Quiet><Object><Key>a</Key></Object><Object><Key>b</Key></Object></Delete>")
            .send().unwrap();
        assert_eq!(response.status(), 403);
        let events = proxy.shutdown().unwrap().events;
        assert_eq!(events.len(), 1);
        assert!(events[0].refused_before_forwarding && !events[0].upstream_response_complete);
        assert_eq!(events[0].object_path, "/bucket/");
        assert_eq!(events[0].delete_objects, ["s3://bucket/a", "s3://bucket/b"]);
    }

    #[test]
    fn refuses_exact_batch_before_forwarding_and_preserves_unmatched_xml() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let mut proxy = S3WriteFault::start(
            &format!("http://{}", listener.local_addr().unwrap()),
            Duration::from_secs(5),
        )
        .unwrap();
        let miss =
            "<Delete><Object><Key>a&amp;b</Key></Object><Object><Key>cc</Key></Object></Delete>";
        let hit = miss.replace("cc", "c");
        let upstream = thread::spawn(move || {
            let mut stream = BufReader::new(listener.accept().unwrap().0);
            let mut line = String::new();
            stream.read_line(&mut line).unwrap();
            assert_eq!(line, "POST /bucket/?delete HTTP/1.1\r\n");
            loop {
                line.clear();
                assert_ne!(stream.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            let mut bytes = vec![0; miss.len()];
            stream.read_exact(&mut bytes).unwrap();
            assert_eq!(bytes, miss.as_bytes());
            write!(
                stream.get_mut(),
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
        });
        proxy
            .deny_delete_batch(["s3://bucket/a&b".into(), "s3://bucket/c".into()].into())
            .unwrap();
        let url = format!("{}/bucket/?delete", proxy.endpoint());
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        assert_eq!(client.post(&url).body(miss).send().unwrap().status(), 200);
        upstream.join().unwrap();
        assert_eq!(client.post(&url).body(hit).send().unwrap().status(), 403);
        let events = proxy.shutdown().unwrap().events;
        assert_eq!(events.len(), 2);
        assert!(events[0].upstream_response_complete && !events[0].refused_before_forwarding);
        assert!(events[1].refused_before_forwarding && !events[1].upstream_response_complete);
        assert_eq!(
            events[1].delete_objects,
            ["s3://bucket/a&b", "s3://bucket/c"]
        );
        assert_eq!(
            classify(
                &Method::DELETE,
                &Url::parse("http://fixture/bucket/key?uploadId=x").unwrap()
            )
            .0,
            S3Operation::Abort
        );
    }

    #[test]
    fn reports_real_upstream_success_before_dropping_the_exact_response() {
        let upstream = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let origin = format!("http://{}", upstream.local_addr().unwrap());
        let upstream_thread = thread::spawn(move || {
            for status in [200, 412] {
                let (stream, _) = upstream.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut stream = BufReader::new(stream);
                let mut request = String::new();
                loop {
                    let mut line = String::new();
                    assert_ne!(stream.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    request.push_str(&line);
                }
                let request = request.to_ascii_lowercase();
                assert!(request.starts_with("put /bucket/object%20name?fixture=%2f http/1.1\r\n"));
                assert!(request.contains("\r\nhost: signed-host.test\r\n"));
                assert!(request.contains("\r\nif-none-match: *\r\n"));
                assert!(request.contains("\r\ncontent-length: 7\r\n"));
                let mut body = [0; 7];
                stream.read_exact(&mut body).unwrap();
                assert_eq!(&body, b"content");
                let body = if status == 200 {
                    ""
                } else {
                    "<Error><Code>PreconditionFailed</Code></Error>"
                };
                write!(stream.get_mut(), "HTTP/1.1 {status} Fixture\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        let mut proxy = S3WriteFault::start(&origin, Duration::from_secs(5)).unwrap();
        proxy
            .arm_ack_loss(
                S3Operation::Put,
                AckTarget::Object("/bucket/object%20name".into()),
            )
            .unwrap();
        let client = reqwest::blocking::Client::builder()
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let send = || {
            client
                .put(format!(
                    "{}/bucket/object%20name?fixture=%2F",
                    proxy.endpoint()
                ))
                .header(header::HOST, "signed-host.test")
                .header(header::IF_NONE_MATCH, "*")
                .body("content")
                .send()
        };
        assert!(send().is_err());
        let response = send().unwrap();
        assert_eq!(response.status(), 412);
        assert!(response.text().unwrap().contains("PreconditionFailed"));
        upstream_thread.join().unwrap();
        let exit = proxy.shutdown().unwrap();
        assert_eq!(exit.accepted_connections, 2);
        assert_eq!(exit.accepted_connections, exit.exited_connections);
        assert_eq!(exit.events.len(), 2);
        assert_eq!(exit.events[0].status, Some(200));
        assert_eq!(exit.events[0].write_length, Some(7));
        assert_eq!(
            exit.events[0].write_sha256,
            Some(format!("{:x}", Sha256::digest(b"content")))
        );
        assert!(exit.events[0].upstream_response_complete);
        assert!(exit.events[0].downstream_response_dropped);
        assert_eq!(exit.events[1].status, Some(412));
        assert_eq!(
            exit.events[1].xml_code.as_deref(),
            Some("PreconditionFailed")
        );
        assert_eq!(exit.events[1].attempt, 2);
        assert!(!exit.events[1].downstream_response_dropped);
    }

    #[test]
    fn persistent_loss_drops_only_the_selected_put_and_preserves_exact_reads() {
        let upstream = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let origin = format!("http://{}", upstream.local_addr().unwrap());
        let upstream_thread = thread::spawn(move || {
            for (verb, path, body) in [
                ("PUT", "/bucket/target", ""),
                ("PUT", "/bucket/untouched", ""),
                ("PUT", "/bucket/target", ""),
                ("HEAD", "/bucket/target", ""),
                ("GET", "/bucket/target", "original"),
            ] {
                let (stream, _) = upstream.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                assert_ne!(stream.read_line(&mut line).unwrap(), 0);
                assert_eq!(line, format!("{verb} {path} HTTP/1.1\r\n"));
                let mut condition = None;
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("if-match")
                    {
                        condition = Some(value.trim().to_owned());
                    }
                }
                if verb == "PUT" {
                    let mut payload = [0; 8];
                    stream.read_exact(&mut payload).unwrap();
                    assert_eq!(&payload, b"original");
                }
                if verb == "GET" {
                    assert_eq!(condition.as_deref(), Some("\"stored-etag\""));
                }
                write!(stream.get_mut(), "HTTP/1.1 200 OK\r\nConnection: close\r\nETag: \"stored-etag\"\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        let mut proxy = S3WriteFault::start(&origin, Duration::from_secs(5)).unwrap();
        proxy
            .arm_repeated_put_ack_loss(AckTarget::NextObjectUnder("/bucket/".into()), None, false)
            .unwrap();
        let client = reqwest::blocking::Client::builder()
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let target = format!("{}/bucket/target", proxy.endpoint());
        assert!(client.put(&target).body("original").send().is_err());
        assert_eq!(
            client
                .put(format!("{}/bucket/untouched", proxy.endpoint()))
                .body("original")
                .send()
                .unwrap()
                .status(),
            200
        );
        assert!(client.put(&target).body("original").send().is_err());
        let head = client.head(&target).send().unwrap();
        let etag = &head.headers()[header::ETAG];
        let body = client
            .get(&target)
            .header(header::IF_MATCH, etag)
            .send()
            .unwrap()
            .bytes()
            .unwrap();
        assert_eq!(&body[..], b"original");
        upstream_thread.join().unwrap();

        let exit = proxy.shutdown().unwrap();
        assert_eq!(exit.events.len(), 5);
        assert_eq!(exit.accepted_connections, exit.exited_connections);
        let [write, untouched, retry, head, read] = exit.events.as_slice() else {
            unreachable!()
        };
        assert!(write.downstream_response_dropped && retry.downstream_response_dropped);
        assert!(!untouched.downstream_response_dropped);
        assert!(!write.condition_if_none_match_star && !retry.condition_if_none_match_star);
        assert_eq!(write.write_sha256, retry.write_sha256);
        assert_eq!(head.readback_head_etag, read.readback_if_match);
        assert!(read.readback_matches_head_etag && read.upstream_response_complete);
        assert_eq!(read.readback_length, write.write_length);
        assert_eq!(read.readback_sha256, write.write_sha256);
    }
}
