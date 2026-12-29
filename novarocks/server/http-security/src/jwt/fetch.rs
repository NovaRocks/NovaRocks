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
//! One cancellable GET including redirects. The connection is polled in the
//! same future as its response, so there is no detached client or idle pool.

use crate::{
    outbound::client_tls,
    transport::{AcceptedSocket, HttpStream},
};
use axum::body::Body;
use futures::StreamExt;
use http::{Request, StatusCode, header};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustls::{ClientConfig, pki_types::ServerName};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_rustls::TlsConnector;
use url::{Position, Url};

// Airlift 451 HttpClientConfig and Jetty HttpClient defaults.
const CONNECT: Duration = Duration::from_secs(5);
const IDLE: Duration = Duration::from_secs(60);
const TOTAL: Duration = Duration::from_secs(300);
pub(super) const MAX_BODY: usize = 16 * 1024 * 1024;
const REDIRECTS: usize = 8;

enum Response {
    Body(StatusCode, Vec<u8>),
    Redirect(Url),
    Status(StatusCode),
}

pub(super) async fn fetch(
    url: &Url,
    tls: Option<Arc<ClientConfig>>,
) -> Result<Vec<u8>, &'static str> {
    match get(url, tls, None).await? {
        (StatusCode::OK, body) => Ok(body),
        _ => Err("unexpected HTTP status"),
    }
}

pub(crate) async fn get(
    url: &Url,
    tls: Option<Arc<ClientConfig>>,
    bearer: Option<&str>,
) -> Result<(StatusCode, Vec<u8>), &'static str> {
    request(url, tls, Operation::Read(bearer)).await
}

enum Operation<'a> {
    Read(Option<&'a str>),
    Token { basic: &'a str, form: &'a str },
}

pub(crate) async fn token_response(
    url: &Url,
    basic: &str,
    form: &str,
) -> Result<(StatusCode, Vec<u8>), &'static str> {
    request(url, None, Operation::Token { basic, form }).await
}

async fn request(
    url: &Url,
    mut tls: Option<Arc<ClientConfig>>,
    operation: Operation<'_>,
) -> Result<(StatusCode, Vec<u8>), &'static str> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err("unsupported endpoint scheme");
    }
    timeout(TOTAL, async {
        let mut url = url.clone();
        for _ in 0..=REDIRECTS {
            // Plain HTTP needs no trust roots unless redirected to HTTPS.
            if url.scheme() == "https" && tls.is_none() {
                tls = Some(Arc::new(client_tls(None, None)?));
            }
            let (socket, stream) = timeout(CONNECT, connect(&url, tls.as_ref()))
                .await
                .map_err(|_| "connection timeout")??;
            // Include partial headers, writes and TLS records in progress.
            let response = tokio::select! {
                _ = socket.idle(IDLE) => return Err("transport timeout"),
                result = exchange(&url, stream, &operation) => result?,
            };
            match response {
                Response::Body(status, body) => return Ok((status, body)),
                Response::Status(status) => return Ok((status, Vec::new())),
                Response::Redirect(_) if matches!(operation, Operation::Token { .. }) => {
                    return Err("Unexpected OAuth2 token redirect");
                }
                Response::Redirect(next)
                    if matches!(operation, Operation::Read(Some(_)))
                        && next.origin() != url.origin() =>
                {
                    return Err("cross-origin UserInfo redirect");
                }
                Response::Redirect(next) => url = next,
            }
        }
        Err("too many redirects")
    })
    .await
    .unwrap_or(Err("request timeout"))
}

async fn connect(
    url: &Url,
    tls: Option<&Arc<ClientConfig>>,
) -> Result<(AcceptedSocket, Box<dyn HttpStream>), &'static str> {
    let host = url
        .host_str()
        .ok_or("missing host")?
        .trim_matches(['[', ']']);
    let port = url.port_or_known_default().ok_or("missing port")?;
    let tcp = TcpStream::connect((host, port))
        .await
        .map_err(|_| "connection failure")?;
    let socket = AcceptedSocket::new(tcp);
    let stream: Box<dyn HttpStream> = if url.scheme() == "https" {
        let name = ServerName::try_from(host.to_owned()).map_err(|_| "invalid TLS host")?;
        let connector = TlsConnector::from(tls.ok_or("missing TLS configuration")?.clone());
        Box::new(
            connector
                .connect(name, socket.clone())
                .await
                .map_err(|_| "TLS failure")?,
        )
    } else {
        Box::new(socket.clone())
    };
    Ok((socket, stream))
}

async fn exchange(
    url: &Url,
    stream: Box<dyn HttpStream>,
    operation: &Operation<'_>,
) -> Result<Response, &'static str> {
    let path = &url[Position::BeforePath..Position::AfterQuery];
    let (request, body) = match operation {
        Operation::Read(None) => (Request::get(path), Body::empty()),
        Operation::Read(Some(token)) => (
            Request::get(path).header(header::AUTHORIZATION, format!("Bearer {token}")),
            Body::empty(),
        ),
        Operation::Token { basic, form } => (
            Request::post(path)
                .header(header::AUTHORIZATION, format!("Basic {basic}"))
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(header::ACCEPT, "application/json"),
            Body::from(form.to_string()),
        ),
    };
    let mut request = request
        .header(
            header::HOST,
            &url[Position::BeforeHost..Position::AfterPort],
        )
        .body(body)
        .map_err(|_| "invalid request")?;
    if let Some(value) = request.headers_mut().get_mut(header::AUTHORIZATION) {
        value.set_sensitive(true);
    }
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|_| "HTTP transport failure")?;
    let receive = async {
        let response = sender
            .send_request(request)
            .await
            .map_err(|_| "HTTP request failed")?;
        match response.status() {
            // OAuth error responses carry a protocol result even on HTTP 400/401.
            status
                if status == StatusCode::OK
                    || (matches!(operation, Operation::Token { .. })
                        && !status.is_redirection()) =>
            {
                let mut chunks = Body::new(response.into_body()).into_data_stream();
                let mut body = Vec::new();
                while let Some(chunk) = chunks.next().await {
                    let chunk = chunk.map_err(|_| "response read failed")?;
                    if chunk.len() > MAX_BODY - body.len() {
                        return Err("response too large");
                    }
                    body.extend_from_slice(&chunk);
                }
                Ok(Response::Body(status, body))
            }
            StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT => response
                .headers()
                .get(header::LOCATION)
                .and_then(|h| h.to_str().ok())
                .and_then(|s| url.join(s).ok())
                .filter(|u| matches!(u.scheme(), "http" | "https"))
                .map(Response::Redirect)
                .ok_or("invalid redirect"),
            status => Ok(Response::Status(status)),
        }
    };
    tokio::pin!(receive);
    tokio::select! {
        result = &mut receive => result,
        // A peer may have closed with a complete response still buffered.
        _ = connection => receive.await,
    }
}
