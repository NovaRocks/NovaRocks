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

//! The REST HTTP client (L3), one send of one request with its send
//! stage (5.5), and chunked reading of a success response body (L8).
//!
//! Observation only: this module records where a send reached and never
//! interprets a status code. Header values, bodies of non-success responses
//! and transport error texts never leave it.

mod retry;
pub(crate) use retry::RetryAuthorization;
#[cfg(test)]
mod retry_tests;
use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::HeaderMap;
use reqwest::{Method, Url};
use tokio::time::Instant;

use super::evidence::{NoStatusCause, NotWrittenCause, RestSendStage};
use crate::catalog::publication_send::CatalogHandoff;
use crate::catalog_runtime::{REST_CONNECT_TIMEOUT, REST_READ_TIMEOUT};

/// The HTTP client every REST request of one role goes through.
///
/// The coordinator session, catalog reads, mutations and token exchange share
/// one role-local connection pool. Clones retain the same pool.
#[derive(Clone)]
pub(crate) struct RestHttpClient {
    inner: reqwest::Client,
}

impl fmt::Debug for RestHttpClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RestHttpClient")
            .finish_non_exhaustive()
    }
}

impl RestHttpClient {
    /// The caller's finite phase context bounds headers and body together.
    /// No pool-wide read timer may preempt a longer evidence grant.
    pub(crate) fn new() -> Result<Self, String> {
        Self::configured(Default::default())
    }

    pub(crate) fn configured(
        settings: crate::catalog_config::RestClientSettings,
    ) -> Result<Self, String> {
        // Explicit zero disables that transport timer. Request deadlines still apply.
        Self::build(
            settings.connection.unwrap_or(REST_CONNECT_TIMEOUT),
            settings.socket.filter(|d| !d.is_zero()),
        )
    }

    /// Explicit transport timeouts are only for independent fault oracles.
    #[cfg(test)]
    pub(crate) fn with_timeouts(
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> Result<Self, String> {
        if connect_timeout >= read_timeout {
            return Err("REST connect timeout must be shorter than the read timeout".to_string());
        }
        Self::build(connect_timeout, Some(read_timeout))
    }

    fn build(connect_timeout: Duration, read_timeout: Option<Duration>) -> Result<Self, String> {
        let mut builder = reqwest::Client::builder();
        if !connect_timeout.is_zero() {
            builder = builder.connect_timeout(connect_timeout);
        }
        let builder = match read_timeout {
            Some(timeout) => builder.read_timeout(timeout),
            None => builder,
        };
        builder
            // Routing is decided by the session binding only; a redirect
            // would let the server reroute outside it and could resend a
            // client secret to a new address (L4).
            .redirect(reqwest::redirect::Policy::none())
            // Every request is written at most once. Hyper's own retry of a
            // pooled connection that died before a single byte was written
            // stays (L6).
            .retry(reqwest::retry::never())
            // The not-written judgement relies on verified HTTP/1.1 behavior.
            .http1_only()
            .build()
            .map(|inner| Self { inner })
            .map_err(|_| "build REST Iceberg HTTP client failed".to_string())
    }

    /// The underlying pool for independent dev-only SDK comparison.
    #[cfg(test)]
    pub(crate) fn reqwest_client(&self) -> &reqwest::Client {
        &self.inner
    }

    /// Sends `request` exactly once and reports where the send reached.
    ///
    /// `request` is the caller's prepared request, or the cause it could not
    /// be prepared (binding, URL, serialization). A response body is handed
    /// out only for a status in `success_statuses`; any other body is dropped
    /// unread.
    pub(crate) async fn send_once(
        &self,
        request: Result<RestRequest, NotWrittenCause>,
        success_statuses: &[u16],
        context: &RequestContext,
    ) -> Result<(RestSendStage, Option<ResponseBody>), novarocks_connector_types::ConnectorError>
    {
        let request = match request.and_then(|request| request.build(&self.inner)) {
            Ok(request) => request,
            Err(cause) => return Ok((RestSendStage::NotWritten(cause), None)),
        };
        self.execute_attempt(request, success_statuses, context, context, &mut None, None)
            .await
    }

    async fn execute_attempt(
        &self,
        request: reqwest::Request,
        success_statuses: &[u16],
        context: &RequestContext,
        authorization: &RequestContext,
        retry_after: &mut Option<Duration>,
        replay: Option<(Instant, Duration)>,
    ) -> Result<(RestSendStage, Option<ResponseBody>), novarocks_connector_types::ConnectorError>
    {
        // The route is the exact prepared request, before credentials/wire
        // send. The same original receipt continues in the raw body.
        let io = match &context.original {
            Some(original) => {
                let fact = match novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                    request.url(),
                ) {
                    Ok(origin) => novarocks_resource_api::SharedDependency::Network(origin),
                    Err(_) => return Ok((RestSendStage::NotWritten(NotWrittenCause::Url), None)),
                };
                original.admit_selected_io(fact).await?
            }
            None => None,
        };
        // Only a prepared business mutation competes here. Authentication,
        // catalog reads and post-send evidence use the same transport.
        use novarocks_connector_api::connector::ConnectorOperationControl;
        #[cfg(novarocks_dev_controls)]
        if let Some(hold) = context
            .mutation
            .as_ref()
            .and_then(|handoff| handoff.hold.as_ref())
        {
            hold.wait(novarocks_dev_controls::HOLD_REST_HANDOFF)
                .await
                .map_err(|message| {
                    novarocks_connector_types::ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                        message,
                    )
                })?;
        }
        if let Some(actor) = authorization.connector() {
            actor.check_active()?;
        }
        if let Some(handoff) = &context.mutation {
            context
                .original
                .as_ref()
                .expect("prepared mutation has its original control")
                .check_active()?;
            if replay.is_some_and(|(start, window)| start.elapsed() >= window) {
                return Err(novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::DeadlineExceeded,
                    "REST replay window elapsed",
                ));
            }
            handoff.authorize()?;
        }
        let executed = match context.deadline {
            Some(deadline) => {
                match tokio::time::timeout_at(deadline, self.inner.execute(request)).await {
                    Ok(result) => result,
                    Err(_) => {
                        return Ok((
                            RestSendStage::WrittenNoStatus(NoStatusCause::DeadlineExceeded),
                            None,
                        ));
                    }
                }
            }
            None => self.inner.execute(request).await,
        };
        Ok(match executed {
            Ok(response) => {
                let code = response.status().as_u16();
                *retry_after = response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| retry::parse_delay(value, std::time::SystemTime::now()));
                let header_names = response.headers().keys().cloned().collect();
                let body = success_statuses.contains(&code).then(|| ResponseBody {
                    response,
                    deadline: context.deadline,
                    _io: io,
                });
                (RestSendStage::Status { code, header_names }, body)
            }
            Err(error) => (classify_send_error(&error), None),
        })
    }
}

/// Maps a transport error of one send to its send stage (L7).
///
/// Only connector errors (DNS, TCP, TLS, proxy tunnel, connect timeout) prove
/// that nothing was written; every other error happened after the request may
/// have reached the wire.
fn classify_send_error(error: &reqwest::Error) -> RestSendStage {
    if error.is_connect() {
        return RestSendStage::NotWritten(NotWrittenCause::Connect);
    }
    if error.is_builder() {
        return RestSendStage::NotWritten(NotWrittenCause::Build);
    }
    if error.is_timeout() {
        return RestSendStage::WrittenNoStatus(NoStatusCause::ReadTimeout);
    }
    if closed_by_peer(error) {
        return RestSendStage::WrittenNoStatus(NoStatusCause::Closed);
    }
    RestSendStage::WrittenNoStatus(NoStatusCause::Other)
}

/// Whether the error chain carries an I/O closure of the connection (reset,
/// abort, broken pipe, unexpected EOF). A clean close before the status line
/// surfaces as hyper's incomplete-message error, which carries no I/O source
/// and is not nameable without a direct hyper dependency; it is reported as
/// `Other`. The cause is diagnostic only: both are written without status.
fn closed_by_peer(error: &reqwest::Error) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(error) = source {
        if let Some(io) = error.downcast_ref::<std::io::Error>()
            && matches!(
                io.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
            )
        {
            return true;
        }
        source = error.source();
    }
    false
}

/// One prepared REST request: method, absolute URL, complete headers and an
/// optional buffered body.
#[derive(Clone)]
pub(crate) struct RestRequest {
    method: Method,
    url: String,
    headers: HeaderMap,
    body: Option<Vec<u8>>,
}

impl fmt::Debug for RestRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RestRequest")
            .field("method", &self.method)
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .field("body_bytes", &self.body.as_ref().map(Vec::len))
            .finish_non_exhaustive()
    }
}

impl RestRequest {
    pub(crate) fn new(method: Method, url: String, headers: HeaderMap) -> Self {
        Self {
            method,
            url,
            headers,
            body: None,
        }
    }

    /// Retains the exact bytes whose fingerprint the publication journal froze.
    pub(crate) fn with_encoded_json_body(mut self, bytes: Vec<u8>) -> Self {
        self.body = Some(bytes);
        self
    }

    /// Attaches a JSON body; serialization failure means not written.
    pub(crate) fn with_json_body<T: serde::Serialize + ?Sized>(
        mut self,
        value: &T,
    ) -> Result<Self, NotWrittenCause> {
        self.body = Some(serde_json::to_vec(value).map_err(|_| NotWrittenCause::Serialize)?);
        Ok(self)
    }

    /// Attaches an `application/x-www-form-urlencoded` body encoded exactly as
    /// reqwest's `RequestBuilder::form` encodes it.
    pub(crate) fn with_form_body<'a>(
        mut self,
        pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Self {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (name, value) in pairs {
            serializer.append_pair(name, value);
        }
        self.body = Some(serializer.finish().into_bytes());
        self
    }

    pub(crate) fn method(&self) -> &Method {
        &self.method
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    pub(crate) fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub(crate) fn headers_mut(&mut self) -> &mut HeaderMap {
        &mut self.headers
    }

    fn build(self, client: &reqwest::Client) -> Result<reqwest::Request, NotWrittenCause> {
        let url = Url::parse(&self.url).map_err(|_| NotWrittenCause::Url)?;
        let mut builder = client.request(self.method, url).headers(self.headers);
        if let Some(body) = self.body {
            builder = builder.body(body);
        }
        builder.build().map_err(|_| NotWrittenCause::Build)
    }
}

/// The caller's bounds on one request. Cancellation is dropping the future.
#[derive(Clone)]
#[cfg_attr(test, derive(Default))]
pub(crate) struct RequestContext {
    catalog_credentials: Option<novarocks_connector_types::CatalogCredentials>,
    pub(crate) credential_user: Option<novarocks_connector_api::connector::CredentialUserContext>,
    pub(crate) standalone: Option<Option<crate::loaded_table::EndpointAuth>>,
    actor: std::sync::Arc<std::sync::Mutex<Option<super::auth::oauth2::Token>>>,
    mutation: Option<CatalogHandoff>,
    deadline: Option<Instant>,
    original: Option<novarocks_connector_api::connector::ConnectorRequestContext>,
}

impl fmt::Debug for RequestContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestContext")
            .field("deadline", &self.deadline)
            .field("original_io", &self.original.is_some())
            .finish()
    }
}
impl RequestContext {
    pub(crate) fn catalog_credentials(
        &self,
    ) -> Option<&novarocks_connector_types::CatalogCredentials> {
        if self.standalone.is_some() {
            return None;
        }
        self.catalog_credentials.as_ref()
    }

    pub(crate) fn with_catalog_credentials(
        mut self,
        credentials: Option<novarocks_connector_types::CatalogCredentials>,
    ) -> Self {
        self.catalog_credentials = credentials;
        self
    }

    pub(crate) fn for_credentials(
        mut self,
        auth: Option<crate::loaded_table::EndpointAuth>,
    ) -> Self {
        self.standalone = Some(auth);
        self
    }

    pub(crate) fn for_table_credentials(
        mut self,
        user: Option<novarocks_connector_api::connector::CredentialUserContext>,
    ) -> Self {
        // A refresh may run under a different operation. Use only its frozen reader.
        self.catalog_credentials = None;
        self.credential_user = user;
        self
    }

    pub(crate) fn for_authentication(&self) -> Self {
        Self {
            mutation: None,
            ..self.clone()
        }
    }

    pub(crate) fn record_actor(&self, actor: super::auth::oauth2::Token) {
        // A retry may renew the USER token. Object binding needs the actor
        // of the attempt that actually returned the table.
        *self.actor.lock().unwrap() = Some(actor);
    }
    pub(crate) fn actor(&self) -> Option<super::auth::oauth2::Token> {
        self.actor.lock().unwrap().clone()
    }

    pub(crate) fn connector(
        &self,
    ) -> Option<&novarocks_connector_api::connector::ConnectorRequestContext> {
        self.original.as_ref()
    }

    /// Configuration, OAuth and catalog reads have one finite phase budget,
    /// shared by response headers and every body chunk.
    pub(crate) fn for_read() -> Self {
        Self::with_deadline(Instant::now() + REST_READ_TIMEOUT)
    }

    pub(crate) fn with_deadline(deadline: Instant) -> Self {
        Self {
            deadline: Some(deadline),
            catalog_credentials: None,
            credential_user: None,
            standalone: None,
            actor: Default::default(),
            mutation: None,
            original: None,
        }
    }
    pub(crate) fn from_connector(
        original: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Self {
        Self {
            deadline: Some(original.deadline().into()),
            catalog_credentials: original.catalog_credentials().cloned(),
            credential_user: None,
            standalone: None,
            actor: Default::default(),
            mutation: None,
            // Keep the caller grant in exactly one place so a shared
            // initializer can discard it without losing I/O admission.
            original: Some(original.clone().with_catalog_credentials(None)),
        }
    }
    pub(crate) fn for_mutation(
        original: &novarocks_connector_api::connector::ConnectorRequestContext,
        handoff: CatalogHandoff,
    ) -> Self {
        Self {
            mutation: Some(handoff),
            ..Self::from_connector(original)
        }
    }

    pub(crate) fn for_binding(
        original: Option<&novarocks_connector_api::connector::ConnectorRequestContext>,
    ) -> Self {
        original
            .map(Self::from_connector)
            .unwrap_or_else(Self::for_read)
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
}

/// Why reading a success response body stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BodyReadError {
    /// The caller's deadline passed.
    DeadlineExceeded,
    /// The connection failed or closed before the body completed.
    Transport,
}

/// The body of a success response, read in chunks.
pub(crate) struct ResponseBody {
    response: reqwest::Response,
    deadline: Option<Instant>,
    // Declared after the raw response: actual body Drop precedes this alias.
    _io: Option<novarocks_connector_api::connector::ConnectorIoPermit>,
}

impl fmt::Debug for ResponseBody {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResponseBody")
            .field("status", &self.response.status().as_u16())
            .finish_non_exhaustive()
    }
}

impl ResponseBody {
    /// Reads the next chunk; `None` once the body is complete.
    ///
    /// Each chunk is followed by a Tokio cooperative-budget checkpoint and a
    /// deadline check, so a fast server cannot monopolize the worker.
    pub(crate) async fn next_chunk(&mut self) -> Result<Option<Bytes>, BodyReadError> {
        self.check_deadline()?;
        let chunk = match self.deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, self.response.chunk())
                .await
                .map_err(|_| BodyReadError::DeadlineExceeded)?,
            None => self.response.chunk().await,
        }
        .map_err(|_| BodyReadError::Transport)?;
        tokio::task::consume_budget().await;
        self.check_deadline()?;
        Ok(chunk)
    }

    /// Reads the whole body for a complete-document read (L8): still chunked
    /// with checkpoints; the bytes live only until the caller decodes them.
    pub(crate) async fn read_to_end(mut self) -> Result<Vec<u8>, BodyReadError> {
        let mut bytes = Vec::new();
        while let Some(chunk) = self.next_chunk().await? {
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    fn check_deadline(&self) -> Result<(), BodyReadError> {
        match self.deadline {
            Some(deadline) if Instant::now() >= deadline => Err(BodyReadError::DeadlineExceeded),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
fn test_client(read_timeout: Duration) -> RestHttpClient {
    RestHttpClient::with_timeouts(read_timeout / 2, read_timeout).unwrap()
}

#[cfg(test)]
fn get(url: String) -> Result<RestRequest, NotWrittenCause> {
    Ok(RestRequest::new(Method::GET, url, HeaderMap::new()))
}

#[cfg(test)]
mod not_written {
    use super::*;
    use crate::rest_protocol::evidence::BindingFailure;
    use crate::rest_protocol::test_server::{Script, TestServer};

    async fn stage_of(request: Result<RestRequest, NotWrittenCause>) -> RestSendStage {
        let (stage, body) = test_client(Duration::from_secs(10))
            .send_once(request, &[200], &RequestContext::default())
            .await
            .expect("the original transport fixture has no MIO refusal");
        assert!(body.is_none());
        stage
    }

    #[tokio::test]
    async fn a_refused_connection_is_not_written() {
        let closed_port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        assert_eq!(
            stage_of(get(format!("http://127.0.0.1:{closed_port}/v1/config"))).await,
            RestSendStage::NotWritten(NotWrittenCause::Connect)
        );
    }

    #[tokio::test]
    async fn a_dns_failure_is_not_written() {
        assert_eq!(
            stage_of(get(
                "http://novarocks-rest-protocol.invalid/v1/config".to_string()
            ))
            .await,
            RestSendStage::NotWritten(NotWrittenCause::Connect)
        );
    }

    #[tokio::test]
    async fn a_tls_handshake_failure_is_not_written() {
        let server = TestServer::start(Script::new());
        let url = format!("https://{}/v1/config", server.address());
        assert_eq!(
            stage_of(get(url)).await,
            RestSendStage::NotWritten(NotWrittenCause::Connect)
        );
        assert!(server.requests().is_empty());
    }

    #[tokio::test]
    async fn a_stalled_tls_handshake_is_not_written() {
        // The kernel accepts the connection, but nothing ever answers the
        // ClientHello: the connect timeout fires before the read timeout.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("https://{}/v1/config", listener.local_addr().unwrap());
        let client =
            RestHttpClient::with_timeouts(Duration::from_millis(300), Duration::from_secs(5))
                .unwrap();
        let started = std::time::Instant::now();
        let (stage, body) = client
            .send_once(get(url), &[200], &RequestContext::default())
            .await
            .expect("the original transport fixture has no MIO refusal");
        assert_eq!(stage, RestSendStage::NotWritten(NotWrittenCause::Connect));
        assert!(body.is_none());
        assert!(started.elapsed() < Duration::from_secs(3));
        drop(listener);
    }

    #[test]
    fn the_connect_timeout_must_be_shorter_than_the_read_timeout() {
        assert!(
            RestHttpClient::with_timeouts(Duration::from_secs(5), Duration::from_secs(5)).is_err()
        );
        assert!(RestHttpClient::new().is_ok());
    }

    #[tokio::test]
    async fn an_unparseable_url_is_not_written() {
        assert_eq!(
            stage_of(get("not a url".to_string())).await,
            RestSendStage::NotWritten(NotWrittenCause::Url)
        );
    }

    #[tokio::test]
    async fn a_preparation_failure_is_reported_as_given() {
        let cause = NotWrittenCause::Binding(BindingFailure::TokenRejected);
        assert_eq!(stage_of(Err(cause)).await, RestSendStage::NotWritten(cause));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rest_protocol::test_server::{BodyPlan, Reply, Script, TestServer};

    #[tokio::test]
    async fn a_redirect_is_reported_and_never_followed() {
        let target = TestServer::start(Script::new().on("GET", "/moved", Reply::status(200)));
        let origin = TestServer::start(
            Script::new()
                .on(
                    "GET",
                    "/v1/config",
                    Reply::redirect(307, &format!("{}/moved", target.url())),
                )
                .on("GET", "/local", Reply::status(200)),
        );
        let (stage, body) = test_client(Duration::from_secs(2))
            .send_once(
                get(format!("{}/v1/config", origin.url())),
                &[200],
                &RequestContext::default(),
            )
            .await
            .expect("the original transport fixture has no MIO refusal");
        assert!(
            matches!(stage, RestSendStage::Status { code: 307, ref header_names }
            if header_names.iter().any(|name| name == "location"))
        );
        assert!(body.is_none());
        assert!(target.requests().is_empty());
        assert_eq!(origin.requests().len(), 1);
    }

    #[tokio::test]
    async fn a_close_after_reading_the_request_is_written_without_status() {
        let server =
            TestServer::start(Script::new().on("POST", "/commit", Reply::CloseAfterRequest));
        let request = RestRequest::new(
            Method::POST,
            format!("{}/commit", server.url()),
            HeaderMap::new(),
        )
        .with_json_body(&serde_json::json!({"k": 1}));
        let (stage, body) = test_client(Duration::from_secs(2))
            .send_once(request, &[200], &RequestContext::default())
            .await
            .expect("the original transport fixture has no MIO refusal");
        assert!(
            matches!(stage, RestSendStage::WrittenNoStatus(_)),
            "{stage:?}"
        );
        assert!(body.is_none());
        // The request reached the server exactly once.
        assert_eq!(server.count("POST", "/commit"), 1);
        assert_eq!(server.requests()[0].body, br#"{"k":1}"#);
    }

    #[tokio::test]
    async fn a_close_after_the_status_line_is_written_without_status() {
        let server = TestServer::start(Script::new().on(
            "GET",
            "/v1/config",
            Reply::CloseAfterStatusLine(200),
        ));
        let (stage, _) = test_client(Duration::from_secs(2))
            .send_once(
                get(format!("{}/v1/config", server.url())),
                &[200],
                &RequestContext::default(),
            )
            .await
            .expect("the original transport fixture has no MIO refusal");
        assert!(
            matches!(stage, RestSendStage::WrittenNoStatus(_)),
            "{stage:?}"
        );
    }

    #[tokio::test]
    async fn a_read_timeout_is_written_without_status() {
        let server = TestServer::start(Script::new().on("GET", "/v1/config", Reply::NeverAnswer));
        let (stage, body) = test_client(Duration::from_millis(200))
            .send_once(
                get(format!("{}/v1/config", server.url())),
                &[200],
                &RequestContext::default(),
            )
            .await
            .expect("the original transport fixture has no MIO refusal");
        assert_eq!(
            stage,
            RestSendStage::WrittenNoStatus(NoStatusCause::ReadTimeout)
        );
        assert!(body.is_none());
        assert_eq!(server.count("GET", "/v1/config"), 1);
    }

    #[tokio::test]
    async fn a_non_success_body_is_never_read() {
        // Far more than socket buffers and the client's read-ahead can hold:
        // the server can finish writing only if the client consumes it.
        const TOTAL: usize = 64 * 1024 * 1024;
        let server = TestServer::start(Script::new().on(
            "GET",
            "/table",
            Reply::status(503).with_body(BodyPlan::Streamed {
                total: TOTAL,
                piece: 64 * 1024,
            }),
        ));
        let (stage, body) = test_client(Duration::from_secs(2))
            .send_once(
                get(format!("{}/table", server.url())),
                &[200],
                &RequestContext::default(),
            )
            .await
            .expect("the original transport fixture has no MIO refusal");
        assert!(matches!(stage, RestSendStage::Status { code: 503, .. }));
        assert!(body.is_none());
        let outcomes = server.shut_down();
        assert_eq!(outcomes.len(), 1);
        assert!(!outcomes[0].complete);
        assert!(outcomes[0].written < TOTAL);
    }

    #[tokio::test]
    async fn a_success_body_is_read_in_chunks_with_its_headers_named() {
        let server = TestServer::start(
            Script::new().on(
                "GET",
                "/table",
                Reply::status(200)
                    .with_header("x-secret-header", "header-value-canary")
                    .with_body(BodyPlan::Chunked(vec![
                        (Duration::ZERO, b"{\"a\":".to_vec()),
                        (Duration::from_millis(30), b"1}".to_vec()),
                    ])),
            ),
        );
        let (stage, body) = test_client(Duration::from_secs(2))
            .send_once(
                get(format!("{}/table", server.url())),
                &[200],
                &RequestContext::default(),
            )
            .await
            .expect("the original transport fixture has no MIO refusal");
        let RestSendStage::Status { code, header_names } = &stage else {
            panic!("{stage:?}");
        };
        assert_eq!(*code, 200);
        assert!(header_names.iter().any(|name| name == "x-secret-header"));
        assert!(!format!("{stage:?}").contains("header-value-canary"));
        let mut body = body.expect("success body");
        let mut chunks = Vec::new();
        while let Some(chunk) = body.next_chunk().await.unwrap() {
            chunks.push(chunk);
        }
        assert!(chunks.len() >= 2, "{chunks:?}");
        assert_eq!(chunks.concat(), b"{\"a\":1}");
    }

    #[tokio::test]
    async fn production_client_does_not_preempt_a_grant_with_the_old_read_cap() {
        let server = TestServer::start(
            Script::new().on(
                "GET",
                "/long-evidence",
                Reply::json(200, &serde_json::json!({"complete":true}))
                    .with_delay(Duration::from_secs(31)),
            ),
        );
        let context = RequestContext::with_deadline(Instant::now() + Duration::from_secs(45));
        let (stage, body) = RestHttpClient::new()
            .unwrap()
            .send_once(
                get(format!("{}/long-evidence", server.url())),
                &[200],
                &context,
            )
            .await
            .expect("the original transport fixture has no MIO refusal");
        assert!(
            matches!(stage, RestSendStage::Status { code: 200, .. }),
            "{stage:?}"
        );
        assert_eq!(
            body.unwrap().read_to_end().await.unwrap(),
            br#"{"complete":true}"#
        );
        assert_eq!(server.requests_to("GET", "/long-evidence").len(), 1);
    }

    #[tokio::test]
    async fn a_body_read_stops_at_the_caller_deadline() {
        let server = TestServer::start(Script::new().on(
            "GET",
            "/table",
            Reply::status(200).with_body(BodyPlan::Chunked(vec![
                (Duration::ZERO, b"{".to_vec()),
                (Duration::from_secs(5), b"}".to_vec()),
            ])),
        ));
        // Construct the role-local client before the caller's request grant.
        let client = test_client(Duration::from_secs(10));
        let context = RequestContext::with_deadline(Instant::now() + Duration::from_millis(300));
        let (_, body) = client
            .send_once(get(format!("{}/table", server.url())), &[200], &context)
            .await
            .expect("the original transport fixture has no MIO refusal");
        drop(client);
        let started = std::time::Instant::now();
        assert_eq!(
            body.expect("success body").read_to_end().await,
            Err(BodyReadError::DeadlineExceeded)
        );
        assert!(started.elapsed() < Duration::from_secs(3));
    }
    #[tokio::test]
    async fn the_caller_deadline_bounds_waiting_for_response_headers() {
        let server = TestServer::start(Script::new().on(
            "GET",
            "/table",
            Reply::status(200).with_delay(Duration::from_secs(2)),
        ));
        // Construct the role-local client before the caller's request grant.
        let client = test_client(Duration::from_secs(10));
        let context = RequestContext::with_deadline(Instant::now() + Duration::from_millis(100));
        let started = std::time::Instant::now();
        let (stage, body) = client
            .send_once(get(format!("{}/table", server.url())), &[200], &context)
            .await
            .expect("the original transport fixture has no MIO refusal");
        drop(client);
        assert_eq!(
            stage,
            RestSendStage::WrittenNoStatus(NoStatusCause::DeadlineExceeded)
        );
        assert!(body.is_none());
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(server.wait_for(Duration::from_secs(1), |requests| {
            requests
                .iter()
                .any(|request| request.method == "GET" && request.path() == "/table")
        }));
        assert_eq!(server.count("GET", "/table"), 1);
    }

    #[tokio::test]
    async fn response_header_wait_and_slow_body_share_one_deadline() {
        let server = TestServer::start(
            Script::new().on(
                "GET",
                "/table",
                Reply::status(200)
                    .with_delay(Duration::from_millis(100))
                    .with_body(BodyPlan::Chunked(vec![
                        (Duration::ZERO, b"a".to_vec()),
                        (Duration::from_millis(100), b"b".to_vec()),
                        (Duration::from_millis(100), b"c".to_vec()),
                        (Duration::from_millis(100), b"d".to_vec()),
                    ])),
            ),
        );
        // Construct the role-local client before the caller's request grant.
        let client = test_client(Duration::from_secs(2));
        let context = RequestContext::with_deadline(Instant::now() + Duration::from_millis(250));
        let (stage, body) = client
            .send_once(get(format!("{}/table", server.url())), &[200], &context)
            .await
            .expect("the original transport fixture has no MIO refusal");
        drop(client);
        assert!(matches!(stage, RestSendStage::Status { code: 200, .. }));
        assert_eq!(
            body.unwrap().read_to_end().await,
            Err(BodyReadError::DeadlineExceeded)
        );
        assert_eq!(server.count("GET", "/table"), 1);
    }
}

#[cfg(test)]
mod original_admission_tests {
    use super::*;
    use crate::rest_protocol::test_server::{
        CoordinatorFixture, Reply, Script, TestServer, oauth2_identity,
    };
    use novarocks_connector_api::connector::{
        ConnectorIoAdmissionPort, ConnectorIoCleanupFuture, ConnectorIoProgressSource,
        ConnectorIoRequest, ConnectorIoRequestSource, ConnectorPayloadRetentionGuard,
        ConnectorRequestContext,
    };
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_resource_api::SharedDependency;
    use novarocks_resource_api::stop::StopSource;
    use std::{
        future::Future,
        num::NonZeroU64,
        sync::{
            Arc, Mutex, Weak,
            atomic::{AtomicBool, Ordering},
        },
        task::{Context, Poll, Waker},
    };

    struct Decision {
        ready: AtomicBool,
        error: Option<ConnectorError>,
        wake: futures::task::AtomicWaker,
    }
    struct Cell {
        decision: Arc<Decision>,
    }
    impl ConnectorIoRequestSource for Cell {
        fn exit_waker(&self) -> Waker {
            Waker::noop().clone()
        }
        fn reserve_stream(&self) -> Result<(), ConnectorError> {
            panic!("not a stream fixture")
        }
        fn stream_closed(&self) {
            panic!("not a stream fixture")
        }
        fn install_stream_cleanup_in(
            &self,
            _: &mut Option<ConnectorIoCleanupFuture>,
        ) -> Result<(), ConnectorError> {
            panic!("not a stream fixture")
        }
        fn stream_custody_lost(&self) {
            panic!("not a stream fixture")
        }
        fn record_cleanup_failure(
            &self,
            original: Box<dyn std::any::Any + Send>,
        ) -> Result<(), Box<dyn std::any::Any + Send>> {
            Err(original)
        }
        fn attach_original_progress(
            &self,
            _: Arc<dyn ConnectorIoProgressSource>,
        ) -> Result<(), ConnectorError> {
            panic!("not an acquisition fixture")
        }
        fn poll_admitted(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
            self.decision.wake.register(cx.waker());
            if !self.decision.ready.load(Ordering::Acquire) {
                return Poll::Pending;
            }
            Poll::Ready(match &self.decision.error {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            })
        }
        fn poll_include_dependency(
            &self,
            _: &SharedDependency,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), ConnectorError>> {
            panic!("the HTTP author requests its selected URL once")
        }
    }
    struct Port {
        decision: Arc<Decision>,
        seen: Mutex<Vec<SharedDependency>>,
        cell: Mutex<Option<Weak<Cell>>>,
    }
    impl Port {
        fn new(error: Option<ConnectorError>, ready: bool) -> Arc<Self> {
            Arc::new(Self {
                decision: Arc::new(Decision {
                    ready: AtomicBool::new(ready),
                    error,
                    wake: Default::default(),
                }),
                seen: Mutex::new(Vec::new()),
                cell: Mutex::new(None),
            })
        }
        fn context(self: &Arc<Self>) -> RequestContext {
            let original = ConnectorRequestContext::try_new(
                std::time::Instant::now() + Duration::from_secs(10),
                StopSource::new().view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap()
            .with_io_admission(self.clone());
            RequestContext::from_connector(&original)
        }
        fn release(&self) {
            self.decision.ready.store(true, Ordering::Release);
            self.decision.wake.wake();
        }
    }
    // Only the transport's original receipt/retention is modelled here. The
    // production Root grant and CPU factory are verified by the FE owner.
    impl ConnectorIoAdmissionPort for Port {
        fn request(
            &self,
            selected: SharedDependency,
        ) -> Result<ConnectorIoRequest, ConnectorError> {
            self.seen.lock().unwrap().push(selected);
            let cell = Arc::new(Cell {
                decision: self.decision.clone(),
            });
            *self.cell.lock().unwrap() = Some(Arc::downgrade(&cell));
            Ok(ConnectorIoRequest::from_original(cell))
        }
        fn request_owned(&self, _: NonZeroU64) -> Result<ConnectorIoRequest, ConnectorError> {
            panic!("not an owned-allocation fixture")
        }
        fn publication_obligation_started(&self) {
            panic!("read has no publication")
        }
        fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
            panic!("not a payload fixture")
        }
    }
    fn source_error() -> ConnectorError {
        ConnectorError::compile_interruption(
            novarocks_scalar_types::CompileControlError::from_domain(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::SourceModel,
            ),
        )
    }
    #[tokio::test]
    async fn cancellation_during_io_admission_prevents_a_read_send() {
        let server = TestServer::start(Script::new().on("GET", "/read", Reply::status(200)));
        let port = Port::new(None, false);
        let stop = StopSource::new();
        let original = ConnectorRequestContext::try_new(
            std::time::Instant::now() + Duration::from_secs(10),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_io_admission(port.clone());
        let context = RequestContext::from_connector(&original);
        let client = test_client(Duration::from_secs(1));
        let request = RestRequest::new(
            Method::GET,
            format!("{}/read", server.url()),
            HeaderMap::new(),
        );
        let mut send = std::pin::pin!(client.send_once(Ok(request), &[200], &context));
        assert!(futures::poll!(&mut send).is_pending());
        assert_eq!(port.seen.lock().unwrap().len(), 1);
        stop.request_stop();
        port.release();
        assert!(matches!(send.await, Err(error) if error.kind() == ConnectorErrorKind::Cancelled));
        assert!(server.requests().is_empty());
    }

    #[tokio::test]
    async fn replay_window_is_checked_after_waiting_for_io_admission() {
        use crate::catalog::publication_send::test_authority::Gate;
        let server = TestServer::start(Script::new().on("POST", "/commit", Reply::status(200)));
        let gate = Arc::new(Gate::default());
        let port = Port::new(None, false);
        let client = test_client(Duration::from_secs(1));
        let original = port
            .context()
            .original
            .unwrap()
            .with_statement_publication(Some(gate.clone()));
        let handoff = CatalogHandoff::open(&original, [1; 16]).unwrap();
        let context = RequestContext::for_mutation(&original, handoff.clone());
        let request = client
            .inner
            .post(format!("{}/commit", server.url()))
            .build()
            .unwrap();
        let mut delay = None;
        tokio::time::pause();
        let mut send = std::pin::pin!(client.execute_attempt(
            request,
            &[200],
            &context,
            &context,
            &mut delay,
            Some((Instant::now(), Duration::from_secs(1))),
        ));
        assert!(futures::poll!(&mut send).is_pending());
        assert_eq!(port.seen.lock().unwrap().len(), 1);
        tokio::time::advance(Duration::from_secs(2)).await;
        port.release();
        assert!(matches!(
            send.await,
            Err(error) if error.kind() == ConnectorErrorKind::DeadlineExceeded
        ));
        assert!(!handoff.issued());
        assert_eq!(gate.counts(), (1, 0));
        assert!(server.requests().is_empty());
    }

    #[tokio::test]
    async fn publication_cut_at_last_admission_blocks_only_the_business_request() {
        use crate::catalog::publication_send::test_authority::Gate;
        let server = TestServer::start(Script::new().on("POST", "/commit", Reply::status(200)));
        let gate = Arc::new(Gate::default());
        let port = Port::new(None, false);
        let client = test_client(Duration::from_secs(1));
        let original = port
            .context()
            .original
            .unwrap()
            .with_statement_publication(Some(gate.clone()));
        let handoff = CatalogHandoff::open(&original, [1; 16]).unwrap();
        let context = RequestContext::for_mutation(&original, handoff.clone());
        let request = || {
            Ok(RestRequest::new(
                Method::POST,
                format!("{}/commit", server.url()),
                HeaderMap::new(),
            ))
        };
        let mut send = std::pin::pin!(client.send_once(request(), &[200], &context));
        assert!(futures::poll!(&mut send).is_pending());
        assert_eq!(port.seen.lock().unwrap().len(), 1);
        assert!(!handoff.issued());
        assert_eq!(gate.counts(), (1, 0));
        gate.close();
        port.release();
        assert!(matches!(send.await, Err(error) if error.kind() == ConnectorErrorKind::Cancelled));
        assert!(!handoff.issued());
        assert!(server.requests().is_empty());
        // OAuth and some reads also use POST. A verb or a metered request
        // must never turn them into another business operation.
        client
            .send_once(
                request(),
                &[200],
                &RequestContext::from_connector(&original),
            )
            .await
            .unwrap();
        assert_eq!(server.count("POST", "/commit"), 1);
        assert_eq!(gate.counts(), (1, 0));
    }

    #[tokio::test]
    async fn original_admission_error_keeps_exact_url_and_source_before_zero_send() {
        let server = TestServer::start(Script::new().on("GET", "/views", Reply::status(200)));
        let original = source_error();
        let port = Port::new(Some(original.clone()), true);
        let url = format!("{}/views?secret=not-recorded", server.url());
        let result = test_client(Duration::from_secs(1))
            .send_once(get(url.clone()), &[200], &port.context())
            .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("unadmitted HTTP cannot send"),
        };
        assert_eq!(error, original);
        let selected = novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
            &Url::parse(&url).unwrap(),
        )
        .unwrap();
        assert_eq!(
            *port.seen.lock().unwrap(),
            [SharedDependency::Network(selected)]
        );
        assert!(server.requests().is_empty());
    }
    #[tokio::test]
    async fn actual_response_body_keeps_its_original_io_cell_until_body_exit() {
        let server = TestServer::start(Script::new().on(
            "GET",
            "/views",
            Reply::json(200, &serde_json::json!({"identifiers":[]})),
        ));
        let port = Port::new(None, true);
        let (_, body) = test_client(Duration::from_secs(1))
            .send_once(
                get(format!("{}/views", server.url())),
                &[200],
                &port.context(),
            )
            .await
            .unwrap();
        let cell = port.cell.lock().unwrap().as_ref().unwrap().clone();
        assert!(cell.upgrade().is_some());
        let bytes = body.unwrap().read_to_end().await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::json!({"identifiers":[]})
        );
        assert!(
            cell.upgrade().is_none(),
            "the actual body exited before its permit alias"
        );
        assert_eq!(server.count("GET", "/views"), 1);
    }
    #[tokio::test]
    async fn config_and_oauth_attempts_preserve_the_original_admission_error() {
        for identity in [None, Some(oauth2_identity("client", "private-secret"))] {
            let server = TestServer::start(Script::new().on(
                "GET",
                "/v1/config",
                Reply::config(&[], &[], None),
            ));
            let fixture = CoordinatorFixture::new(
                &[("uri", &server.url())],
                identity,
                RestHttpClient::new().unwrap(),
            )
            .await;
            let original = source_error();
            let port = Port::new(Some(original.clone()), true);
            let error = fixture
                .endpoints
                .binding_in(&port.context())
                .await
                .unwrap_err();
            assert_eq!(error, original);
            assert_eq!(port.seen.lock().unwrap().len(), 1);
            assert!(server.requests().is_empty());
        }
    }
    #[tokio::test]
    async fn shared_auth_waiter_receives_the_actual_attempt_cause_after_starter_drop() {
        // A joined request must observe cancellation of the initiating
        // admission unchanged, even if its own request is still active.
        for selected in [
            source_error(),
            ConnectorError::observed_cancellation("starter stopped"),
        ] {
            let server = TestServer::start(Script::new());
            let fixture = CoordinatorFixture::new(
                &[("uri", &server.url())],
                Some(oauth2_identity("client", "private-secret")),
                RestHttpClient::new().unwrap(),
            )
            .await;
            let first = Port::new(Some(selected.clone()), false);
            let other = Port::new(
                Some(ConnectorError::new(
                    ConnectorErrorKind::PermissionDenied,
                    "other request refusal",
                )),
                true,
            );
            let a = first.context();
            let b = other.context();
            let mut starter = Box::pin(fixture.endpoints.binding_in(&a));
            let mut waiter = Box::pin(fixture.endpoints.binding_in(&b));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(starter.as_mut().poll(&mut cx).is_pending());
            assert!(waiter.as_mut().poll(&mut cx).is_pending());
            assert_eq!(first.seen.lock().unwrap().len(), 1);
            assert!(other.seen.lock().unwrap().is_empty());
            drop(starter);
            first.release();
            assert_eq!(waiter.await.unwrap_err(), selected);
            assert!(
                other.seen.lock().unwrap().is_empty(),
                "joining never borrows another request's admission authority"
            );
            assert!(server.requests().is_empty());
        }
    }
}
