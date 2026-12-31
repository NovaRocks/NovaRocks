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

use crate::{
    body,
    delivery::{GetError, InterruptResultRequest, ResultRequest},
    query_detail,
    registry::TrinoQueryRegistry,
    request::{ParsedStatementRequest, QueryTextLimit, StatementBody, parse_extra_credentials},
};
use axum::{
    Extension, Router,
    body::Body,
    extract::{DefaultBodyLimit, FromRequest, Path, RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use futures::StreamExt;
use novarocks_http_access::{
    AccessLevel, HttpAccess, ImpersonationDenied, PublicOrigin, RequestIdentity,
};
use novarocks_query::query_control::{
    ClientQueryTime, KillClientQueryError, ManagementCancellationRequest,
};
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Clone)]
struct StatementState {
    registry: Arc<TrinoQueryRegistry>,
    limit: QueryTextLimit,
}

const STATEMENT: &str = "/v1/statement";
const EXECUTING: &str = "/v1/statement/executing/:id/:slug/:token";
const QUERY_DETAIL: &str = "/v1/query/:id";
const KILL_QUERY: &str = "/v1/query/:id/killed";

pub(crate) fn routes(
    registry: Arc<TrinoQueryRegistry>,
    limit: QueryTextLimit,
    access: HttpAccess,
) -> Router {
    let submission = access
        .route(
            Router::new(),
            STATEMENT,
            AccessLevel::Statement,
            post(submit).head(|| async { StatusCode::OK }),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(StatementState {
            registry: Arc::clone(&registry),
            limit,
        });
    let continuation = access
        .route(
            Router::new(),
            EXECUTING,
            AccessLevel::Continuation,
            get(next).delete(cancel).head(heartbeat),
        )
        .with_state(Arc::clone(&registry));
    let detail = access.route(
        Router::new(),
        QUERY_DETAIL,
        AccessLevel::Statement,
        get(query).delete(manage_query),
    );
    let detail = access
        .route(
            detail,
            KILL_QUERY,
            AccessLevel::Statement,
            put(manage_query),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(registry);
    submission.merge(continuation).merge(detail)
}

#[derive(Debug)]
enum BodyReadError {
    Transport(axum::Error),
    InvalidUtf8,
}
impl IntoResponse for BodyReadError {
    fn into_response(self) -> Response {
        match self {
            Self::Transport(error) => (
                StatusCode::BAD_REQUEST,
                format!("Failed to buffer the request body: {error}"),
            )
                .into_response(),
            Self::InvalidUtf8 => {
                (StatusCode::BAD_REQUEST, "SQL body must be UTF-8").into_response()
            }
        }
    }
}

async fn read_statement_body(
    body: Body,
    limit: QueryTextLimit,
) -> Result<StatementBody, BodyReadError> {
    let mut chunks = body.into_data_stream();
    let mut text = Vec::new();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(BodyReadError::Transport)?;
        if chunk.len() > limit.byte_limit() - text.len() {
            // Do not retain the offending chunk or poll another body frame.
            // Dropping this original stream closes its remaining read ownership.
            return Ok(StatementBody::ByteLimitExceeded);
        }
        text.extend_from_slice(&chunk);
    }
    String::from_utf8(text)
        .map(StatementBody::Complete)
        .map_err(|_| BodyReadError::InvalidUtf8)
}

async fn submit(
    State(state): State<StatementState>,
    Extension(base): Extension<PublicOrigin>,
    denied: Option<Extension<ImpersonationDenied>>,
    admitted: Option<Extension<RequestIdentity>>,
    policy: Option<Extension<Arc<dyn novarocks_access_control::SystemAccessControl>>>,
    address: Option<Extension<novarocks_http_access::ClientAddress>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    use novarocks_http_access::Method;
    use novarocks_query::identity::{AuthenticationMethod, StatementIdentity};
    let registry = state.registry;
    if denied.is_some() {
        // Authentication succeeded. Header errors take precedence over the
        // impersonation result, but no request or credential is registered.
        if let Err(error) = parse_extra_credentials(&headers, base.secure) {
            return (error.status, error.message).into_response();
        }
        return body::response(registry.denied(&base.base), Arc::new(Notify::new()));
    }
    let Some(Extension(user)) = admitted else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let Some(Extension(policy)) = policy else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let method = match user.method {
        Method::Insecure => AuthenticationMethod::Insecure,
        Method::Password => AuthenticationMethod::Password,
        Method::Jwt => AuthenticationMethod::Jwt,
        Method::OAuth2 => AuthenticationMethod::OAuth2,
        Method::FixedManagement => return StatusCode::FORBIDDEN.into_response(),
    };
    let Ok(effective) = novarocks_connector_types::ConnectorIdentity::new(user.user, user.groups)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    registry.observation.observe_identity(&effective);
    let identity = Arc::new(StatementIdentity {
        principal: user.principal.into(),
        mapped_user: user.mapped_user.into(),
        original_user: user.original_user.into(),
        original_groups: user.original_groups,
        secure: user.secure,
        method,
        effective,
    });
    let body = match read_statement_body(body, state.limit).await {
        Ok(body) => body,
        Err(error) => return error.into_response(),
    };
    let request = match ParsedStatementRequest::parse_with_identity(
        &headers,
        body,
        Some(Arc::clone(&identity.mapped_user)),
        identity,
        policy,
        state.limit,
    ) {
        Ok(request) => request.with_client_address(address.map(|Extension(address)| address.0)),
        Err(error) => return (error.status, error.message).into_response(),
    };
    let page = registry.register(request, base.base);
    body::response(page, Arc::new(Notify::new()))
}
async fn next(
    State(registry): State<Arc<TrinoQueryRegistry>>,
    marker: Option<Extension<ResultRequest>>,
    Path((id, slug, token)): Path<(String, String, String)>,
) -> Response {
    let Ok(token) = token.parse::<u64>() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(entry) = registry.lookup(&id, &slug, token) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match registry
        .get_response(
            &entry,
            token,
            marker.as_ref().map(|request| &request.0),
            |page| body::response(page, Arc::clone(&entry.progress)),
        )
        .await
    {
        Ok(response) => response,
        Err(GetError::Status(status)) => status.into_response(),
        Err(GetError::Interrupt) => {
            let mut response = Response::new(Body::empty());
            response.extensions_mut().insert(InterruptResultRequest);
            response
        }
    }
}

type AccessPolicy = Arc<dyn novarocks_access_control::SystemAccessControl>;

async fn query(
    State(registry): State<Arc<TrinoQueryRegistry>>,
    Path(id): Path<String>,
    RawQuery(query): RawQuery,
    Extension(identity): Extension<RequestIdentity>,
    Extension(policy): Extension<AccessPolicy>,
) -> Response {
    let pruned = match query.as_deref() {
        None | Some("" | "pruned=false") => false,
        Some("pruned=true") => true,
        Some(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let Ok(subject) = novarocks_access_control::AccessSubject::new(identity.user, identity.groups)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let access = novarocks_access_control::StatementAccess { subject, policy };
    query_detail::response(registry.control(), &access, &id, pruned).await
}

async fn manage_query(
    State(registry): State<Arc<TrinoQueryRegistry>>,
    Path(id): Path<String>,
    Extension(identity): Extension<RequestIdentity>,
    Extension(policy): Extension<AccessPolicy>,
    request: axum::extract::Request,
) -> Response {
    let Ok(subject) = novarocks_access_control::AccessSubject::new(identity.user, identity.groups)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let user = Arc::clone(subject.user());
    let access = novarocks_access_control::StatementAccess { subject, policy };
    let delete = request.method() == axum::http::Method::DELETE;
    let action = if delete {
        ManagementCancellationRequest::Cancel { user }
    } else {
        // Read the original UTF-8 message only after listener and user checks.
        let message = match String::from_request(request, &()).await {
            Ok(message) => message.into_boxed_str(),
            Err(error) => return error.into_response(),
        };
        ManagementCancellationRequest::Kill { user, message }
    };
    match registry
        .control()
        .authorize_query_cancellation(&access, &id, action, ClientQueryTime::now())
        .await
        .and_then(|checked| {
            registry
                .control()
                .cancel_authorized_query(checked, ClientQueryTime::now())
        }) {
        Ok(_) | Err(KillClientQueryError::NotRunning | KillClientQueryError::NotFound)
            if delete =>
        {
            StatusCode::NO_CONTENT
        }
        Ok(_) => StatusCode::ACCEPTED,
        Err(KillClientQueryError::NotRunning) => StatusCode::CONFLICT,
        Err(KillClientQueryError::NotFound) => StatusCode::GONE,
        Err(KillClientQueryError::Authorization(_)) => StatusCode::SERVICE_UNAVAILABLE,
        Err(KillClientQueryError::PermissionDenied) => StatusCode::FORBIDDEN,
        Err(KillClientQueryError::InvalidId) => StatusCode::BAD_REQUEST,
        Err(KillClientQueryError::UnknownRequester | KillClientQueryError::Work(_)) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
    .into_response()
}

async fn cancel(
    State(registry): State<Arc<TrinoQueryRegistry>>,
    Path((id, slug, token)): Path<(String, String, String)>,
) -> StatusCode {
    let Ok(token) = token.parse::<u64>() else {
        return StatusCode::NOT_FOUND;
    };
    let Some(entry) = registry.lookup(&id, &slug, token) else {
        return StatusCode::NOT_FOUND;
    };
    if registry.cancel(&entry).await {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}
async fn heartbeat(
    State(registry): State<Arc<TrinoQueryRegistry>>,
    Path((id, slug, token)): Path<(String, String, String)>,
) -> StatusCode {
    let Ok(token) = token.parse::<u64>() else {
        return StatusCode::NOT_FOUND;
    };
    if let Some(entry) = registry.lookup(&id, &slug, token)
        && registry.heartbeat(&entry, token).await
    {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

#[cfg(test)]
pub(crate) mod tests;
