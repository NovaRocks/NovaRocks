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
    body, query_detail,
    registry::TrinoQueryRegistry,
    request::{ParsedStatementRequest, QueryTextLimit, StatementBody, statement_principal},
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
use novarocks_http_access::{AccessLevel, HttpAccess, LocalBaseUri};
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
            AccessLevel::AuthenticatedUser,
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
            AccessLevel::AuthenticatedUser,
            get(next).delete(cancel).head(heartbeat),
        )
        .with_state(Arc::clone(&registry));
    let detail = access.route(
        Router::new(),
        QUERY_DETAIL,
        AccessLevel::AuthenticatedUser,
        get(query).delete(manage_query),
    );
    let detail = access
        .route(
            detail,
            KILL_QUERY,
            AccessLevel::AuthenticatedUser,
            put(manage_query),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(registry);
    submission.merge(continuation).merge(detail)
}

/// Classifies known SQL methods for refusal on the primary listener. That
/// listener never receives the local client query registry.
pub fn primary_statement_refusals(access: HttpAccess) -> Router {
    async fn forbidden() -> StatusCode {
        StatusCode::FORBIDDEN
    }
    let router = access.route(
        Router::new(),
        STATEMENT,
        AccessLevel::AuthenticatedUser,
        post(forbidden).head(forbidden),
    );
    let router = access.route(
        router,
        EXECUTING,
        AccessLevel::AuthenticatedUser,
        get(forbidden).delete(forbidden).head(forbidden),
    );
    let router = access.route(
        router,
        QUERY_DETAIL,
        AccessLevel::AuthenticatedUser,
        get(forbidden).delete(forbidden),
    );
    access.route(
        router,
        KILL_QUERY,
        AccessLevel::AuthenticatedUser,
        put(forbidden),
    )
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
    Extension(base): Extension<LocalBaseUri>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let registry = state.registry;
    let principal = match statement_principal(&headers, &registry.user) {
        Ok(principal) => principal,
        Err(error) => return (error.status, error.message).into_response(),
    };
    let body = match read_statement_body(body, state.limit).await {
        Ok(body) => body,
        Err(error) => return error.into_response(),
    };
    let request = match ParsedStatementRequest::parse_with_principal(
        &headers,
        body,
        principal,
        state.limit,
    ) {
        Ok(request) => request,
        Err(error) => return (error.status, error.message).into_response(),
    };
    let page = registry.register(request, base.into_string());
    body::response(page, Arc::new(Notify::new()))
}
async fn next(
    State(registry): State<Arc<TrinoQueryRegistry>>,
    Path((id, slug, token)): Path<(String, String, String)>,
) -> Response {
    let Ok(token) = token.parse::<u64>() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(entry) = registry.lookup(&id, &slug) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match registry.get(&entry, token).await {
        Ok(page) => body::response(page, Arc::clone(&entry.progress)),
        Err(status) => status.into_response(),
    }
}

async fn query(
    State(registry): State<Arc<TrinoQueryRegistry>>,
    Path(id): Path<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let principal = match statement_principal(&headers, &registry.user) {
        Ok(principal) => principal,
        Err(error) => return (error.status, error.message).into_response(),
    };
    let pruned = match query.as_deref() {
        None | Some("" | "pruned=false") => false,
        Some("pruned=true") => true,
        Some(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    query_detail::response(registry.control(), &principal, &id, pruned)
}

async fn manage_query(
    State(registry): State<Arc<TrinoQueryRegistry>>,
    Path(id): Path<String>,
    request: axum::extract::Request,
) -> Response {
    let user = match statement_principal(request.headers(), &registry.user) {
        Ok(user) => user,
        Err(error) => return (error.status, error.message).into_response(),
    };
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
        .request_query_cancellation(&id, action, ClientQueryTime::now())
    {
        Ok(_) | Err(KillClientQueryError::NotRunning | KillClientQueryError::NotFound)
            if delete =>
        {
            StatusCode::NO_CONTENT
        }
        Ok(_) => StatusCode::ACCEPTED,
        Err(KillClientQueryError::NotRunning) => StatusCode::CONFLICT,
        Err(KillClientQueryError::NotFound) => StatusCode::GONE,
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
    if token.parse::<u64>().is_err() {
        return StatusCode::NOT_FOUND;
    }
    let Some(entry) = registry.lookup(&id, &slug) else {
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
    if let Some(entry) = registry.lookup(&id, &slug)
        && registry.heartbeat(&entry, token).await
    {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

#[cfg(test)]
mod tests;
