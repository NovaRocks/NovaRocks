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

//! HTTP access decisions made before request-body or application state access.

mod security;
pub use security::*;
mod origin;
pub use origin::{ClientAddress, PublicOrigin};
use std::sync::Arc;

use axum::{
    Router,
    extract::Request,
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::MethodRouter,
};

pub const WORKER_ANNOUNCE_PATH: &str = "/novarocks/v1/announce";
pub const CLUSTER_PATH: &str = "/novarocks/v1/cluster";
pub const WORKERS_PATH: &str = "/novarocks/v1/workers";
pub const MEMORY_AUTHORITY_PATH: &str = "/novarocks/v1/memory/authority";
pub const CATALOG_ACTIVITY_PATH: &str = "/novarocks/v1/catalogs/activity";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpRole {
    Coordinator,
    Worker,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ForwardedPolicy {
    #[default]
    Reject,
    Ignore,
    Accept,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ListenerPurpose {
    Primary(HttpRole),
    Diagnostics,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessLevel {
    Public,
    ManagementRead,
    Statement,
    Continuation,
    ManagementWrite,
    /// A browser viewer named by the web UI's own login method.
    WebUi,
}

#[derive(Clone)]
pub struct LocalBaseUri(String);

impl LocalBaseUri {
    pub fn into_string(self) -> String {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HttpAccess {
    purpose: ListenerPurpose,
    forwarded: ForwardedPolicy,
}

impl HttpAccess {
    pub fn primary(role: HttpRole, forwarded: ForwardedPolicy) -> Self {
        Self {
            purpose: ListenerPurpose::Primary(role),
            forwarded,
        }
    }

    pub fn diagnostics() -> Self {
        Self {
            purpose: ListenerPurpose::Diagnostics,
            forwarded: ForwardedPolicy::Reject,
        }
    }

    /// Attach an access level to the supplied methods of this template. Axum's
    /// implicit HEAD inherits its GET middleware; its method fallback is left alone.
    pub fn route<S>(
        self,
        router: Router<S>,
        path: &str,
        level: AccessLevel,
        methods: MethodRouter<S>,
    ) -> Router<S>
    where
        S: Clone + Send + Sync + 'static,
    {
        if self.purpose == ListenerPurpose::Diagnostics
            || matches!(
                level,
                AccessLevel::Statement | AccessLevel::Continuation | AccessLevel::WebUi
            ) && self.purpose == ListenerPurpose::Primary(HttpRole::Worker)
        {
            return router;
        }
        router.route(
            path,
            methods.route_layer(middleware::from_fn(
                move |mut request: Request, next: Next| async move {
                    if level == AccessLevel::WebUi {
                        return web_ui(request, next).await;
                    }
                    let purpose = match level {
                        AccessLevel::Statement => Some(IdentityUse::Statement),
                        AccessLevel::ManagementRead => Some(IdentityUse::ManagementRead),
                        AccessLevel::ManagementWrite => Some(IdentityUse::ManagementWrite),
                        AccessLevel::Public | AccessLevel::Continuation | AccessLevel::WebUi => {
                            None
                        }
                    };
                    if let Some(purpose) = purpose {
                        let Some(auth) = request
                            .extensions()
                            .get::<Arc<dyn Authenticator>>()
                            .cloned()
                        else {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        };
                        let Some(origin) = request.extensions().get::<PublicOrigin>() else {
                            return StatusCode::BAD_REQUEST.into_response();
                        };
                        let result = auth.authenticate(request.headers(), origin, purpose).await;
                        request.headers_mut().remove(header::AUTHORIZATION);
                        match result {
                            Ok(identity) => {
                                request.extensions_mut().insert(auth.access_control());
                                request.extensions_mut().insert(identity);
                            }
                            Err(AuthenticationError::PermissionDenied)
                                if level == AccessLevel::Statement
                                    && request.method() == axum::http::Method::POST =>
                            {
                                request.extensions_mut().insert(ImpersonationDenied);
                            }
                            // Trino reports this as an internal error of a
                            // submission and as a refusal everywhere else.
                            Err(AuthenticationError::ServiceCredentialRejected)
                                if level == AccessLevel::Statement
                                    && request.method() == axum::http::Method::POST =>
                            {
                                return (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    "Access Denied: Invalid credentials",
                                )
                                    .into_response();
                            }
                            Err(
                                AuthenticationError::Disabled
                                | AuthenticationError::PermissionDenied
                                | AuthenticationError::ServiceCredentialRejected,
                            ) => return StatusCode::FORBIDDEN.into_response(),
                            Err(AuthenticationError::Unauthorized(challenges)) => {
                                return unauthorized(challenges);
                            }
                            Err(AuthenticationError::InvalidOrigin) => {
                                return StatusCode::BAD_REQUEST.into_response();
                            }
                            Err(AuthenticationError::Unavailable) => {
                                return StatusCode::SERVICE_UNAVAILABLE.into_response();
                            }
                        }
                    }
                    next.run(request).await
                },
            )),
        )
    }

    /// Internal routes require an explicit grant from their action owner at
    /// assembly, plus its credential check before any request-body poll.
    pub fn internal_route<S, F>(
        self,
        router: Router<S>,
        path: &str,
        methods: MethodRouter<S>,
        authorize: F,
    ) -> Router<S>
    where
        S: Clone + Send + Sync + 'static,
        F: Fn(&HeaderMap) -> bool + Clone + Send + Sync + 'static,
    {
        if self.purpose != ListenerPurpose::Diagnostics {
            return router;
        }
        router.route(
            path,
            methods.route_layer(middleware::from_fn(move |request: Request, next: Next| {
                let authorized = request
                    .headers()
                    .get_all(header::AUTHORIZATION)
                    .iter()
                    .count()
                    == 1
                    && authorize(request.headers());
                async move {
                    if authorized {
                        next.run(request).await
                    } else {
                        StatusCode::UNAUTHORIZED.into_response()
                    }
                }
            })),
        )
    }

    /// Mount a coordinator-only action. Its handler authenticates the worker
    /// and keeps the verified identity with the registration request.
    pub fn worker_announce_route<S>(self, router: Router<S>, method: MethodRouter<S>) -> Router<S>
    where
        S: Clone + Send + Sync + 'static,
    {
        if self.purpose == ListenerPurpose::Primary(HttpRole::Coordinator) {
            router.route(WORKER_ANNOUNCE_PATH, method)
        } else {
            router
        }
    }

    /// Apply the listener-wide checks once, after all its routers are merged.
    pub fn finish(self, router: Router) -> Router {
        router.layer(middleware::from_fn(
            move |mut request: Request, next: Next| async move {
                // Airlift 451 REJECT matches every X-Forwarded-* header.
                if self.forwarded == ForwardedPolicy::Reject
                    && request.headers().keys().any(is_forwarding_header)
                {
                    return StatusCode::NOT_ACCEPTABLE.into_response();
                }
                if self.purpose != ListenerPurpose::Diagnostics {
                    let connection = request.extensions().get::<ConnectionFacts>().copied();
                    let tls = connection.is_some_and(|facts| facts.tls);
                    if let Some(origin) =
                        PublicOrigin::resolve(request.headers(), tls, self.forwarded)
                    {
                        request.extensions_mut().insert(origin);
                    } else if request.headers().contains_key(header::HOST)
                        || self.forwarded == ForwardedPolicy::Accept
                    {
                        return StatusCode::BAD_REQUEST.into_response();
                    }
                    if let Some(address) = ClientAddress::resolve(
                        request.headers(),
                        connection.map(|facts| facts.peer),
                        self.forwarded,
                    ) {
                        request.extensions_mut().insert(address);
                    }
                }
                next.run(request).await
            },
        ))
    }
}

/// The SQL protocol reports this failure as an unregistered QueryResults.
#[derive(Clone, Copy)]
pub struct ImpersonationDenied;

/// Neither SQL credentials nor management identities select the viewer.
async fn web_ui(mut request: Request, next: Next) -> Response {
    let Some(viewers) = request.extensions().get::<Arc<dyn WebUiViewers>>().cloned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(origin) = request.extensions().get::<PublicOrigin>() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let uri = request
        .extensions()
        .get::<axum::extract::OriginalUri>()
        .map_or(request.uri(), |original| &original.0);
    let (viewer, cleanup) = match viewers
        .viewer(origin, request.method(), uri, request.headers())
        .await
    {
        Ok(viewer) => viewer,
        Err(response) => return response,
    };
    request.headers_mut().remove(header::AUTHORIZATION);
    request.headers_mut().remove(header::COOKIE);
    request.extensions_mut().insert(viewer);
    let mut response = next.run(request).await;
    for cookie in cleanup {
        response.headers_mut().append(header::SET_COOKIE, cookie);
    }
    response
}

fn is_forwarding_header(name: &header::HeaderName) -> bool {
    name.as_str().starts_with("x-forwarded-")
}

/// Use the ordered challenges from the selected authentication methods.
pub fn unauthorized(challenges: Challenges) -> Response {
    let mut response = (StatusCode::UNAUTHORIZED, "Authentication required").into_response();
    for value in challenges.0.iter() {
        response
            .headers_mut()
            .append(header::WWW_AUTHENTICATE, value.clone());
    }
    response
}

#[cfg(test)]
mod tests;

mod node_info;
pub use node_info::{NodeInfo, NodeInfoLifecycle, NodeShutdownOutcome, RequestNodeShutdown};
