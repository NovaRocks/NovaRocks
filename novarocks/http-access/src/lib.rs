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
mod host;
mod identity;

use axum::{
    Router,
    extract::Request,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::MethodRouter,
};

pub use identity::ManagementIdentity;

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
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ListenerPurpose {
    Primary(HttpRole),
    LocalClient,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessLevel {
    Public,
    ManagementRead,
    AuthenticatedUser,
    ManagementWrite,
}

/// Validated authority from this local request. Page URLs retain this authority
/// across a loopback port forward.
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
    management_read_enabled: bool,
}

impl HttpAccess {
    pub fn primary(
        role: HttpRole,
        forwarded: ForwardedPolicy,
        management_read_enabled: bool,
    ) -> Self {
        Self {
            purpose: ListenerPurpose::Primary(role),
            forwarded,
            management_read_enabled,
        }
    }

    pub fn local_client(forwarded: ForwardedPolicy) -> Self {
        Self {
            purpose: ListenerPurpose::LocalClient,
            forwarded,
            management_read_enabled: true,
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
        if level == AccessLevel::ManagementWrite
            || level == AccessLevel::AuthenticatedUser
                && self.purpose == ListenerPurpose::Primary(HttpRole::Worker)
        {
            return router;
        }
        router.route(
            path,
            methods.route_layer(middleware::from_fn(
                move |mut request: Request, next: Next| async move {
                    match level {
                        AccessLevel::Public => {}
                        AccessLevel::ManagementRead => {
                            if !self.management_read_enabled {
                                return StatusCode::FORBIDDEN.into_response();
                            }
                            let Some(identity) =
                                ManagementIdentity::from_headers(request.headers())
                            else {
                                return unauthorized_management_read();
                            };
                            request.extensions_mut().insert(identity);
                        }
                        AccessLevel::AuthenticatedUser => {
                            if self.purpose != ListenerPurpose::LocalClient {
                                return StatusCode::FORBIDDEN.into_response();
                            }
                            // Statement and continuation identities are checked by
                            // their respective local protocol owners.
                        }
                        AccessLevel::ManagementWrite => unreachable!("write routes are unmounted"),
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
        if self.purpose != ListenerPurpose::LocalClient {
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
                if self.purpose == ListenerPurpose::LocalClient {
                    let Some(base) = local_base_uri(request.headers()) else {
                        return (
                            StatusCode::FORBIDDEN,
                            "Host must name localhost, 127.0.0.1, or [::1]",
                        )
                            .into_response();
                    };
                    request.extensions_mut().insert(base);
                }
                // Airlift 451 REJECT matches every X-Forwarded-* header.
                if self.forwarded == ForwardedPolicy::Reject
                    && request.headers().keys().any(is_forwarding_header)
                {
                    return StatusCode::NOT_ACCEPTABLE.into_response();
                }
                next.run(request).await
            },
        ))
    }
}

fn local_base_uri(headers: &HeaderMap) -> Option<LocalBaseUri> {
    let mut hosts = headers.get_all(header::HOST).iter();
    let value = hosts.next()?.to_str().ok()?;
    if hosts.next().is_some() {
        return None;
    }
    host::base_uri(value).map(LocalBaseUri)
}

fn is_forwarding_header(name: &header::HeaderName) -> bool {
    name.as_str().starts_with("x-forwarded-")
}

fn unauthorized_management_read() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"Trino\""),
        )],
        "Management reads require an explicit username",
    )
        .into_response()
}

#[cfg(test)]
mod tests;

mod node_info;
pub use node_info::{NodeInfo, NodeInfoLifecycle};
