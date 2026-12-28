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

use axum::http::HeaderMap;
use std::net::SocketAddr;

/// Facts supplied by the accepting socket before any forwarding decisions.
#[derive(Clone, Copy, Debug)]
pub struct ConnectionFacts {
    pub peer: SocketAddr,
    pub tls: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Insecure,
    Password,
    Jwt,
    FixedManagement,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestIdentity {
    pub principal: String,
    pub mapped_user: String,
    pub original_user: String,
    pub user: String,
    pub groups: Vec<String>,
    pub method: Method,
    pub secure: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthenticationError {
    Disabled,
    Unauthorized(Challenges),
    PermissionDenied,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityUse {
    Statement,
    ManagementRead,
    ManagementWrite,
}

#[async_trait::async_trait]
pub trait Authenticator: Send + Sync {
    fn access_control(&self) -> std::sync::Arc<dyn novarocks_access_control::SystemAccessControl>;

    async fn authenticate(
        &self,
        headers: &HeaderMap,
        secure: bool,
        purpose: IdentityUse,
    ) -> Result<RequestIdentity, AuthenticationError>;
}

/// The mapped or fixed name of one web UI request. Groups and rights are
/// resolved by the operations that need them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebUiViewer(pub String);

/// Supplied by the web UI as an `Arc<dyn WebUiViewers>` request extension.
pub trait WebUiViewers: Send + Sync {
    fn viewer(&self, headers: &HeaderMap) -> Option<WebUiViewer>;
}

/// Nonempty, ordered WWW-Authenticate values for the methods attempted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Challenges {
    Basic,
    Bearer,
    BasicThenBearer,
    BearerThenBasic,
}

impl Challenges {
    pub fn for_methods(methods: &[Method]) -> Self {
        let mut result = None;
        for method in methods {
            result = Some(match (result, method) {
                (None, Method::Jwt) => Self::Bearer,
                (None, _) => Self::Basic,
                (Some(Self::Basic), Method::Jwt) => Self::BasicThenBearer,
                (Some(Self::Bearer), Method::Insecure | Method::Password) => Self::BearerThenBasic,
                (Some(current), _) => current,
            });
        }
        result.expect("authentication requires at least one method")
    }
}
