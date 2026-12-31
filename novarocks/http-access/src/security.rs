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

use axum::http::{HeaderMap, HeaderValue};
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
    OAuth2,
    FixedManagement,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestIdentity {
    pub principal: String,
    pub mapped_user: String,
    pub original_user: String,
    pub original_groups: std::sync::Arc<[String]>,
    pub user: String,
    pub groups: Vec<String>,
    pub method: Method,
    pub secure: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthenticationError {
    InvalidOrigin,
    Disabled,
    Unauthorized(Challenges),
    PermissionDenied,
    /// A security source refused the role's own credentials. Retrying cannot help.
    ServiceCredentialRejected,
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
        origin: &crate::PublicOrigin,
        purpose: IdentityUse,
    ) -> Result<RequestIdentity, AuthenticationError>;
}

/// Identity verified for this request. Only query handlers resolve groups
/// and check whether this principal may act as the mapped user.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebUiViewer {
    pub principal: String,
    pub user: String,
}

impl WebUiViewer {
    pub fn local(user: String) -> Self {
        Self {
            principal: user.clone(),
            user,
        }
    }
}

/// A matched UI handler receives the viewer. Cookie cleanup stays in the HTTP layer.
#[async_trait::async_trait]
pub trait WebUiViewers: Send + Sync {
    async fn viewer(
        &self,
        origin: &crate::PublicOrigin,
        method: &axum::http::Method,
        uri: &axum::http::Uri,
        headers: &HeaderMap,
    ) -> Result<(WebUiViewer, Vec<axum::http::HeaderValue>), axum::response::Response>;
}

/// Ordered distinct WWW-Authenticate values. Two Bearer methods can
/// advertise different parameters, so the scheme alone is not the identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Challenges(pub(crate) std::sync::Arc<[HeaderValue]>);

impl Challenges {
    /// Materialize request-specific fields only on an actual challenge.
    pub fn resolve_oauth2(
        &mut self,
        original: &HeaderValue,
        value: impl FnOnce() -> Option<HeaderValue>,
    ) -> Result<(), AuthenticationError> {
        if let Some(index) = self.0.iter().position(|v| v == original) {
            std::sync::Arc::make_mut(&mut self.0)[index] =
                value().ok_or(AuthenticationError::InvalidOrigin)?;
        }
        Ok(())
    }

    pub fn basic() -> Self {
        Self::for_methods(&[Method::Password], None)
    }

    pub fn for_methods(methods: &[Method], oauth2: Option<&HeaderValue>) -> Self {
        let mut values = Vec::new();
        for method in methods {
            let value = match method {
                Method::Password | Method::Insecure => {
                    HeaderValue::from_static("Basic realm=\"Trino\"")
                }
                Method::Jwt => {
                    HeaderValue::from_static("Bearer realm=\"Trino\", token_type=\"JWT\"")
                }
                Method::OAuth2 => oauth2.expect("initialized OAuth2 challenge").clone(),
                Method::FixedManagement => unreachable!("management is not a login method"),
            };
            if !values.contains(&value) {
                values.push(value);
            }
        }
        Self(values.into())
    }
}
