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
    Unauthorized,
    PermissionDenied,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityUse {
    Statement,
    ManagementRead,
}

#[async_trait::async_trait]
pub trait Authenticator: Send + Sync {
    async fn authenticate(
        &self,
        headers: &HeaderMap,
        secure: bool,
        purpose: IdentityUse,
    ) -> Result<RequestIdentity, AuthenticationError>;
}
