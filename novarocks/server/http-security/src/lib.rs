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

//! Per-role inbound HTTP security and transport.

mod auth;
pub mod compute;
pub mod config;
pub mod files;
mod jwt;
pub use jwt::{RefreshStatus, UiSessionKey};
mod ldap;
mod mapping;
mod oauth2;
pub use oauth2::{OAuth2CookieIssuer, OAuth2UiAccess};
pub mod outbound;
mod snapshot;
mod store;
pub mod tls;
pub mod transport;
pub use auth::{AuthenticationSource, PasswordFailure, PreparedAuthentication, RoleAuthentication};
pub use mapping::MappingError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DirectoryResult {
    Accept,
    Reject,
    DirectoryFailure,
    LocalUnavailable,
}
