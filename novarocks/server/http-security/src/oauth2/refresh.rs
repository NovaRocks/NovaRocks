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

//! Refresh credentials stay inside the role and are never part of a SQL identity.
// Design: ADR-0448 (docs/adr/ADR-0448-renew-coordinator-sessions-before-sql-admission.md)
use super::{
    Provider,
    exchange::ExchangeFailure,
    results::Outcome,
    session::{Grant, protected_header},
};
use novarocks_secret::SecretValue;
use std::time::SystemTime;

pub(crate) struct Renewal(String);

pub(crate) enum Inspection {
    Identity(String, String),
    Renew(Renewal),
    Login,
}

impl Provider {
    /// Each consumer issues independently, even if they share the same grant.
    pub(super) async fn deliver(&self, grant: &Grant) -> Option<SecretValue> {
        let Some(codec) = &self.active.get()?.session else {
            return Some(SecretValue::new(grant.access.clone()));
        };
        let claims = self.access_claims(&grant.access).await?;
        let principal = claims.get(&self.settings.principal_field)?.as_str()?;
        codec.issue(grant, principal, SystemTime::now())
    }

    pub(crate) async fn inspect(&self, token: &str, now: SystemTime) -> Inspection {
        use Inspection::{Identity, Login, Renew};
        let Some(header) = protected_header(token) else {
            return self
                .authenticate(token)
                .await
                .map_or(Login, |(p, m)| Identity(p, m));
        };
        let Some(grant) = self
            .active
            .get()
            .and_then(|e| e.session.as_ref())
            .and_then(|codec| codec.open(token, &header, now))
        else {
            return Login;
        };
        // A mapping rejection is final for this identity. Only a missing or stale
        // access identity allows the FE to submit a refresh grant.
        if now < grant.expires
            && let Some(claims) = self.access_claims(&grant.access).await
            && let Some(principal) = claims
                .get(&self.settings.principal_field)
                .and_then(|v| v.as_str())
        {
            return self
                .mapping
                .apply(principal)
                .map_or(Login, |mapped| Identity(principal.to_owned(), mapped));
        }
        grant.refresh.map_or(Login, |value| Renew(Renewal(value)))
    }

    /// None means there is no poll result and a new browser login is needed.
    pub(super) async fn renew(&self, renewal: Renewal) -> Option<Outcome> {
        match self.refresh_grant(&renewal.0).await {
            Ok(grant) => match self.deliver(&grant).await {
                Some(token) => Some(Ok(token)),
                None => {
                    tracing::warn!("OAuth2 session issuance failed after refresh");
                    None
                }
            },
            Err(ExchangeFailure::Rejected) => {
                tracing::warn!("OAuth2 refresh was rejected or returned invalid tokens");
                Some(Err("OAuth2 token refresh failed"))
            }
            Err(ExchangeFailure::Unavailable) => {
                tracing::warn!("OAuth2 refresh response unavailable or unreadable");
                None
            }
        }
    }
}
