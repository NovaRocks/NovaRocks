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

//! Only the authorization parameters consumed by a role may cross discovery.
//! Service credentials and the permitted endpoint always belong to the deployment.

use super::*;

pub(super) const TIMEOUT: &str = "auth.session-timeout-ms";
const MAX_RETRIES: &str = "rest.client.max-retries";
const REFRESH: &str = "token-refresh-enabled";
const EXCHANGE: &str = "token-exchange-enabled";
const EXPIRES: &str = "token-expires-in-ms";

pub(crate) use novarocks_connector_api::connector::CredentialSessionPolicy as SessionPolicy;

impl RestAuthOwner {
    pub(crate) fn client_parameters(&self, merged: &mut HashMap<String, Option<String>>) {
        let Some(access) = &self.access else { return };
        merged.insert(MAX_RETRIES.to_owned(), Some(access.max_retries.to_string()));
        merged.insert(
            TIMEOUT.to_owned(),
            Some(access.session_timeout_ms().to_string()),
        );
        if let Some(auth) = access.oauth2() {
            // An explicit role-local endpoint wins over catalog defaults.
            // Keep the actual URI private and resolve it after routing.
            if auth.server_uri().is_some() {
                merged.remove(PROP_OAUTH2_SERVER_URI);
            }
            for (key, enabled) in [
                (REFRESH, auth.token_refresh_enabled()),
                (EXCHANGE, auth.token_exchange_enabled()),
            ] {
                merged.insert(key.to_owned(), Some(enabled.to_string()));
            }
            if let Some(scope) = auth.identity().scope() {
                merged.insert(
                    PROP_SCOPE.to_owned(),
                    Some(scope.expose_secret().to_owned()),
                );
            }
        }
    }

    pub(crate) fn apply_server_overrides(
        &self,
        merged: &mut HashMap<String, Option<String>>,
        overrides: HashMap<String, Option<String>>,
    ) {
        merged.extend(overrides);
        // A deleted endpoint selects Iceberg's default. It still has to
        // match the destination authorized by this role.
        if merged
            .get(PROP_OAUTH2_SERVER_URI)
            .is_some_and(Option::is_none)
            && self.has_deployed_oauth()
        {
            merged.insert(
                PROP_OAUTH2_SERVER_URI.to_owned(),
                Some("v1/oauth/tokens".to_owned()),
            );
        }
    }

    pub(crate) fn establish_policy(
        &self,
        merged: &HashMap<String, String>,
        uri: &str,
    ) -> Result<(), BindingFailure> {
        // Discovery uses the original client. The final client uses the merged
        // value (including a possible deletion by the server).
        let retries = merged
            .get(MAX_RETRIES)
            .map_or("5", String::as_str)
            .parse::<i32>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or(BindingFailure::InvalidServerConfig)? as u32;
        if self.has_deployed_oauth() {
            self.establish_session(merged, uri)?;
        }
        self.effective_retries.get_or_init(|| retries);
        Ok(())
    }

    fn token_endpoint(&self, uri: &str) -> Result<reqwest::Url, BindingFailure> {
        let invalid = BindingFailure::InvalidServerConfig;
        let access = self.access.as_ref().ok_or(invalid)?;
        let endpoint = match access.oauth2() {
            Some(deployment) => deployment.server_uri_for(uri).map_err(|_| invalid)?,
            None if access.signing.is_some() => {
                // The nested client never accepts a server-chosen token endpoint.
                let base = uri.trim_end_matches('/');
                reqwest::Url::parse(&format!("{base}/v1/oauth/tokens")).map_err(|_| invalid)?
            }
            None => return Err(invalid),
        };
        if endpoint.as_str() != self.persistent.token_endpoint
            && !access.allows_credential_request(&endpoint)
        {
            return Err(invalid);
        }
        Ok(endpoint)
    }

    fn establish_session(
        &self,
        merged: &HashMap<String, String>,
        uri: &str,
    ) -> Result<(), BindingFailure> {
        let persistent = &self.persistent;
        let invalid = BindingFailure::InvalidServerConfig;
        let endpoint = self.token_endpoint(uri)?;
        if let Some(supplied) = merged.get(PROP_OAUTH2_SERVER_URI) {
            let resolved = if supplied.starts_with("http://") || supplied.starts_with("https://") {
                supplied.clone()
            } else {
                format!("{}/{}", uri.trim_end_matches('/'), supplied)
            };
            if reqwest::Url::parse(&resolved).ok().as_ref() != Some(&endpoint) {
                return Err(invalid);
            }
        }
        let flag = |name| match merged.get(name) {
            None => Ok(true),
            Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
            Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
            _ => Err(invalid),
        };
        let scope = merged.get(PROP_SCOPE).map_or(DEFAULT_SCOPE, String::as_str);
        let policy = SessionPolicy {
            catalog_uri_override: (uri != persistent.uri()).then(|| uri.to_string()),
            timeout_ms: merged
                .get(TIMEOUT)
                .map(|s| s.parse::<u64>())
                .transpose()
                .map_err(|_| invalid)?
                .unwrap_or(3_600_000),
            refresh: flag(REFRESH)?,
            exchange: flag(EXCHANGE)?,
            expires_in_ms: merged
                .get(EXPIRES)
                .map(|s| s.parse::<i64>())
                .transpose()
                .map_err(|_| invalid)?,
            scope: (scope != persistent.scope.expose_secret()).then(|| scope.to_owned()),
            audience: merged.get(PROP_AUDIENCE).cloned(),
            resource: merged.get(PROP_RESOURCE).cloned(),
        };
        self.install_policy(policy, uri)
    }

    pub(crate) fn install_policy(
        &self,
        policy: SessionPolicy,
        uri: &str,
    ) -> Result<(), BindingFailure> {
        if self.access.is_none() {
            return Err(BindingFailure::InvalidServerConfig);
        }
        if !self.has_deployed_oauth() {
            return Ok(());
        }
        let mut config = (*self.persistent).clone();
        config.token_endpoint = self.token_endpoint(uri)?.to_string();
        if let Some(scope) = &policy.scope {
            config.scope = SecretValue::new(scope.as_str());
        }
        config.audience = policy.audience.clone();
        config.resource = policy.resource.clone();
        let (installed, _) = self
            .effective
            .get_or_init(|| (policy.clone(), Arc::new(config)));
        if installed != &policy {
            return Err(BindingFailure::InvalidServerConfig);
        }
        Ok(())
    }

    pub(crate) fn effective_policy(&self) -> Option<&SessionPolicy> {
        self.effective.get().map(|entry| &entry.0)
    }
}

pub(super) fn delegation(headers: &mut HeaderMap, enabled: bool) {
    use super::super::binding::X_ICEBERG_ACCESS_DELEGATION;
    if enabled {
        headers.insert(
            X_ICEBERG_ACCESS_DELEGATION,
            HeaderValue::from_static("vended-credentials"),
        );
    } else {
        headers.remove(X_ICEBERG_ACCESS_DELEGATION);
    }
}
