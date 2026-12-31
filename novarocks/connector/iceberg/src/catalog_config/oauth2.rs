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

use std::fmt;

use novarocks_fs::SecretValue;

/// Connector-owned role-local inputs. The configured bearer and client
/// credentials may both be needed by the same authorization session.
#[derive(Clone, Debug)]
pub struct IcebergOAuth2Identity {
    credential: Option<IcebergOAuth2Credential>,
    token: Option<SecretValue>,
    scope: Option<SecretValue>,
}

#[derive(Clone, Debug)]
pub struct IcebergOAuth2Credential {
    client_id: Option<SecretValue>,
    client_secret: SecretValue,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergOAuth2IdentityError {
    MissingCredentialOrToken,
    TokenWithScope,
}

impl fmt::Display for IcebergOAuth2IdentityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::MissingCredentialOrToken => "Iceberg OAuth2 requires a credential or a token",
            Self::TokenWithScope => {
                "Iceberg OAuth2 scope is only applicable when using a credential without a token"
            }
        })
    }
}

impl std::error::Error for IcebergOAuth2IdentityError {}

impl IcebergOAuth2Identity {
    pub fn try_new(
        credential: Option<&str>,
        token: Option<&str>,
        scope: Option<&str>,
    ) -> Result<Self, IcebergOAuth2IdentityError> {
        if credential.is_none() && token.is_none() {
            return Err(IcebergOAuth2IdentityError::MissingCredentialOrToken);
        }
        if token.is_some() && scope.is_some() {
            return Err(IcebergOAuth2IdentityError::TokenWithScope);
        }
        Ok(Self {
            credential: credential.map(IcebergOAuth2Credential::parse),
            token: token.map(SecretValue::new),
            scope: scope.map(SecretValue::new),
        })
    }

    pub fn credential(&self) -> Option<&IcebergOAuth2Credential> {
        self.credential.as_ref()
    }

    pub fn token(&self) -> Option<&SecretValue> {
        self.token.as_ref()
    }

    pub fn scope(&self) -> Option<&SecretValue> {
        self.scope.as_ref()
    }
}

impl IcebergOAuth2Credential {
    pub(crate) fn parse(value: &str) -> Self {
        let (client_id, client_secret) = match value.split_once(':') {
            Some((id, secret)) => (Some(SecretValue::new(id.trim())), secret),
            None => (None, value),
        };
        Self {
            client_id,
            client_secret: SecretValue::new(client_secret.trim()),
        }
    }

    pub fn client_id(&self) -> Option<&SecretValue> {
        self.client_id.as_ref()
    }

    pub fn client_secret(&self) -> &SecretValue {
        &self.client_secret
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retains_bearer_and_a_secret_only_credential() {
        let identity =
            IcebergOAuth2Identity::try_new(Some(" config-secret "), Some("config-token"), None)
                .unwrap();
        let credential = identity.credential().unwrap();
        assert!(credential.client_id().is_none());
        assert_eq!(credential.client_secret().expose_secret(), "config-secret");
        assert_eq!(identity.token().unwrap().expose_secret(), "config-token");
        let debug = format!("{identity:?}");
        assert!(!debug.contains("config-secret"));
        assert!(!debug.contains("config-token"));
    }

    #[test]
    fn splits_only_the_first_separator() {
        let identity =
            IcebergOAuth2Identity::try_new(Some(" client : secret:part "), None, Some("scope"))
                .unwrap();
        let credential = identity.credential().unwrap();
        assert_eq!(credential.client_id().unwrap().expose_secret(), "client");
        assert_eq!(credential.client_secret().expose_secret(), "secret:part");
        assert_eq!(identity.scope().unwrap().expose_secret(), "scope");
    }

    #[test]
    fn rejects_missing_identity_and_token_with_scope() {
        assert_eq!(
            IcebergOAuth2Identity::try_new(None, None, None).unwrap_err(),
            IcebergOAuth2IdentityError::MissingCredentialOrToken,
        );
        assert_eq!(
            IcebergOAuth2Identity::try_new(Some("client:secret"), Some("token"), Some("scope"))
                .unwrap_err(),
            IcebergOAuth2IdentityError::TokenWithScope,
        );
    }
}
