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

use std::collections::BTreeSet;
use std::fmt;

use novarocks_spi::connector::NetworkServiceOrigin;
use url::Url;

pub const REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY: &str =
    "iceberg.rest.allowed-credential-origins";

/// The extra credential recipients explicitly approved in a deployment.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct IcebergRestCredentialOrigins(BTreeSet<NetworkServiceOrigin>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidIcebergRestCredentialOrigin;

impl fmt::Display for InvalidIcebergRestCredentialOrigin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{REST_ALLOWED_CREDENTIAL_ORIGINS_PROPERTY} requires a comma-separated list of literal HTTP(S) origins"
        )
    }
}

impl std::error::Error for InvalidIcebergRestCredentialOrigin {}

impl IcebergRestCredentialOrigins {
    pub fn parse(value: &str) -> Result<Self, InvalidIcebergRestCredentialOrigin> {
        if value.trim().is_empty() {
            return Ok(Self::default());
        }
        value
            .split(',')
            .map(|entry| parse_literal_origin(entry.trim()))
            .collect::<Result<_, _>>()
            .map(Self)
    }

    /// Public canonical declarations, in deterministic order for the version.
    pub fn iter(&self) -> impl Iterator<Item = &NetworkServiceOrigin> {
        self.0.iter()
    }

    /// Check the actual recipient against this role's deployment origin.
    pub fn permits(&self, deployed_origin: &NetworkServiceOrigin, request_url: &Url) -> bool {
        NetworkServiceOrigin::from_selected_url(request_url)
            .is_ok_and(|recipient| &recipient == deployed_origin || self.0.contains(&recipient))
    }
}

fn parse_literal_origin(
    value: &str,
) -> Result<NetworkServiceOrigin, InvalidIcebergRestCredentialOrigin> {
    let (_, authority) = value
        .split_once("://")
        .ok_or(InvalidIcebergRestCredentialOrigin)?;
    let authority = authority.strip_suffix('/').unwrap_or(authority);
    if authority.is_empty()
        || authority.chars().any(|ch| {
            ch.is_control()
                || ch.is_whitespace()
                || matches!(ch, '/' | '\\' | '@' | '?' | '#' | '*')
        })
    {
        return Err(InvalidIcebergRestCredentialOrigin);
    }
    let url = Url::parse(value).map_err(|_| InvalidIcebergRestCredentialOrigin)?;
    if url.host_str().is_none_or(|host| host.contains('*')) {
        return Err(InvalidIcebergRestCredentialOrigin);
    }
    NetworkServiceOrigin::from_selected_url(&url).map_err(|_| InvalidIcebergRestCredentialOrigin)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extra_origins_are_canonicalized_and_sorted() {
        let origins = IcebergRestCredentialOrigins::parse(
            " https://Creds.Example:443/,http://[::1]:8080,https://creds.example ",
        )
        .unwrap();
        let names = origins
            .iter()
            .map(NetworkServiceOrigin::as_str)
            .collect::<Vec<_>>();
        assert_eq!(names, ["http://[::1]:8080", "https://creds.example"]);
        assert!(
            IcebergRestCredentialOrigins::parse("")
                .unwrap()
                .iter()
                .next()
                .is_none()
        );
    }

    #[test]
    fn only_literal_origins_are_allowed() {
        for value in [
            "${ENV:CREDENTIAL_ORIGIN}",
            "https://user@creds.example",
            "https://creds.example/credentials",
            "https://creds.example/.",
            "https://creds.example/?x=y",
            "https://creds.example/#x",
            "https://*.example",
            "https://%2A.example",
            "https:///creds.example",
            "https://creds.example\\",
            "https://c red.example",
            "https://creds.example,",
            "ftp://creds.example",
        ] {
            assert!(
                IcebergRestCredentialOrigins::parse(value).is_err(),
                "{value}"
            );
        }
    }

    #[test]
    fn checks_the_complete_origin_of_the_actual_recipient() {
        let deployed = NetworkServiceOrigin::from_selected_url(
            &Url::parse("https://catalog.example:443/warehouse").unwrap(),
        )
        .unwrap();
        let extras = IcebergRestCredentialOrigins::parse("https://creds.example").unwrap();
        for allowed in [
            "https://catalog.example/prefix",
            "https://creds.example:443/acquire",
        ] {
            assert!(extras.permits(&deployed, &Url::parse(allowed).unwrap()));
        }
        for denied in [
            "http://catalog.example",
            "https://creds.example:8443",
            "https://other.example",
        ] {
            assert!(!extras.permits(&deployed, &Url::parse(denied).unwrap()));
        }
    }
}
