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

use axum::http::{HeaderMap, header};
use base64::{Engine, alphabet, engine::DecodePaddingMode, engine::GeneralPurpose};

const X_TRINO_ORIGINAL_USER: &str = "x-trino-original-user";
const X_TRINO_USER: &str = "x-trino-user";
const BASIC: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    base64::engine::general_purpose::PAD.with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Self-reported identity scoped to management reads on an HTTP listener.
#[derive(Clone)]
pub struct ManagementIdentity(String);

impl ManagementIdentity {
    pub(super) fn from_headers(headers: &HeaderMap) -> Option<Self> {
        let original = one_header(headers, X_TRINO_ORIGINAL_USER)?.filter(|user| !user.is_empty());
        let requested = one_header(headers, X_TRINO_USER)?.filter(|user| !user.is_empty());
        let user = match one_header(headers, header::AUTHORIZATION.as_str())? {
            Some(credentials) => basic_username(credentials)?,
            None => original.or(requested)?.to_owned(),
        };
        if user.trim().is_empty()
            || user.chars().any(char::is_control)
            || original
                .into_iter()
                .chain(requested)
                .any(|name| name != user)
        {
            return None;
        }
        Some(Self(user))
    }

    pub fn username(&self) -> &str {
        &self.0
    }
}

/// Absent and malformed headers are distinct because a malformed value must
/// prevent falling through to another identity source.
fn one_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<Option<&'a str>> {
    let mut values = headers.get_all(name).iter();
    let first = values.next();
    if values.next().is_some() {
        return None;
    }
    match first {
        Some(value) => value.to_str().ok().map(Some),
        None => Some(None),
    }
}

fn basic_username(authorization: &str) -> Option<String> {
    let (scheme, encoded) = authorization.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    let decoded = BASIC.decode(encoded.trim()).ok()?;
    let mut parts = decoded.splitn(2, |byte| *byte == b':');
    let user = parts.next()?;
    if parts.next().is_some_and(|password| !password.is_empty()) {
        return None;
    }
    // Trino clients commonly send Basic credentials in ISO-8859-1.
    Some(user.iter().copied().map(char::from).collect())
}
