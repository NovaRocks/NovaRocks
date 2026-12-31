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

//! Form and OAuth2 sessions kept in the browser. Form tokens follow Trino 484's
//! `MultipartUiCookie`: consecutive shards named `Trino-UI-Token`, `_1`, `_2`.

pub(crate) mod oauth2;

use axum::http::{HeaderMap, HeaderValue, header};
use cookie::{Cookie, time};
use novarocks_http_security::UiSessionKey;
use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

const NAME: &str = "Trino-UI-Token";
const COOKIE_PATH: &str = "/ui";
// RFC 6265 §6.1 asks browsers for at least 4096 bytes per cookie. Trino 484
// reserves the longest shard name from it.
fn shard_bytes(base: &str) -> usize {
    4096 - (base.len() + "_999".len())
}

pub(crate) struct Sessions {
    key: UiSessionKey,
    timeout: Duration,
}

impl Sessions {
    pub(crate) fn new(key: UiSessionKey, timeout: Duration) -> Self {
        Self { key, timeout }
    }

    pub(crate) fn viewer(&self, headers: &HeaderMap, now: SystemTime) -> Option<String> {
        self.key.verify(&joined(&shards(headers, &[NAME]))?, now)
    }

    /// Shards of an earlier, longer session are removed with the same response.
    pub(crate) fn start(
        &self,
        headers: &HeaderMap,
        user: &str,
        secure: bool,
        now: SystemTime,
    ) -> Vec<HeaderValue> {
        let token = self.key.issue(user, now, self.timeout);
        let mut stale = shards(headers, &[NAME]);
        let mut cookies = Vec::new();
        for (index, part) in token.as_bytes().chunks(shard_bytes(NAME)).enumerate() {
            let name = shard_name(NAME, index);
            stale.remove(&name);
            let part = std::str::from_utf8(part).expect("a compact JWS is ASCII");
            cookies.push(set_cookie(Cookie::new(name, part), secure, COOKIE_PATH));
        }
        cookies.extend(
            stale
                .into_keys()
                .map(|name| removal(name, secure, COOKIE_PATH)),
        );
        cookies
    }
}

/// The base name is always cleared, even when the request did not carry it.
pub(crate) fn clear(headers: &HeaderMap, secure: bool) -> Vec<HeaderValue> {
    let mut present = shards(headers, &[NAME]);
    present.insert(NAME.to_owned(), String::new());
    present
        .into_keys()
        .map(|name| removal(name, secure, COOKIE_PATH))
        .collect()
}

fn shard_name(base: &str, index: usize) -> String {
    match index {
        0 => base.to_owned(),
        _ => format!("{base}_{index}"),
    }
}

fn is_shard(base: &str, name: &str) -> bool {
    name.strip_prefix(base).is_some_and(|suffix| {
        suffix.is_empty()
            || suffix
                .strip_prefix('_')
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    })
}

fn shards(headers: &HeaderMap, bases: &[&str]) -> BTreeMap<String, String> {
    let mut found = BTreeMap::new();
    for header in headers.get_all(header::COOKIE) {
        let Ok(header) = header.to_str() else {
            continue;
        };
        for cookie in Cookie::split_parse(header).flatten() {
            if bases.iter().any(|base| is_shard(base, cookie.name())) {
                // Browsers send the cookie with the most specific path first.
                found
                    .entry(cookie.name().to_owned())
                    .or_insert_with(|| cookie.value().to_owned());
            }
        }
    }
    found
}

fn joined(shards: &BTreeMap<String, String>) -> Option<String> {
    let count = shards.values().filter(|value| !value.is_empty()).count();
    if count == 0 {
        return None;
    }
    (0..count)
        .map(|index| {
            shards
                .get(&shard_name(NAME, index))
                .filter(|value| !value.is_empty())
                .map(String::as_str)
        })
        .collect()
}

fn removal(name: String, secure: bool, path: &'static str) -> HeaderValue {
    let mut cookie = Cookie::new(name, "delete");
    cookie.set_max_age(time::Duration::ZERO);
    set_cookie(cookie, secure, path)
}

fn set_cookie(mut cookie: Cookie<'_>, secure: bool, path: &'static str) -> HeaderValue {
    cookie.set_path(path);
    cookie.set_http_only(true);
    cookie.set_secure(secure);
    let mut value =
        HeaderValue::from_str(&cookie.to_string()).expect("shard names and tokens are ASCII");
    value.set_sensitive(true);
    value
}

#[cfg(test)]
mod tests;
