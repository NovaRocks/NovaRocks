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

//! The callback cannot see old cookies scoped to /ui/. Label both sets with
//! one issuance and the two counts so that old tails and IDs can be discarded.
//! These labels only guide reassembly. The provider authenticates the token.

use super::{removal, set_cookie, shard_bytes, shard_name, shards};
use axum::http::{HeaderMap, HeaderValue};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use cookie::{Cookie, time::OffsetDateTime};
use ring::rand::{SecureRandom, SystemRandom};
use std::{collections::BTreeMap, time::SystemTime};

const TOKEN: &str = "__Secure-Trino-OAuth2-Token";
const ID: &str = "__Secure-Trino-ID-Token";
const PATH: &str = "/ui/";
// A 16-byte random tag in unpadded base64url, two hexadecimal counts and three dots.
const PREFIX_BYTES: usize = 22 + 16 + 16 + 3;

pub(crate) struct UiCookieSet {
    pub(crate) token: String,
    pub(crate) id: Option<String>,
    pub(crate) stale: Vec<HeaderValue>,
}

fn payload_bytes(base: &str) -> usize {
    shard_bytes(base) - PREFIX_BYTES
}

pub(crate) fn issue(
    headers: &HeaderMap,
    token: &str,
    id: Option<&str>,
    expires: SystemTime,
) -> Option<Vec<HeaderValue>> {
    if token.is_empty() || id == Some("") {
        return None;
    }
    let seconds = expires
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()?
        .as_secs();
    let expiry = OffsetDateTime::from_unix_timestamp(seconds.try_into().ok()?).ok()?;
    let mut nonce = [0; 16];
    SystemRandom::new().fill(&mut nonce).ok()?;
    let tag = URL_SAFE_NO_PAD.encode(nonce);
    let token = URL_SAFE_NO_PAD.encode(token);
    let id = URL_SAFE_NO_PAD.encode(id.unwrap_or_default());
    let token_count = token.len().div_ceil(payload_bytes(TOKEN));
    let id_count = id.len().div_ceil(payload_bytes(ID));
    let prefix = format!("{tag}.{token_count:016x}.{id_count:016x}.");
    let mut stale = shards(headers, &[TOKEN, ID]);
    let mut cookies = Vec::new();
    for (base, encoded) in [(TOKEN, token), (ID, id)] {
        for (index, part) in encoded.as_bytes().chunks(payload_bytes(base)).enumerate() {
            let name = shard_name(base, index);
            stale.remove(&name);
            let part = std::str::from_utf8(part).expect("base64url is ASCII");
            let mut cookie = Cookie::new(name, format!("{prefix}{part}"));
            cookie.set_expires(expiry);
            cookies.push(set_cookie(cookie, true, PATH));
        }
    }
    cookies.extend(deletions(stale));
    Some(cookies)
}

pub(crate) fn read(headers: &HeaderMap) -> Option<UiCookieSet> {
    let mut present = shards(headers, &[TOKEN, ID]);
    let prefix = present.get(TOKEN)?.get(..PREFIX_BYTES)?.to_owned();
    let mut fields = prefix.strip_suffix('.')?.split('.');
    let _tag = fields.next()?;
    let token_count = usize::from_str_radix(fields.next()?, 16).ok()?;
    let id_count = usize::from_str_radix(fields.next()?, 16).ok()?;
    let token = collect(&mut present, TOKEN, token_count, &prefix)?;
    let id = collect(&mut present, ID, id_count, &prefix);
    Some(UiCookieSet {
        token,
        id,
        stale: deletions(present).collect(),
    })
}

fn collect(
    present: &mut BTreeMap<String, String>,
    base: &str,
    count: usize,
    prefix: &str,
) -> Option<String> {
    // Never reserve space from a browser-supplied count. Keep every fragment
    // of an incomplete ID in the deletion set.
    if count == 0 || count > present.len() {
        return None;
    }
    let mut encoded = String::new();
    for index in 0..count {
        let part = present
            .get(&shard_name(base, index))?
            .strip_prefix(prefix)?;
        if part.is_empty() {
            return None;
        }
        encoded.push_str(part);
    }
    let value = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()?;
    for index in 0..count {
        present.remove(&shard_name(base, index));
    }
    Some(value)
}

fn deletions(present: BTreeMap<String, String>) -> impl Iterator<Item = HeaderValue> {
    present.into_keys().map(|name| removal(name, true, PATH))
}

pub(crate) fn clear(headers: &HeaderMap) -> Vec<HeaderValue> {
    let mut present = shards(headers, &[TOKEN, ID]);
    for name in [TOKEN, ID] {
        present.insert(name.into(), String::new());
    }
    deletions(present).collect()
}

#[cfg(test)]
mod tests;
