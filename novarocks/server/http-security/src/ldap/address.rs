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

//! `ldap.url` is a space-separated list of servers tried in order. A path names
//! the entry below which every configured search base is resolved.

use url::Url;

type Result<T> = std::result::Result<T, &'static str>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Address {
    /// Scheme, host and port only.
    pub url: Url,
    root: String,
}

impl Address {
    pub(super) fn base(&self, relative: &str) -> String {
        match (relative.is_empty(), self.root.is_empty()) {
            (_, true) => relative.to_owned(),
            (true, false) => self.root.clone(),
            (false, false) => format!("{relative},{}", self.root),
        }
    }
}

/// One malformed address makes the whole list unusable, as in JNDI.
pub(super) fn parse(list: &str) -> Result<Vec<Address>> {
    let addresses = list
        .split(' ')
        .filter(|item| !item.is_empty())
        .map(address)
        .collect::<Result<Vec<_>>>()?;
    if addresses.is_empty() {
        return Err("no directory address");
    }
    Ok(addresses)
}

fn address(text: &str) -> Result<Address> {
    const INVALID: &str = "invalid directory address";
    let (scheme, rest) = text.split_once("://").ok_or(INVALID)?;
    let text = text.split('?').next().unwrap_or(text);
    let local = rest.starts_with([':', '/', '?']);
    let mut url = if local {
        Url::parse(&format!(
            "{scheme}://localhost{}",
            &text[scheme.len() + 3..]
        ))
    } else {
        Url::parse(text)
    }
    .map_err(|_| INVALID)?;
    if !matches!(url.scheme(), "ldap" | "ldaps")
        || !url.host_str().is_some_and(host)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(INVALID);
    }
    // JNDI decodes the path like a form value.
    let path = url.path().replace('+', " ");
    url.set_path(&path);
    let root = ldap3::get_url_params(&url)
        .map_err(|_| INVALID)?
        .base
        .into_owned();
    if local && !root.is_empty() {
        return Err("directory discovery through DNS is not supported");
    }
    url.set_path("");
    Ok(Address { url, root })
}

/// The URL parser accepts almost any text here, including a comma list.
fn host(name: &str) -> bool {
    !name.is_empty()
        && (name.starts_with('[')
            || name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_')))
}

/// Apply configured TLS to an address or referral. Its port keeps the default
/// of the scheme it was written with.
pub(super) fn secured(url: &Url) -> Url {
    let mut url = url.clone();
    if url.scheme() == "ldap" {
        // Neither step fails for an LDAP URL with a host.
        let _ = url.set_port(Some(url.port().unwrap_or(389)));
        let _ = url.set_scheme("ldaps");
    }
    url
}

#[cfg(test)]
mod tests;
