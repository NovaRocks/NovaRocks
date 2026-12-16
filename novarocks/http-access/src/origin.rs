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

//! Resolve the request's external base once, before reading a statement.
//! Precedence follows Jetty 12.1.14 ForwardedRequestCustomizer.

use crate::ForwardedPolicy;
use axum::http::{
    HeaderMap, header,
    uri::{Authority, PathAndQuery},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicOrigin {
    pub secure: bool,
    pub base: String,
}

impl PublicOrigin {
    pub(super) fn resolve(headers: &HeaderMap, tls: bool, policy: ForwardedPolicy) -> Option<Self> {
        let mut hosts = headers.get_all(header::HOST).iter();
        let direct = hosts.next()?.to_str().ok()?;
        if hosts.next().is_some() {
            return None;
        }
        let mut scheme = if tls { "https" } else { "http" };
        let mut prefix = "";
        let mut override_host = None;
        let mut port = None;
        if policy == ForwardedPolicy::Accept {
            let forwarded = standard(headers)?;
            if let Some(proto) = forwarded.proto.or(first(headers, "x-forwarded-proto")?) {
                scheme = if proto.eq_ignore_ascii_case("https") {
                    "https"
                } else if proto.eq_ignore_ascii_case("http") {
                    "http"
                } else {
                    return None;
                };
            }
            if let Some(host) = forwarded.host {
                override_host = Some(host);
            } else {
                if let Some(host) =
                    first(headers, "x-forwarded-host")?.or(first(headers, "x-forwarded-server")?)
                {
                    override_host = Some(host);
                }
                if let Some(raw) = first(headers, "x-forwarded-port")? {
                    if !override_host.is_some_and(|host| {
                        host.parse::<Authority>()
                            .ok()
                            .is_some_and(|a| a.port().is_some())
                    }) {
                        port = Some(parse_port(raw)?);
                    }
                }
            }
            if let Some(value) = headers.get("x-forwarded-prefix") {
                let path = value.to_str().ok()?.trim();
                if !path.is_empty()
                    && (!path.starts_with('/')
                        || path.starts_with("//")
                        || path.contains(['?', '#', '\\'])
                        || path.parse::<PathAndQuery>().is_err())
                {
                    return None;
                }
                prefix = path.trim_end_matches('/');
            }
        }
        let authority = override_host.unwrap_or(direct);
        let parsed = authority.parse::<Authority>().ok()?;
        let host = parsed.host();
        if host.is_empty() || authority.contains(['@', '%', '\\']) {
            return None;
        }
        if host.starts_with('[') {
            host.strip_prefix('[')?
                .strip_suffix(']')?
                .parse::<std::net::Ipv6Addr>()
                .ok()?;
        } else if !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            return None;
        }
        let embedded = match authority.strip_prefix(host)? {
            "" => None,
            suffix => Some(parse_port(suffix.strip_prefix(':')?)?),
        };
        let external_port = if override_host.is_none() {
            port.or(embedded)
        } else {
            embedded.or(port)
        };
        let mut base = format!("{scheme}://{host}");
        if let Some(port) = external_port
            && !matches!((scheme, port), ("https", 443) | ("http", 80))
        {
            base.push(':');
            base.push_str(&port.to_string());
        }
        base.push_str(prefix);
        Some(Self {
            secure: tls || scheme == "https",
            base,
        })
    }
}

fn parse_port(value: &str) -> Option<u16> {
    if !value.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    value.parse().ok().filter(|port| *port != 0)
}

fn first<'a>(headers: &'a HeaderMap, key: &str) -> Option<Option<&'a str>> {
    let Some(value) = headers.get(key) else {
        return Some(None);
    };
    let first = value.to_str().ok()?.split(',').next()?.trim();
    Some(Some(first))
}

#[derive(Default)]
struct Standard<'a> {
    proto: Option<&'a str>,
    host: Option<&'a str>,
}

fn standard(headers: &HeaderMap) -> Option<Standard<'_>> {
    let mut out = Standard::default();
    for field in headers.get_all("forwarded") {
        let value = field.to_str().ok()?;
        let mut quoted = false;
        let mut escaped = false;
        let mut start = 0;
        for (i, c) in value
            .char_indices()
            .chain(std::iter::once((value.len(), ',')))
        {
            if escaped {
                escaped = false;
                continue;
            }
            match c {
                '\\' if quoted => escaped = true,
                '"' => quoted = !quoted,
                ',' | ';' if !quoted => {
                    let part = value[start..i].trim();
                    start = i + 1;
                    if part.is_empty() {
                        continue;
                    }
                    let (key, raw) = part.split_once('=')?;
                    let target = if key.trim().eq_ignore_ascii_case("host") {
                        &mut out.host
                    } else if key.trim().eq_ignore_ascii_case("proto") {
                        &mut out.proto
                    } else {
                        continue;
                    };
                    let raw = raw.trim();
                    if target.is_none() {
                        *target = Some(if raw.starts_with('"') {
                            raw.strip_prefix('"')?.strip_suffix('"')?
                        } else {
                            raw
                        });
                    }
                }
                _ => {}
            }
        }
        if quoted {
            return None;
        }
    }
    Some(out)
}
