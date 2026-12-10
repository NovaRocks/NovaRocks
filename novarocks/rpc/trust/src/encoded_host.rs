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

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use novarocks_cluster_types::ReferenceHost;

/// Recognize the wildcard dial addresses in published RPC reference hosts.
/// DNS reference names may encode a literal or use a legacy numeric spelling.
pub fn is_unspecified_rpc_reference_host(host: &ReferenceHost) -> bool {
    match host {
        ReferenceHost::Ip(ip) => ip.to_canonical().is_unspecified(),
        ReferenceHost::Dns(name) => {
            decode_ip_hostname(name.as_str()).is_some_and(|ip| ip.is_unspecified())
                || matches!(url::Host::parse(name.as_str()), Ok(url::Host::Ipv4(ip)) if ip.is_unspecified())
        }
    }
}

/// Encode an address with Airlift's `IP_ENCODED_AS_HOSTNAME` convention.
/// Callers still have to validate the result for use as a RPC reference.
pub fn encode_ip_as_hostname(address: IpAddr) -> String {
    let label = match address {
        IpAddr::V4(address) => address.to_string().replace('.', "-"),
        IpAddr::V6(address) => {
            // Unlike Rust's Display for IPv4-mapped IPv6, the upstream
            // address formatter spells the suffix in hexadecimal.
            let number = if address.to_ipv4_mapped().is_some() {
                let groups = address.segments();
                format!("::ffff:{:x}:{:x}", groups[6], groups[7])
            } else {
                address.to_string()
            };
            format!("x{}", number.replace(':', "-"))
        }
    };
    format!("{label}.ip")
}

/// Interpret an Airlift name as a dial address while retaining the name as
/// the reference identity. Ordinary names ending in `.ip` use DNS.
pub fn decode_ip_hostname(hostname: &str) -> Option<IpAddr> {
    let label = hostname.strip_suffix(".ip")?;
    let literal = if let Some(ipv6) = label.strip_prefix('x') {
        ipv6.replace('-', ":")
    } else {
        label.replace('-', ".")
    };
    if literal.contains(':') {
        decode_ipv6_literal(&literal).map(|ip| IpAddr::V6(ip).to_canonical())
    } else {
        decode_decimal_ipv4_literal(&literal).map(IpAddr::V4)
    }
}

fn decode_decimal_ipv4_literal(literal: &str) -> Option<Ipv4Addr> {
    // Airlift delegates to Java's decimal address literals. Up to three
    // leading parts occupy one byte each; the last fills the remaining bytes.
    if literal.len() > "255.255.255.255".len() {
        return None;
    }
    let mut remaining = 32;
    let mut packed = 0u32;
    let mut parts = literal.split('.').peekable();
    while let Some(part) = parts.next() {
        if !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let value = part.parse::<u32>().ok()?;
        if parts.peek().is_none() {
            return (u64::from(value) < (1u64 << remaining))
                .then(|| Ipv4Addr::from(packed | value));
        }
        remaining -= 8;
        if value > 255 || remaining == 0 {
            return None;
        }
        packed |= value << remaining;
    }
    None
}

fn decode_ipv6_literal(literal: &str) -> Option<Ipv6Addr> {
    // Normalize leading zeroes in hexadecimal groups and in an optional
    // dotted suffix before using Rust's own IPv6 parser for the structure.
    let mut normalized = String::with_capacity(literal.len());
    for (index, group) in literal.split(':').enumerate() {
        if index != 0 {
            normalized.push(':');
        }
        if group.is_empty() {
            continue;
        }
        if group.contains('.') {
            if group.split('.').count() != 4 {
                return None;
            }
            normalized.push_str(&decode_decimal_ipv4_literal(group)?.to_string());
        } else {
            let digits = group.trim_start_matches('0');
            normalized.push_str(if digits.is_empty() { "0" } else { digits });
        }
    }
    normalized.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::{
        ReferenceHost, decode_ip_hostname, encode_ip_as_hostname, is_unspecified_rpc_reference_host,
    };

    #[test]
    fn wildcard_dial_addresses_are_recognized_across_reference_host_spellings() {
        for host in [
            "0.0.0.0",
            "::",
            "::ffff:0.0.0.0",
            "0",
            "0x0",
            "0-0-0-0.ip",
            "x0-0-0-0-0-0-0-0.ip",
        ] {
            assert!(
                is_unspecified_rpc_reference_host(&ReferenceHost::parse(host).unwrap()),
                "{host}"
            );
        }
        for host in [
            "192.0.2.7",
            "192-0-2-7.ip",
            "example.test",
            "catalog.ip",
            "2001:db8::",
        ] {
            assert!(
                !is_unspecified_rpc_reference_host(&ReferenceHost::parse(host).unwrap()),
                "{host}"
            );
        }
    }

    #[test]
    fn airlift_hostname_uses_dashes_and_ipv6_prefix() {
        for (address, name) in [
            ("192.0.2.7", "192-0-2-7.ip"),
            ("2001:db8::7", "x2001-db8--7.ip"),
            ("2001:db8::", "x2001-db8--.ip"),
        ] {
            let address = address.parse().unwrap();
            assert_eq!(encode_ip_as_hostname(address), name);
            assert_eq!(decode_ip_hostname(name), Some(address));
        }
        assert_eq!(decode_ip_hostname("catalog.ip"), None);
        assert_eq!(decode_ip_hostname("192-0-2-7.example"), None);
    }

    #[test]
    fn decode_matches_airlift_decimal_literals_and_mapped_addresses() {
        for (name, address) in [
            ("2130706433.ip", "127.0.0.1"),
            ("127-1.ip", "127.0.0.1"),
            ("127-0-0001.ip", "127.0.0.1"),
            ("0177-0-0-1.ip", "177.0.0.1"),
            ("x--ffff-c000-207.ip", "192.0.2.7"),
            ("x2001-00000db8--00007.ip", "2001:db8::7"),
        ] {
            assert_eq!(decode_ip_hostname(name), Some(address.parse().unwrap()));
        }
        assert_eq!(
            encode_ip_as_hostname("::ffff:192.0.2.7".parse().unwrap()),
            "x--ffff-c000-207.ip"
        );
        for name in ["256-1.ip", "4294967296.ip", "1-2-3-4-5.ip", "catalog.ip"] {
            assert_eq!(decode_ip_hostname(name), None, "{name}");
        }
    }
}
