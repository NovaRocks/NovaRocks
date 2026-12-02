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

use std::{
    ffi::CStr,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs},
    ptr,
    str::FromStr,
};

use anyhow::{Context, Result, anyhow, ensure};
use novarocks_native_trust::{decode_ip_hostname, encode_ip_as_hostname};
use novarocks_types::NativeReferenceHost;

use crate::network::{LocalAddress, local_address_candidates};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NodeAddressSource {
    Ip,
    Hostname,
    Fqdn,
    IpEncodedAsHostname,
}

impl FromStr for NodeAddressSource {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.to_ascii_uppercase().as_str() {
            "IP" => Ok(Self::Ip),
            "HOSTNAME" => Ok(Self::Hostname),
            "FQDN" => Ok(Self::Fqdn),
            "IP_ENCODED_AS_HOSTNAME" => Ok(Self::IpEncodedAsHostname),
            _ => Err(anyhow!(
                "node.internal-address-source must be IP, HOSTNAME, FQDN, or IP_ENCODED_AS_HOSTNAME"
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NodeAddressOrigin {
    Explicit,
    Configured(NodeAddressSource),
    DefaultIp,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct NodeAddressSelection {
    pub(crate) reference_host: NativeReferenceHost,
    pub(crate) http_bind_ip: IpAddr,
    pub(crate) native_bind_ip: IpAddr,
    pub(crate) origin: NodeAddressOrigin,
}

pub(crate) fn select_node_address(
    explicit_host: Option<&str>,
    source: Option<NodeAddressSource>,
    prefer_ipv6: Option<bool>,
    bind_ip: Option<IpAddr>,
    native_bind_ip: Option<IpAddr>,
) -> Result<NodeAddressSelection> {
    if let Some(host) = explicit_host {
        return freeze_address(
            host,
            NodeAddressOrigin::Explicit,
            None,
            bind_ip,
            native_bind_ip,
        );
    }

    let prefer_ipv6 = prefer_ipv6.unwrap_or_else(|| {
        std::env::var("java.net.preferIPv6Address")
            .is_ok_and(|value| value.eq_ignore_ascii_case("true"))
    });
    let origin = source.map_or(NodeAddressOrigin::DefaultIp, NodeAddressOrigin::Configured);
    let local_host = local_host_name();
    let local_ip = local_host
        .as_deref()
        .ok()
        .and_then(|host| resolve_local_host(host, prefer_ipv6));
    let selected = if let Some(ip) = local_ip
        && matches!(
            source,
            Some(NodeAddressSource::Hostname | NodeAddressSource::Fqdn)
        ) {
        ip
    } else {
        let addresses = local_address_candidates()
            .map_err(anyhow::Error::msg)
            .context("observe interfaces for node.internal-address")?;
        choose_internal_ip(&addresses, local_ip, prefer_ipv6)
    };
    let host = match source.unwrap_or(NodeAddressSource::Ip) {
        NodeAddressSource::Ip => selected.to_string(),
        NodeAddressSource::IpEncodedAsHostname => encode_ip_as_hostname(selected),
        NodeAddressSource::Hostname => local_host.context("observe the local host name")?,
        NodeAddressSource::Fqdn => {
            let host = local_host.context("observe the local host name")?;
            let resolved = local_ip.with_context(|| {
                format!("resolve the local host name {host} for FQDN selection")
            })?;
            canonical_local_host(resolved)
        }
    };
    freeze_address(&host, origin, Some(selected), bind_ip, native_bind_ip)
}

fn freeze_address(
    host: &str,
    origin: NodeAddressOrigin,
    selected: Option<IpAddr>,
    bind_ip: Option<IpAddr>,
    native_bind_ip: Option<IpAddr>,
) -> Result<NodeAddressSelection> {
    let reference_host = NativeReferenceHost::parse(host)
        .map_err(anyhow::Error::msg)
        .with_context(|| {
            format!(
                "node.internal-address {host:?} is not a valid Native reference host; configure an explicit IP or DNS name"
            )
        })?;
    let reference_ip = match &reference_host {
        NativeReferenceHost::Ip(ip) => Some(*ip),
        NativeReferenceHost::Dns(name) => decode_ip_hostname(name.as_str()),
    };
    ensure!(
        !reference_ip.is_some_and(|ip| ip.is_unspecified()),
        "node.internal-address must not advertise an unspecified IP address"
    );
    let wildcard = match selected.or(reference_ip) {
        Some(IpAddr::V6(_)) => Ipv6Addr::UNSPECIFIED.into(),
        _ => Ipv4Addr::UNSPECIFIED.into(),
    };
    let http_bind_ip = bind_ip.unwrap_or(wildcard);
    Ok(NodeAddressSelection {
        reference_host,
        http_bind_ip,
        native_bind_ip: native_bind_ip.unwrap_or(http_bind_ip),
        origin,
    })
}

fn choose_internal_ip(
    addresses: &[LocalAddress],
    local_ip: Option<IpAddr>,
    prefer_ipv6: bool,
) -> IpAddr {
    let usable = |address: &&LocalAddress| {
        let ip = address.ip.to_canonical();
        let link_local = match ip {
            IpAddr::V4(ip) => ip.is_link_local(),
            IpAddr::V6(ip) => ip.is_unicast_link_local(),
        };
        !address.is_loopback
            && !ip.is_loopback()
            && !ip.is_unspecified()
            && !ip.is_multicast()
            && !link_local
    };
    let mut preferred = addresses
        .iter()
        .filter(usable)
        .map(|address| address.ip)
        .filter(|ip| ip.is_ipv6() == prefer_ipv6);
    if let Some(ip) = local_ip
        && preferred.clone().any(|candidate| candidate == ip)
    {
        return ip;
    }
    preferred
        .next()
        .or_else(|| {
            addresses
                .iter()
                .filter(usable)
                .map(|address| address.ip)
                .next()
        })
        .unwrap_or_else(|| {
            if prefer_ipv6 {
                Ipv6Addr::LOCALHOST.into()
            } else {
                Ipv4Addr::LOCALHOST.into()
            }
        })
}

fn local_host_name() -> Result<String> {
    let mut host = [0u8; libc::NI_MAXHOST as usize];
    // SAFETY: the buffer is writable for the supplied length. The resulting
    // name is checked for a terminator and valid UTF-8 below.
    if unsafe { libc::gethostname(host.as_mut_ptr().cast(), host.len()) } != 0 {
        return Err(io::Error::last_os_error()).context("gethostname");
    }
    let hostname = CStr::from_bytes_until_nul(&host)?.to_str()?;
    ensure!(!hostname.is_empty(), "the local host name is empty");
    Ok(hostname.to_owned())
}

fn resolve_local_host(host: &str, prefer_ipv6: bool) -> Option<IpAddr> {
    let mut addresses = (host, 0).to_socket_addrs().ok()?;
    let first = addresses.next()?;
    if first.is_ipv6() == prefer_ipv6 {
        return Some(first.ip());
    }
    Some(
        addresses
            .find(|address| address.is_ipv6() == prefer_ipv6)
            .unwrap_or(first)
            .ip(),
    )
}

/// Validate the reverse-resolved name against the local IP before publishing
/// it, as InetAddress.getCanonicalHostName does. Numeric IP is its fallback.
fn canonical_local_host(ip: IpAddr) -> String {
    if let Some(host) = reverse_local_ip(ip)
        && let Ok(mut addresses) = (host.as_str(), 0).to_socket_addrs()
        && addresses.any(|address| address.ip() == ip)
    {
        return host;
    }
    ip.to_string()
}

fn reverse_local_ip(ip: IpAddr) -> Option<String> {
    let mut host = [0u8; libc::NI_MAXHOST as usize];
    let mut get_name = |address: *const libc::sockaddr, length: libc::socklen_t| {
        // SAFETY: address points to the initialized AF_INET or AF_INET6
        // sockaddr with the supplied length. Host is writable; no service
        // output buffer is requested.
        unsafe {
            libc::getnameinfo(
                address,
                length,
                host.as_mut_ptr().cast(),
                host.len() as libc::socklen_t,
                ptr::null_mut(),
                0,
                libc::NI_NAMEREQD,
            )
        }
    };
    let status = match SocketAddr::new(ip, 0) {
        SocketAddr::V4(address) => {
            // SAFETY: all members of sockaddr_in admit a zero bit pattern.
            let mut storage: libc::sockaddr_in = unsafe { std::mem::zeroed() };
            storage.sin_family = libc::AF_INET as libc::sa_family_t;
            storage.sin_addr.s_addr = u32::from_ne_bytes(address.ip().octets());
            #[cfg(target_vendor = "apple")]
            {
                storage.sin_len = size_of::<libc::sockaddr_in>() as u8;
            }
            get_name(
                ptr::from_ref(&storage).cast(),
                size_of::<libc::sockaddr_in>() as libc::socklen_t,
            )
        }
        SocketAddr::V6(address) => {
            // SAFETY: all members of sockaddr_in6 admit a zero bit pattern.
            let mut storage: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
            storage.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            storage.sin6_addr.s6_addr = address.ip().octets();
            #[cfg(target_vendor = "apple")]
            {
                storage.sin6_len = size_of::<libc::sockaddr_in6>() as u8;
            }
            get_name(
                ptr::from_ref(&storage).cast(),
                size_of::<libc::sockaddr_in6>() as libc::socklen_t,
            )
        }
    };
    if status != 0 {
        return None;
    }
    CStr::from_bytes_until_nul(&host)
        .ok()?
        .to_str()
        .ok()
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interface(ip: &str) -> LocalAddress {
        let ip = ip.parse::<IpAddr>().unwrap();
        LocalAddress {
            ip,
            is_loopback: ip.is_loopback(),
        }
    }

    #[test]
    fn automatic_address_uses_the_preferred_family_and_then_the_other_family() {
        let addresses = [
            interface("127.0.0.1"),
            interface("::"),
            interface("fe80::1"),
            interface("ff02::1"),
            interface("192.0.2.7"),
            interface("2001:db8::7"),
            interface("2001:db8::8"),
        ];
        let ipv4 = addresses[4].ip;
        let ipv6 = addresses[5].ip;
        let local_ipv6 = addresses[6].ip;
        assert_eq!(choose_internal_ip(&addresses, Some(ipv4), true), ipv6);
        assert_eq!(
            choose_internal_ip(&addresses, Some(local_ipv6), true),
            local_ipv6
        );
        assert_eq!(
            choose_internal_ip(&addresses, Some(local_ipv6), false),
            ipv4
        );
        assert_eq!(choose_internal_ip(&addresses[..5], None, true), ipv4);
        assert_eq!(choose_internal_ip(&addresses[5..], None, false), ipv6);
        assert_eq!(
            choose_internal_ip(&addresses[..4], None, false),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
    }

    #[test]
    fn automatic_ipv6_uses_ipv6_wildcard_for_both_inherited_binds() {
        let chosen = freeze_address(
            "x2001-db8--7.ip",
            NodeAddressOrigin::Configured(NodeAddressSource::IpEncodedAsHostname),
            Some("2001:db8::7".parse().unwrap()),
            None,
            None,
        )
        .unwrap();
        assert_eq!(chosen.reference_host.to_string(), "x2001-db8--7.ip");
        assert_eq!(chosen.http_bind_ip, IpAddr::V6(Ipv6Addr::UNSPECIFIED));
        assert_eq!(chosen.native_bind_ip, chosen.http_bind_ip);

        let chosen =
            freeze_address("192.0.2.7", NodeAddressOrigin::DefaultIp, None, None, None).unwrap();
        assert_eq!(chosen.http_bind_ip, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(chosen.native_bind_ip, chosen.http_bind_ip);
    }

    #[test]
    fn explicit_dns_and_native_bind_preserve_their_own_sources() {
        let host = [
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61),
        ]
        .join(".");
        let http_bind_ip = "192.0.2.8".parse().unwrap();
        let native_bind_ip = "2001:db8::9".parse().unwrap();
        let chosen = select_node_address(
            Some(&host),
            Some(NodeAddressSource::Fqdn),
            Some(true),
            Some(http_bind_ip),
            Some(native_bind_ip),
        )
        .unwrap();
        assert_eq!(host.len(), 253);
        assert_eq!(chosen.reference_host.to_string(), host);
        assert_eq!(chosen.http_bind_ip, http_bind_ip);
        assert_eq!(chosen.native_bind_ip, native_bind_ip);
        assert_eq!(chosen.origin, NodeAddressOrigin::Explicit);
    }

    #[test]
    fn unrepresentable_reference_and_unspecified_addresses_are_rejected() {
        let error = freeze_address(
            "x2001-db8--.ip",
            NodeAddressOrigin::Configured(NodeAddressSource::IpEncodedAsHostname),
            Some("2001:db8::".parse().unwrap()),
            None,
            None,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("configure an explicit IP or DNS name")
        );
        for invalid in ["0.0.0.0", "::", "0-0-0-0.ip"] {
            assert!(select_node_address(Some(invalid), None, None, None, None).is_err());
        }
    }
}
