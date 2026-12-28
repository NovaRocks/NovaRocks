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

//! IPADDRESS values: an IPv6 address in network order. An IPv4 address uses
//! its IPv4-mapped form. The accepted text follows Java's literal addresses.

use std::{fmt, net::Ipv6Addr};

const MAPPED_PREFIX: [u8; 12] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff];
const MAX_IPV4_LENGTH: usize = 15;

/// The stored bytes of a binary address with 4 or 16 bytes.
pub fn ip_address_from_binary(bytes: &[u8]) -> Option<[u8; 16]> {
    match *bytes {
        [a, b, c, d] => Some(mapped([a, b, c, d])),
        _ => bytes.try_into().ok(),
    }
}

/// Parse an IPv4 or IPv6 literal. Host names are never resolved.
pub fn parse_ip_address(text: &str) -> Option<[u8; 16]> {
    if !text.contains(':') {
        return parse_ipv4(text).map(mapped);
    }
    let text = match text.strip_prefix('[') {
        Some(text) => text.strip_suffix(']')?,
        None => text,
    };
    let Some((address, zone)) = text.split_once('%') else {
        return parse_ipv6(text);
    };
    // The numeric zone of a scoped address is checked and then discarded.
    // An IPv4-mapped address has no zone.
    let digits = !zone.is_empty() && zone.bytes().all(|byte| byte.is_ascii_digit());
    if !digits || zone.parse::<i32>().is_err() {
        return None;
    }
    parse_ipv6(address).filter(|bytes| !bytes.starts_with(&MAPPED_PREFIX))
}

/// Whether the text is four dotted groups with one to three digits each.
pub fn is_dotted_ipv4(text: &str) -> bool {
    let mut groups = 0;
    text.split('.').all(|group| {
        groups += 1;
        (1..=3).contains(&group.len()) && group.bytes().all(|byte| byte.is_ascii_digit())
    }) && groups == 4
}

fn mapped(address: [u8; 4]) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..12].copy_from_slice(&MAPPED_PREFIX);
    bytes[12..].copy_from_slice(&address);
    bytes
}

/// One to four decimal groups. The last group fills the remaining bytes.
fn parse_ipv4(text: &str) -> Option<[u8; 4]> {
    if text.len() > MAX_IPV4_LENGTH {
        return None;
    }
    let mut address = 0u64;
    let mut leading = 0u32;
    let mut groups = text.split('.').peekable();
    while let Some(group) = groups.next() {
        if group.is_empty() || !group.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let value: u64 = group.parse().ok()?;
        if groups.peek().is_some() {
            if leading == 3 || value > 0xff {
                return None;
            }
            address |= value << (24 - 8 * leading);
            leading += 1;
        } else {
            if value >> (32 - 8 * leading) != 0 {
                return None;
            }
            address |= value;
        }
    }
    u32::try_from(address).ok().map(u32::to_be_bytes)
}

/// Eight groups, where `::` stands for one or more zero groups and a dotted
/// IPv4 address may replace the last two.
fn parse_ipv6(text: &str) -> Option<[u8; 16]> {
    let Some((head, tail)) = text.split_once("::") else {
        let (bytes, length) = parse_groups(text)?;
        return (length == 16).then_some(bytes);
    };
    let (mut bytes, head_length) = if head.is_empty() {
        ([0; 16], 0)
    } else if head.contains('.') {
        return None;
    } else {
        parse_groups(head)?
    };
    let (tail, tail_length) = if tail.is_empty() {
        ([0; 16], 0)
    } else {
        parse_groups(tail)?
    };
    if head_length + tail_length > 14 {
        return None;
    }
    bytes[16 - tail_length..].copy_from_slice(&tail[..tail_length]);
    Some(bytes)
}

fn parse_groups(text: &str) -> Option<([u8; 16], usize)> {
    let mut bytes = [0; 16];
    let mut length = 0;
    let mut groups = text.split(':').peekable();
    while let Some(group) = groups.next() {
        if group.contains('.') {
            if groups.peek().is_some() || group.bytes().filter(|byte| *byte == b'.').count() != 3 {
                return None;
            }
            let address = parse_ipv4(group)?;
            bytes.get_mut(length..length + 4)?.copy_from_slice(&address);
            length += 4;
            continue;
        }
        if group.is_empty() || !group.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        let digits = match group.trim_start_matches('0') {
            "" => "0",
            digits => digits,
        };
        let value = u16::from_str_radix(digits, 16).ok()?;
        bytes
            .get_mut(length..length + 2)?
            .copy_from_slice(&value.to_be_bytes());
        length += 2;
    }
    Some((bytes, length))
}

/// The canonical text: a dotted IPv4 address or a compressed IPv6 address.
#[derive(Clone, Copy, Debug)]
pub struct DisplayIpAddress(pub [u8; 16]);

impl fmt::Display for DisplayIpAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let address = Ipv6Addr::from(self.0);
        match address.to_ipv4_mapped() {
            Some(address) => address.fmt(formatter),
            None => address.fmt(formatter),
        }
    }
}
