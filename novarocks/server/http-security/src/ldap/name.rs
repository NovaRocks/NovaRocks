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

//! Group names come from the first component of a group's distinguished name.
//! The accepted syntax follows `javax.naming.ldap.LdapName`, which also takes
//! `;` as a separator and quoted values.

use std::iter::Peekable;
use std::str::Chars;

type Result<T> = std::result::Result<T, &'static str>;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum GroupName {
    /// The value of the requested attribute.
    Value(String),
    /// The first component has another type, so the whole name identifies it.
    WholeDn,
}

/// An error means that the group is ignored. It never contains the input.
pub(super) fn group_name(dn: &str, attribute: &str) -> Result<GroupName> {
    let Component { kind, value } = first_component(dn)?;
    // Like String.equalsIgnoreCase, compare characters rather than collations.
    if kind.to_lowercase() != attribute.to_lowercase() {
        return Ok(GroupName::WholeDn);
    }
    match value {
        Some(value) if !value.is_empty() => Ok(GroupName::Value(value)),
        Some(_) => Err("empty group name"),
        None => Err("binary group name"),
    }
}

struct Component {
    kind: String,
    /// Absent for the hexadecimal form of a BER value.
    value: Option<String>,
}

/// Parse the whole name, because one malformed component invalidates it.
fn first_component(dn: &str) -> Result<Component> {
    let mut chars = dn.chars().peekable();
    let mut first: Option<Component> = None;
    let mut leading = true;
    loop {
        let component = Component {
            kind: kind(&mut chars)?,
            value: value(&mut chars)?,
        };
        // JNDI sorts a multi-valued component by type and then by value.
        let order = |c: &Component| {
            (
                c.kind.to_uppercase(),
                c.value.as_ref().map(|v| v.to_uppercase()),
            )
        };
        if leading && first.as_ref().is_none_or(|f| order(&component) < order(f)) {
            first = Some(component);
        }
        match chars.next() {
            Some('+') => {}
            Some(_) => leading = false,
            None => break,
        }
        if chars.peek().is_none() {
            break;
        }
    }
    first.ok_or("empty name")
}

fn skip_spaces(chars: &mut Peekable<Chars<'_>>) {
    while chars.next_if_eq(&' ').is_some() {}
}

fn kind(chars: &mut Peekable<Chars<'_>>) -> Result<String> {
    skip_spaces(chars);
    let mut kind = String::new();
    loop {
        match chars.next().ok_or("missing equals sign")? {
            '=' => break,
            c if c.is_alphanumeric() || matches!(c, '-' | '.' | ' ') => kind.push(c),
            _ => return Err("invalid attribute type"),
        }
    }
    kind.truncate(kind.trim_end_matches(' ').len());
    if kind.is_empty() {
        return Err("empty attribute type");
    }
    Ok(kind)
}

fn separator(c: char) -> bool {
    matches!(c, ',' | ';' | '+')
}

/// Consume a value and its trailing spaces, up to the separator.
fn value(chars: &mut Peekable<Chars<'_>>) -> Result<Option<String>> {
    skip_spaces(chars);
    if chars.next_if_eq(&'#').is_some() {
        let mut digits = String::new();
        while let Some(c) = chars.next_if(|&c| !separator(c)) {
            digits.push(c);
        }
        let digits = digits.trim_end_matches(' ');
        return hex::decode(digits)
            .map(|_| None)
            .map_err(|_| "invalid binary value");
    }
    let quoted = chars.next_if_eq(&'"').is_some();
    let mut bytes = Vec::new();
    // Unescaped trailing spaces do not belong to an unquoted value.
    let mut end = 0;
    // A last space survives only when it is written as `\ `.
    let mut keep = 0;
    loop {
        let c = if quoted {
            match chars.next().ok_or("unterminated quote")? {
                '"' => break,
                c => c,
            }
        } else {
            match chars.next_if(|&c| !separator(c)) {
                Some(c) => c,
                None => break,
            }
        };
        if c == '\\' {
            let c = chars.next().ok_or("incomplete escape")?;
            if let Some(high) = c.to_digit(16) {
                let low = chars
                    .next()
                    .and_then(|c| c.to_digit(16))
                    .ok_or("incomplete escape")?;
                bytes.push((high << 4 | low) as u8);
            } else if c.is_ascii_alphanumeric() {
                return Err("invalid escape");
            } else {
                bytes.extend(c.encode_utf8(&mut [0; 4]).bytes());
                keep = bytes.len();
            }
            end = bytes.len();
        } else {
            bytes.extend(c.encode_utf8(&mut [0; 4]).bytes());
            if quoted || c != ' ' {
                end = bytes.len();
            }
        }
    }
    if quoted {
        if bytes.is_empty() {
            return Err("empty quoted value");
        }
        skip_spaces(chars);
        if chars.peek().is_some_and(|&c| !separator(c)) {
            return Err("text after a quoted value");
        }
    }
    bytes.truncate(end);
    if end > keep && bytes.last() == Some(&b' ') {
        bytes.pop();
    }
    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
}

#[cfg(test)]
mod tests;
