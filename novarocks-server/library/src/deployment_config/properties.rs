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

use std::{collections::BTreeMap, fmt};

#[derive(Clone)]
pub(super) struct RawProperty {
    pub(super) value: Vec<u8>,
    pub(super) line: usize,
}

#[derive(Eq, PartialEq)]
pub(super) struct PropertyError {
    pub(super) line: usize,
    pub(super) kind: PropertyErrorKind,
    pub(super) key: Option<String>,
}

impl fmt::Debug for PropertyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PropertyError")
            .field("line", &self.line)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PropertyErrorKind {
    MalformedUnicodeEscape,
    UnpairedSurrogate,
    NonUtf8Key,
}

pub(super) fn logger_level(value: &str) -> Option<String> {
    let level = value.to_uppercase();
    matches!(
        level.as_str(),
        "OFF" | "ERROR" | "WARN" | "INFO" | "DEBUG" | "TRACE"
    )
    .then_some(level)
}

pub(super) fn read(input: &[u8]) -> Result<BTreeMap<String, RawProperty>, PropertyError> {
    read_properties(
        input,
        // Properties.load(InputStream) maps each ISO-8859-1 byte to a Java char.
        |line| split_fields(line, line.iter().copied().map(char::from)),
        decode_java,
        |value| {
            let value = decode_java(value)?;
            // Airlift applies String.trim(), which trims code points at or below U+0020.
            Ok(value.trim_matches(|c| c <= ' ').as_bytes().to_vec())
        },
    )
}

fn decode_java(input: &[u8]) -> Result<String, PropertyErrorKind> {
    let units = unescape(input)
        .map(|unit| {
            unit.map(|unit| match unit {
                Unit::Byte(byte) => u16::from(byte),
                Unit::Unicode(value) => value,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    String::from_utf16(&units).map_err(|_| PropertyErrorKind::UnpairedSurrogate)
}

pub(super) fn read_properties(
    input: &[u8],
    fields: impl Fn(&[u8]) -> (&[u8], &[u8]),
    decode_key: impl Fn(&[u8]) -> Result<String, PropertyErrorKind>,
    decode_value: impl Fn(&[u8]) -> Result<Vec<u8>, PropertyErrorKind>,
) -> Result<BTreeMap<String, RawProperty>, PropertyError> {
    let mut properties = BTreeMap::new();
    let mut lines = LogicalLines {
        remaining: input,
        line: 0,
    };
    let mut logical = Vec::new();
    while let Some(line) = lines.next(&mut logical) {
        let (key, value) = fields(&logical);
        let key = decode_key(key).map_err(|kind| PropertyError {
            line,
            kind,
            key: None,
        })?;
        let value = decode_value(value).map_err(|kind| PropertyError {
            line,
            kind,
            key: Some(key.clone()),
        })?;
        properties.insert(key, RawProperty { value, line });
    }
    Ok(properties)
}

/// The two readers share the natural-line grammar. They interpret the bytes in
/// each resulting logical line separately.
struct LogicalLines<'a> {
    remaining: &'a [u8],
    line: usize,
}

impl LogicalLines<'_> {
    fn next(&mut self, output: &mut Vec<u8>) -> Option<usize> {
        output.clear();
        let mut first_line = None;
        while !self.remaining.is_empty() {
            self.line += 1;
            let (content, delimiter, after) = split_natural_line(self.remaining);
            self.remaining = after;
            let content = trim_leading_whitespace(content);
            if output.is_empty() && matches!(content.first(), Some(b'#' | b'!')) {
                first_line = None;
                continue;
            }
            if first_line.is_none() && content.is_empty() {
                continue;
            }
            let start = *first_line.get_or_insert(self.line);
            let continuation = content
                .iter()
                .rev()
                .take_while(|&&byte| byte == b'\\')
                .count()
                % 2
                == 1;
            if continuation {
                output.extend_from_slice(&content[..content.len() - 1]);
                // When CRLF ends the file the reader consumes LF as part of the
                // continuation before it sees EOF.
                if after.is_empty() && delimiter != b"\r\n" {
                    return Some(start);
                }
            } else {
                output.extend_from_slice(content);
                if !output.is_empty() {
                    return Some(start);
                }
                first_line = None;
            }
        }
        first_line.filter(|_| !output.is_empty())
    }
}

fn split_natural_line(input: &[u8]) -> (&[u8], &[u8], &[u8]) {
    let end = input
        .iter()
        .position(|byte| matches!(byte, b'\r' | b'\n'))
        .unwrap_or(input.len());
    let (content, rest) = input.split_at(end);
    let delimiter_len = if rest.starts_with(b"\r\n") {
        2
    } else {
        usize::from(!rest.is_empty())
    };
    let (delimiter, after) = rest.split_at(delimiter_len);
    (content, delimiter, after)
}

fn trim_leading_whitespace(content: &[u8]) -> &[u8] {
    let first = content
        .iter()
        .position(|&byte| !is_whitespace(char::from(byte)))
        .unwrap_or(content.len());
    &content[first..]
}

fn is_whitespace(character: char) -> bool {
    matches!(character, ' ' | '\t' | '\x0c')
}

pub(super) fn split_fields(line: &[u8], characters: impl Iterator<Item = char>) -> (&[u8], &[u8]) {
    let mut key_end = 0;
    let mut value_start = line.len();
    let mut separator = false;
    let mut escaped = false;
    for character in characters {
        if !escaped {
            separator = matches!(character, '=' | ':');
            if separator || is_whitespace(character) {
                value_start = key_end + 1;
                break;
            }
        }
        escaped = character == '\\' && !escaped;
        key_end += 1;
    }

    while let Some(&byte) = line.get(value_start) {
        if !is_whitespace(char::from(byte)) {
            if separator || !matches!(byte, b'=' | b':') {
                break;
            }
            separator = true;
        }
        value_start += 1;
    }
    (&line[..key_end], &line[value_start..])
}

pub(super) enum Unit {
    Byte(u8),
    Unicode(u16),
}

pub(super) fn unescape(mut input: &[u8]) -> impl Iterator<Item = Result<Unit, PropertyErrorKind>> {
    std::iter::from_fn(move || {
        let (&byte, rest) = input.split_first()?;
        input = rest;
        if byte != b'\\' {
            return Some(Ok(Unit::Byte(byte)));
        }
        let Some((&escaped, rest)) = input.split_first() else {
            return Some(Ok(Unit::Byte(byte)));
        };
        input = rest;
        let unit = match escaped {
            b't' => Unit::Byte(b'\t'),
            b'n' => Unit::Byte(b'\n'),
            b'r' => Unit::Byte(b'\r'),
            b'f' => Unit::Byte(b'\x0c'),
            b'u' => {
                let Some((digits, rest)) = input.split_at_checked(4) else {
                    return Some(Err(PropertyErrorKind::MalformedUnicodeEscape));
                };
                let Some(value) = digits.iter().try_fold(0_u16, |value, &digit| {
                    char::from(digit)
                        .to_digit(16)
                        .map(|digit| value * 16 + digit as u16)
                }) else {
                    return Some(Err(PropertyErrorKind::MalformedUnicodeEscape));
                };
                input = rest;
                Unit::Unicode(value)
            }
            byte => Unit::Byte(byte),
        };
        Some(Ok(unit))
    })
}

#[cfg(test)]
mod tests;
