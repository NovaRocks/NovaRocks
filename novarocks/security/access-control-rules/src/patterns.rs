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

//! Trino uses java.util.regex.Pattern and Matcher.matches(). Accept the
//! shared syntax deliberately. In particular Java's predefined classes
//! and case-insensitive mode are ASCII by default, while dot excludes five
//! different line terminators.
use super::{AccessError, AccessResult};
use regex::{Captures, Regex};

const INVALID: &str = "Invalid or unsupported Java authorization pattern";

pub(super) fn compile(raw: &str) -> Result<Regex, &'static str> {
    let translated = translate(raw)?;
    Regex::new(&format!(r"\A(?:{translated})\z")).map_err(|_| INVALID)
}

fn translate(raw: &str) -> Result<String, &'static str> {
    let (raw, insensitive) = match raw.strip_prefix("(?i)") {
        Some(body) => (body, true),
        None => (raw, false),
    };
    let (raw, dot_all) = match raw.strip_prefix("(?s)") {
        Some(body) => (body, true),
        None => (raw, false),
    };
    let mut out = String::new();
    let mut groups = 0usize;
    let mut chars = raw.chars().peekable();
    let mut in_class = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let escape = chars.next().ok_or(INVALID)?;
                match escape {
                    'w' => out.push_str("[A-Za-z0-9_]"),
                    'W' => out.push_str("[^A-Za-z0-9_]"),
                    'd' => out.push_str("[0-9]"),
                    'D' => out.push_str("[^0-9]"),
                    's' => out.push_str("[ \t\n\u{b}\u{c}\r]"),
                    'S' => out.push_str("[^ \t\n\u{b}\u{c}\r]"),
                    'r' | 'n' | 'f' | 't' | 'A' | 'z' => {
                        out.push('\\');
                        out.push(escape);
                    }
                    value if value.is_ascii_punctuation() => {
                        out.push_str(&regex::escape(&value.to_string()))
                    }
                    _ => return Err(INVALID),
                }
            }
            '[' if !in_class => {
                in_class = true;
                out.push(c);
            }
            '[' => return Err(INVALID),
            ']' if in_class => {
                in_class = false;
                out.push(c);
            }
            '&' | '-' | '~' if in_class && chars.peek() == Some(&c) => return Err(INVALID),
            _ if in_class => {
                if insensitive && c.is_ascii_alphabetic() {
                    return Err(INVALID);
                }
                out.push(c);
            }
            '(' => {
                groups += 1;
                out.push(c);
                if chars.peek() == Some(&'?') {
                    chars.next();
                    if chars.next() != Some(':') {
                        return Err(INVALID);
                    }
                    out.push_str("?:");
                }
            }
            ')' => {
                groups = groups.checked_sub(1).ok_or(INVALID)?;
                out.push(c);
            }
            '.' => out.push_str(if dot_all {
                r"(?s:.)"
            } else {
                r"[^\n\r\x85\u{2028}\u{2029}]"
            }),
            '*' | '+' | '?' | '}' => {
                out.push(c);
                if chars.peek() == Some(&'?') {
                    out.push('?');
                    chars.next();
                }
                if matches!(chars.peek().copied(), Some('*' | '+' | '?' | '{')) {
                    return Err(INVALID);
                }
            }
            '$' if chars
                .peek()
                .copied()
                .is_some_and(|next| !matches!(next, ')' | '|')) =>
            {
                return Err(INVALID);
            }
            _ if insensitive && c.is_ascii_alphabetic() => {
                out.push('[');
                out.push(c.to_ascii_lowercase());
                out.push(c.to_ascii_uppercase());
                out.push(']');
            }
            _ => out.push(c),
        }
    }
    if in_class || groups != 0 {
        return Err(INVALID);
    }
    Ok(out)
}

fn expansion_error() -> AccessError {
    AccessError::SourceUnavailable("Invalid authorization pattern after substitution".into())
}

#[derive(Default)]
pub(super) enum ResourcePattern {
    #[default]
    Any,
    Fixed(Regex),
    User,
    WithUser(String),
}

impl ResourcePattern {
    pub fn parse(raw: &str) -> Result<Self, &'static str> {
        if raw == "{user}" {
            return Ok(Self::User);
        }
        if !raw.contains("{user}") {
            return compile(raw).map(Self::Fixed);
        }
        compile(&raw.replace("{user}", "user"))?;
        Ok(Self::WithUser(raw.to_owned()))
    }

    pub fn matches(&self, user: &str, value: &str) -> AccessResult<bool> {
        Ok(match self {
            Self::Any => true,
            Self::User => value == user,
            Self::Fixed(pattern) => pattern.is_match(value),
            Self::WithUser(pattern) => {
                let expanded = pattern.replace("{user}", &regex::escape(user));
                compile(&expanded)
                    .map_err(|_| expansion_error())?
                    .is_match(value)
            }
        })
    }
}

enum Part {
    Literal(String),
    Capture(usize),
}

/// Java replacement syntax is different from regex::Captures::expand.
/// Validate group numbers before a policy is published.
pub(super) struct Replacement(Vec<Part>);

impl Replacement {
    pub fn parse(text: &str, pattern: &Regex) -> Result<Self, &'static str> {
        let mut parts = Vec::new();
        let mut literal = String::new();
        let mut chars = text.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '$' => {
                    parts.push(Part::Literal(std::mem::take(&mut literal)));
                    let mut index =
                        chars.next().and_then(|c| c.to_digit(10)).ok_or(INVALID)? as usize;
                    if index >= pattern.captures_len() {
                        return Err(INVALID);
                    }
                    while let Some(digit) = chars.peek().and_then(|c| c.to_digit(10)) {
                        let next = index * 10 + digit as usize;
                        if next >= pattern.captures_len() {
                            break;
                        }
                        chars.next();
                        index = next;
                    }
                    parts.push(Part::Capture(index));
                }
                '\\' => literal.push(chars.next().ok_or(INVALID)?),
                _ => literal.push(c),
            }
        }
        parts.push(Part::Literal(literal));
        Ok(Self(parts))
    }

    fn render(&self, captures: Option<&Captures<'_>>) -> String {
        let mut result = String::new();
        for part in &self.0 {
            match part {
                Part::Literal(text) => result.push_str(text),
                Part::Capture(index) => {
                    if let Some(value) = captures.and_then(|captures| captures.get(*index)) {
                        result.push_str(value.as_str());
                    } else if captures.is_none() {
                        result.push('x');
                    }
                }
            }
        }
        result
    }

    pub fn validate_pattern(&self) -> Result<(), &'static str> {
        compile(&self.render(None)).map(|_| ())
    }

    pub fn target_matches(&self, captures: &Captures<'_>, value: &str) -> AccessResult<bool> {
        Ok(compile(&self.render(Some(captures)))
            .map_err(|_| expansion_error())?
            .is_match(value))
    }
}

/// Java Matcher.replaceAll starts a fresh unanchored search after matches().
/// It can visit multiple matches, including the last empty match.
pub(super) struct PrincipalMapping {
    search: Regex,
    replacement: Replacement,
}

impl PrincipalMapping {
    pub fn parse(pattern: &str, text: &str) -> Result<Self, &'static str> {
        let search = Regex::new(&translate(pattern)?).map_err(|_| INVALID)?;
        let replacement = Replacement::parse(text, &search)?;
        Ok(Self {
            search,
            replacement,
        })
    }

    pub fn extract(&self, principal: &str) -> String {
        let mut output = String::new();
        let mut start = 0;
        let mut offset = 0;
        while let Some(captures) = self.search.captures_at(principal, start) {
            let matched = captures.get(0).expect("whole match");
            output.push_str(&principal[offset..matched.start()]);
            output.push_str(&self.replacement.render(Some(&captures)));
            offset = matched.end();
            start = offset;
            if matched.is_empty() {
                let Some(next) = principal[start..].chars().next() else {
                    break;
                };
                start += next.len_utf8();
            }
        }
        output.push_str(&principal[offset..]);
        output
    }
}
