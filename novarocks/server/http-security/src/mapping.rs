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

use crate::config::Mapping;
use regex::Regex;
use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum Case {
    #[default]
    Keep,
    Lower,
    Upper,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rules {
    rules: Vec<RuleInput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RuleInput {
    pattern: String,
    user: Option<String>,
    allow: Option<bool>,
    #[serde(default)]
    case: Case,
}

struct Rule {
    pattern: Regex,
    replace: Vec<Part>,
    allow: bool,
    case: Case,
}

enum Part {
    Literal(char),
    Capture(usize),
}

pub(super) struct UserMapping(Vec<Rule>);

impl UserMapping {
    pub(super) fn prepare(input: Mapping) -> Result<Self, String> {
        let rules = match input {
            Mapping::Identity => vec![RuleInput {
                pattern: "(.*)".into(),
                user: None,
                allow: None,
                case: Case::Keep,
            }],
            Mapping::Pattern(pattern) => vec![RuleInput {
                pattern,
                user: None,
                allow: None,
                case: Case::Keep,
            }],
            Mapping::File(path) => {
                let input = std::fs::read(path)
                    .map_err(|e| format!("cannot read user mapping file ({})", e.kind()))?;
                serde_json::from_slice::<Rules>(&input)
                    .map_err(|_| "invalid user mapping file")?
                    .rules
            }
        };
        if rules.is_empty() {
            return Err("user mapping rules cannot be empty".into());
        }
        rules
            .into_iter()
            .enumerate()
            .map(|(i, rule)| {
                let pattern = compile(&rule.pattern).ok_or_else(|| {
                    format!(
                        "invalid or unsupported user mapping pattern in rule {}",
                        i + 1
                    )
                })?;
                let allow = rule.allow.unwrap_or(true);
                let replace = if allow {
                    replacement(&pattern, rule.user.as_deref().unwrap_or("$1")).ok_or_else(
                        || format!("invalid user mapping replacement in rule {}", i + 1),
                    )?
                } else {
                    vec![]
                };
                Ok(Rule {
                    pattern,
                    replace,
                    allow,
                    case: rule.case,
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Self)
    }

    pub(super) fn apply(&self, principal: &str) -> Option<String> {
        for rule in &self.0 {
            let Some(captures) = rule.pattern.captures(principal) else {
                continue;
            };
            if !rule.allow {
                return None;
            }
            let mut user = String::new();
            for part in &rule.replace {
                match part {
                    Part::Literal(c) => user.push(*c),
                    Part::Capture(i) => {
                        if let Some(value) = captures.get(*i) {
                            user.push_str(value.as_str())
                        }
                    }
                }
            }
            let user = user.trim_matches(|c| c <= ' ');
            if user.is_empty() {
                return None;
            }
            return Some(match rule.case {
                Case::Keep => user.into(),
                Case::Lower => user.to_lowercase(),
                Case::Upper => user.to_uppercase(),
            });
        }
        None
    }
}

// Java Pattern's default predefined classes are ASCII. Only accept the
// intersection with Rust regex syntax, translating classes and line breaks.
fn compile(pattern: &str) -> Option<Regex> {
    let mut out = String::from(r"\A(?:");
    let mut chars = pattern.chars().peekable();
    let mut class = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let next = chars.next()?;
                match next {
                    'd' => out.push_str("[0-9]"),
                    'D' => out.push_str("[^0-9]"),
                    'w' => out.push_str("[a-zA-Z_0-9]"),
                    'W' => out.push_str("[^a-zA-Z_0-9]"),
                    's' => out.push_str(r"[ \t\n\x0B\f\r]"),
                    'S' => out.push_str(r"[^ \t\n\x0B\f\r]"),
                    'n' | 'r' | 't' | 'f' | 'A' | 'z' => {
                        out.push('\\');
                        out.push(next)
                    }
                    _ if !next.is_ascii_alphanumeric() => {
                        out.push_str(&regex::escape(&next.to_string()))
                    }
                    _ => return None,
                }
            }
            '[' if class => return None,
            '[' => {
                class = true;
                out.push(c)
            }
            ']' => {
                class = false;
                out.push(c)
            }
            '&' | '-' | '~' if class && chars.peek() == Some(&c) => return None,
            '.' if !class => out.push_str(r"[^\n\r\x{85}\x{2028}\x{2029}]"),
            '(' if !class && chars.peek() == Some(&'?') => {
                chars.next();
                if chars.next()? != ':' {
                    return None;
                }
                out.push_str("(?:");
            }
            '*' | '+' | '?' | '}' if !class && chars.peek() == Some(&'+') => return None,
            _ => out.push(c),
        }
    }
    out.push_str(r")\z");
    Regex::new(&out).ok()
}

// Java takes the longest valid numeric group, so "$1_suffix" and "$12"
// need not have the same meaning as a Rust regex replacement string.
fn replacement(re: &Regex, template: &str) -> Option<Vec<Part>> {
    let mut parts = vec![];
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => parts.push(Part::Literal(chars.next()?)),
            '$' => {
                let mut index = chars.next()?.to_digit(10)? as usize;
                if index >= re.captures_len() {
                    return None;
                }
                while let Some(digit) = chars.peek().and_then(|c| c.to_digit(10)) {
                    let next = index * 10 + digit as usize;
                    if next >= re.captures_len() {
                        break;
                    }
                    chars.next();
                    index = next;
                }
                parts.push(Part::Capture(index));
            }
            _ => parts.push(Part::Literal(c)),
        }
    }
    Some(parts)
}
