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

use std::fmt;

use crate::config::Mapping;
use novarocks_java_pattern::{JavaPattern, PatternError, Replacer, TemplateError};
use serde::Deserialize;

#[derive(Clone, Copy)]
enum Case {
    Keep,
    Lower,
    Upper,
}

impl Case {
    fn parse(text: Option<&str>) -> Option<Self> {
        let Some(text) = text else {
            return Some(Self::Keep);
        };
        Some(match text.trim().to_ascii_lowercase().as_str() {
            "keep" => Self::Keep,
            "lower" => Self::Lower,
            "upper" => Self::Upper,
            _ => return None,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rules {
    rules: Vec<RuleInput>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RuleInput {
    pattern: String,
    user: Option<String>,
    allow: Option<bool>,
    case: Option<String>,
}

/// Where and why a user mapping was refused. It never repeats the expression,
/// because a single expression can come from a sensitive reference.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MappingError {
    /// The field in the mapping file, such as `rules[1].pattern`.
    pub path: Option<String>,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub reason: String,
}

impl MappingError {
    fn new(path: Option<String>, reason: impl Into<String>) -> Self {
        Self {
            path,
            line: None,
            column: None,
            reason: reason.into(),
        }
    }
}

impl fmt::Display for MappingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(path) = &self.path {
            write!(formatter, "{path}: ")?;
        }
        if let (Some(line), Some(column)) = (self.line, self.column) {
            write!(formatter, "line {line} column {column}: ")?;
        }
        formatter.write_str(&self.reason)
    }
}

struct Rule {
    pattern: JavaPattern,
    /// `None` refuses the login.
    user: Option<Replacer>,
    case: Case,
}

pub(super) struct UserMapping(Vec<Rule>);

impl UserMapping {
    pub(super) fn prepare(input: Mapping) -> Result<Self, MappingError> {
        let single = |pattern| {
            let rule = RuleInput {
                pattern,
                ..RuleInput::default()
            };
            rule.prepare(|_| None).map(|rule| Self(vec![rule]))
        };
        let path = match input {
            Mapping::Identity => return single("(.*)".to_owned()),
            Mapping::Pattern(pattern) => return single(pattern),
            Mapping::File(path) => path,
        };
        let input = std::fs::read(path).map_err(|error| {
            MappingError::new(None, format!("Cannot read the file ({})", error.kind()))
        })?;
        let rules = serde_json::from_slice::<Rules>(&input)
            .map_err(|error| MappingError {
                path: None,
                line: Some(error.line()),
                column: Some(error.column()),
                reason: if error.is_data() {
                    "Unexpected field or value in the user mapping rules"
                } else {
                    "Invalid JSON syntax"
                }
                .to_owned(),
            })?
            .rules;
        if rules.is_empty() {
            return Err(MappingError::new(
                Some("rules".to_owned()),
                "At least one rule is required",
            ));
        }
        rules
            .into_iter()
            .enumerate()
            .map(|(index, rule)| rule.prepare(|field| Some(format!("rules[{index}].{field}"))))
            .collect::<Result<_, _>>()
            .map(Self)
    }

    pub(super) fn apply(&self, principal: &str) -> Option<String> {
        let rule = self
            .0
            .iter()
            .find(|rule| rule.pattern.is_match(principal))?;
        // Trino replaces every occurrence after the whole principal matched.
        let user = rule.user.as_ref()?.replace_all(principal);
        let user = user.trim_matches(|c| c <= ' ');
        if user.is_empty() {
            return None;
        }
        Some(match rule.case {
            Case::Keep => user.into(),
            Case::Lower => user.to_lowercase(),
            Case::Upper => user.to_uppercase(),
        })
    }
}

impl RuleInput {
    fn prepare(self, path: impl Fn(&str) -> Option<String>) -> Result<Rule, MappingError> {
        let refuse =
            |field: &str, error: PatternError| MappingError::new(path(field), error.to_string());
        let pattern =
            JavaPattern::compile(&self.pattern).map_err(|error| refuse("pattern", error))?;
        let case = Case::parse(self.case.as_deref())
            .ok_or_else(|| MappingError::new(path("case"), "Expected keep, lower or upper"))?;
        let user = if self.allow.unwrap_or(true) {
            if self.user.is_none() && pattern.group_count() == 0 {
                return Err(MappingError::new(
                    path("user"),
                    "The default $1 requires a capturing group in the pattern",
                ));
            }
            let text = self.user.as_deref().unwrap_or("$1");
            Some(Replacer::new(&pattern, text).map_err(|error| match error {
                TemplateError::Text(error) => refuse("user", error),
                TemplateError::Capture(error) => refuse("pattern", error),
            })?)
        } else {
            None
        };
        Ok(Rule {
            pattern,
            user,
            case,
        })
    }
}
