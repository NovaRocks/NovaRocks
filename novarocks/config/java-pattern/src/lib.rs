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

//! Java regular expressions written in Trino configuration files.
//!
//! Trino evaluates these expressions with `java.util.regex`. This crate accepts
//! the subset whose match result and used captures are the same in Rust, and
//! rejects everything else when the configuration is loaded.

// Design: ADR-0394 (docs/adr/ADR-0394-match-java-patterns-within-a-checked-subset.md)
mod compiler;
mod replacement;

use std::fmt;

use regex::Regex;

pub use replacement::{Replacer, Template, TemplateError};

/// Why an expression or replacement text was refused. It never carries the
/// text itself, because that text can come from a sensitive reference.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PatternError {
    /// Zero-based character index in the original text.
    pub index: Option<usize>,
    pub reason: &'static str,
}

impl PatternError {
    fn at(index: usize, reason: &'static str) -> Self {
        Self {
            index: Some(index),
            reason,
        }
    }
}

impl fmt::Display for PatternError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.reason)?;
        if let Some(index) = self.index {
            write!(formatter, " near index {index}")?;
        }
        Ok(())
    }
}

impl std::error::Error for PatternError {}

struct Group {
    name: Option<String>,
    /// The quantifier that can run this group more than once.
    repeated_at: Option<usize>,
}

/// An expression with the result of `Matcher.matches()`.
pub struct JavaPattern {
    full: Regex,
    body: String,
    groups: Vec<Group>,
}

impl JavaPattern {
    pub fn compile(raw: &str) -> Result<Self, PatternError> {
        let compiler::Translation { body, groups } = compiler::translate(raw)?;
        let full = engine(&format!(r"\A(?:{body})\z"))?;
        Ok(Self { full, body, groups })
    }

    pub fn is_match(&self, input: &str) -> bool {
        self.full.is_match(input)
    }

    pub fn captures<'a>(&self, input: &'a str) -> Option<Captures<'a>> {
        self.full.captures(input).map(Captures)
    }

    /// The number of capturing groups, without the whole match.
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Real named groups in order, with their one-based numbers.
    pub fn named_groups(&self) -> impl Iterator<Item = (&str, usize)> {
        self.groups
            .iter()
            .enumerate()
            .filter_map(|(index, group)| Some((group.name.as_deref()?, index + 1)))
    }

    fn group_named(&self, name: &str) -> Option<usize> {
        self.named_groups()
            .find_map(|(known, index)| (known == name).then_some(index))
    }

    /// Check that the value of this group is the same in Java. Two engines can
    /// keep different iterations of a repeated group.
    pub fn check_capture(&self, group: usize) -> Result<(), PatternError> {
        match group.checked_sub(1).map(|index| &self.groups[index]) {
            Some(Group {
                repeated_at: Some(index),
                ..
            }) => Err(PatternError::at(
                *index,
                "A capturing group inside this repetition cannot be used",
            )),
            _ => Ok(()),
        }
    }
}

impl fmt::Debug for JavaPattern {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JavaPattern")
            .field("groups", &self.groups.len())
            .finish_non_exhaustive()
    }
}

/// Captures of one whole-input match.
pub struct Captures<'a>(regex::Captures<'a>);

impl<'a> Captures<'a> {
    /// `None` means that the group did not take part in the match.
    pub fn get(&self, group: usize) -> Option<&'a str> {
        self.0.get(group).map(|value| value.as_str())
    }
}

/// Make an expression that matches exactly this text.
pub fn quote(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len());
    for c in text.chars() {
        if c.is_ascii() && !c.is_ascii_alphanumeric() {
            quoted.push('\\');
        }
        quoted.push(c);
    }
    quoted
}

fn engine(translated: &str) -> Result<Regex, PatternError> {
    // The translation is always valid syntax, so only the engine's own nesting
    // and program size limits can fail here.
    Regex::new(translated).map_err(|_| PatternError {
        index: None,
        reason: "The expression exceeds the capacity of the regex engine",
    })
}
