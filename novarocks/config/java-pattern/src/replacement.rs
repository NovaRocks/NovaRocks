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

use regex::Regex;

use super::{Captures, JavaPattern, PatternError, engine};

enum Part {
    Literal(String),
    Group(usize),
}

/// Whether the replacement text or the expression has to be changed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TemplateError {
    Text(PatternError),
    Capture(PatternError),
}

impl TemplateError {
    pub fn error(self) -> PatternError {
        match self {
            Self::Text(error) | Self::Capture(error) => error,
        }
    }
}

/// Replacement text in the syntax of `Matcher.appendReplacement()`.
pub struct Template(Vec<Part>);

impl Template {
    pub fn parse(text: &str, pattern: &JavaPattern) -> Result<Self, TemplateError> {
        let mut parts = Vec::new();
        let mut literal = String::new();
        let mut chars = text.chars().enumerate().peekable();
        while let Some((index, c)) = chars.next() {
            let refuse = |reason| TemplateError::Text(PatternError::at(index, reason));
            let group = match c {
                '\\' => {
                    let (_, next) = chars.next().ok_or(refuse("Incomplete escape"))?;
                    literal.push(next);
                    continue;
                }
                '$' => match chars.next() {
                    Some((_, '{')) => {
                        let mut name = String::new();
                        loop {
                            match chars.next() {
                                Some((_, '}')) => break,
                                Some((_, c)) => name.push(c),
                                None => return Err(refuse("Incomplete group reference")),
                            }
                        }
                        pattern
                            .group_named(&name)
                            .ok_or(refuse("Unknown group name"))?
                    }
                    Some((_, c)) if c.is_ascii_digit() => {
                        let digit = |c: char| c.to_digit(10).map(|digit| digit as usize);
                        let mut group = digit(c).expect("an ASCII digit");
                        if group > pattern.group_count() {
                            return Err(refuse("Unknown group number"));
                        }
                        // Java takes the longest number that names a group.
                        while let Some(next) = chars.peek().and_then(|(_, c)| digit(*c)) {
                            let next = group * 10 + next;
                            if next > pattern.group_count() {
                                break;
                            }
                            chars.next();
                            group = next;
                        }
                        group
                    }
                    _ => return Err(refuse("Invalid group reference")),
                },
                _ => {
                    literal.push(c);
                    continue;
                }
            };
            pattern
                .check_capture(group)
                .map_err(TemplateError::Capture)?;
            parts.push(Part::Literal(std::mem::take(&mut literal)));
            parts.push(Part::Group(group));
        }
        parts.push(Part::Literal(literal));
        Ok(Self(parts))
    }

    /// Fill the template once with the captures of a whole-input match.
    pub fn expand(&self, captures: &Captures<'_>) -> String {
        self.render(|group| captures.get(group))
    }

    /// Fill every group with the same text, to check a derived expression.
    pub fn expand_with(&self, text: &str) -> String {
        self.render(|_| Some(text))
    }

    fn render<'a>(&self, value: impl Fn(usize) -> Option<&'a str>) -> String {
        let mut output = String::new();
        for part in &self.0 {
            match part {
                Part::Literal(text) => output.push_str(text),
                // A group that did not take part contributes nothing.
                Part::Group(group) => output.push_str(value(*group).unwrap_or_default()),
            }
        }
        output
    }
}

/// `Matcher.replaceAll()`: replace every occurrence, not only a whole match.
pub struct Replacer {
    search: Regex,
    template: Template,
}

impl Replacer {
    pub fn new(pattern: &JavaPattern, text: &str) -> Result<Self, TemplateError> {
        let template = Template::parse(text, pattern)?;
        let search = engine(&pattern.body).map_err(TemplateError::Capture)?;
        Ok(Self { search, template })
    }

    pub fn replace_all(&self, input: &str) -> String {
        let mut output = String::new();
        let mut copied = 0;
        let mut start = 0;
        while let Some(captures) = self.search.captures_at(input, start) {
            let whole = captures.get(0).expect("whole match");
            output.push_str(&input[copied..whole.start()]);
            output.push_str(&self.template.expand(&Captures(captures)));
            copied = whole.end();
            start = copied;
            if whole.is_empty() {
                let Some(next) = input[start..].chars().next() else {
                    break;
                };
                start += next.len_utf8();
            }
        }
        output.push_str(&input[copied..]);
        output
    }
}
