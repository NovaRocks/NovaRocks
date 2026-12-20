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

//! The legacy JsonPath grammar. SQL/JSON expressions have a different language.

use crate::{KernelFailure, unicode_decimal::bmp_decimal_digit_observed};
use icu_properties::{CodePointMapData, props::GeneralCategory};

/// Validated original UTF-8. No parsed steps are retained across rows.
#[derive(Clone, Copy, Debug)]
pub struct Path<'a>(&'a str);

#[derive(Clone, Copy, Debug)]
pub struct Step<'a>(&'a str);

impl Step<'_> {
    /// Only double quotes and backslashes can be escaped in quoted subscripts.
    pub fn chars(&self) -> impl Iterator<Item = char> + '_ {
        let mut input = self.0.chars();
        std::iter::from_fn(move || match input.next()? {
            '\\' => input.next(),
            c => Some(c),
        })
    }

    /// Integer.parseInt on the unescaped key. All negative indices miss.
    pub fn index(
        &self,
        mut tick: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Option<usize>, KernelFailure> {
        let mut chars = self.chars().peekable();
        let negative = chars.peek() == Some(&'-');
        if negative || chars.peek() == Some(&'+') {
            chars.next();
        }
        if chars.peek().is_none() {
            return Ok(None);
        }
        let mut value = 0i32;
        for ch in chars {
            tick()?;
            let Some(digit) = bmp_decimal_digit_observed(ch, &mut tick)? else {
                return Ok(None);
            };
            let Some(next) = value
                .checked_mul(10)
                .and_then(|n| n.checked_add(digit as i32))
            else {
                return Ok(None);
            };
            value = next;
        }
        Ok((!negative || value == 0).then_some(value as usize))
    }
}

fn bare(c: char, dot: bool) -> bool {
    if c.is_ascii() {
        return c.is_ascii_alphanumeric() || c == '_' || dot && c == ':';
    }
    // The Java tokenizer reads one UTF-16 code unit at a time.
    use GeneralCategory::*;
    c.len_utf16() == 1
        && matches!(
            CodePointMapData::<GeneralCategory>::new().get(c),
            UppercaseLetter
                | LowercaseLetter
                | TitlecaseLetter
                | ModifierLetter
                | OtherLetter
                | DecimalNumber
        )
}

pub struct Steps<'a>(&'a str);
impl<'a> Steps<'a> {
    pub fn next_step(
        &mut self,
        mut tick: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Option<Step<'a>>, KernelFailure> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let dot = self.0.starts_with('.');
        let Some(mut rest) = self.0.strip_prefix(['.', '[']) else {
            return Ok(None);
        };
        let quoted = !dot && rest.starts_with('"');
        if quoted {
            rest = &rest[1..];
        }
        let mut end = 0;
        let mut escaped = false;
        for c in rest.chars() {
            tick()?;
            if quoted {
                if escaped {
                    if !matches!(c, '"' | '\\') {
                        return Ok(None);
                    }
                    escaped = false;
                } else if c == '"' {
                    break;
                } else {
                    escaped = c == '\\';
                }
            } else if !bare(c, dot) {
                break;
            }
            end += c.len_utf8();
        }
        if escaped || (!quoted && end == 0) {
            return Ok(None);
        }
        let (token, mut suffix) = rest.split_at(end);
        if quoted {
            let Some(s) = suffix.strip_prefix('"') else {
                return Ok(None);
            };
            suffix = s;
        }
        if !dot {
            let Some(s) = suffix.strip_prefix(']') else {
                return Ok(None);
            };
            suffix = s;
        }
        self.0 = suffix;
        Ok(Some(Step(token)))
    }
}

impl<'a> Path<'a> {
    pub fn parse(
        text: &'a str,
        mut tick: impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Option<Self>, KernelFailure> {
        let Some(rest) = text.strip_prefix('$') else {
            return Ok(None);
        };
        let mut steps = Steps(rest);
        while !steps.0.is_empty() {
            if steps.next_step(&mut tick)?.is_none() {
                return Ok(None);
            }
        }
        Ok(Some(Self(text)))
    }

    pub fn steps(self) -> Steps<'a> {
        Steps(&self.0[1..])
    }
    pub(crate) fn text(self) -> &'a str {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_preserve_keys_and_read_indices_only_for_arrays() {
        let p = Path::parse(r#"$._中:2["a\"b\\c"]["+01"][2147483648][""]"#, || Ok(()))
            .unwrap()
            .unwrap();
        let mut s = p.steps();
        for (key, index) in [
            ("_中:2", None),
            ("a\"b\\c", None),
            ("+01", Some(1)),
            ("2147483648", None),
            ("", None),
        ] {
            let token = s.next_step(|| Ok(())).unwrap().unwrap();
            assert_eq!(token.chars().collect::<String>(), key);
            assert_eq!(token.index(|| Ok(())).unwrap(), index);
        }
        assert!(s.next_step(|| Ok(())).unwrap().is_none());
    }

    #[test]
    fn rejects_incomplete_and_sql_json_syntax() {
        for bad in [
            "",
            "$ ",
            "$.",
            "$[]",
            "$[0",
            "$[a:b]",
            "$[-1]",
            r#"$["a\n"]"#,
            "lax $.x",
            "$.🦀",
        ] {
            assert!(Path::parse(bad, || Ok(())).unwrap().is_none(), "{bad}");
        }
    }
}
