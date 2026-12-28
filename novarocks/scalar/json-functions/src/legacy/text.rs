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

//! Selective traversal of the original VARCHAR. Never demand the rest of
//! the root after a positive match, except for the full scalar check.
use super::*;
use json_value::{TextScanner, Token, visit_string};
use novarocks_functions::legacy_json_path::Step;

struct Cursor<'a, 'w, W: JsonWork> {
    raw: &'a str,
    scan: TextScanner<'a, W::Reservation>,
    work: &'w mut W,
}

impl<'a, 'w, W: JsonWork> Cursor<'a, 'w, W> {
    fn new(raw: &'a str, work: &'w mut W) -> Self {
        Self {
            raw,
            scan: TextScanner::new(raw),
            work,
        }
    }
    fn next(&mut self) -> Result<Token<'a>, JsonError> {
        let root = self.scan.position() == 0;
        let token = self
            .scan
            .next_token(self.work)?
            .ok_or(JsonError::InvalidText(self.scan.position()))?;
        // Jackson checks the end of a keyword immediately. It also requires
        // whitespace after a root number. A number inside an array can be
        // delivered before the following separator is requested.
        if let Some(next) = self.raw[self.scan.position()..].chars().next() {
            let bad = match token {
                Token::Boolean(_) | Token::Null => next == '_' || next.is_alphanumeric(),
                Token::Number(_) if root => !matches!(next, ' ' | '\t' | '\r' | '\n'),
                _ => false,
            };
            if bad {
                return Err(JsonError::InvalidText(self.scan.position()));
            }
        }
        Ok(token)
    }
    fn skip(&mut self, value: Token<'_>) -> Result<(), JsonError> {
        if matches!(value, Token::Start(_)) {
            let mut depth = 1;
            while depth != 0 {
                match self.next()? {
                    Token::Start(_) => depth += 1,
                    Token::End => depth -= 1,
                    _ => {}
                }
            }
        }
        Ok(())
    }
    fn count(&mut self) -> Result<i64, JsonError> {
        let mut count = 0;
        loop {
            match self.next()? {
                Token::End => return Ok(count),
                Token::Key(..) => continue,
                item => {
                    self.skip(item)?;
                    count += 1;
                }
            }
        }
    }
    fn element(&mut self, index: usize) -> Read<Token<'a>> {
        for i in 0..=index {
            let item = self.next()?;
            if matches!(item, Token::End) {
                return Ok(None);
            }
            if i == index {
                return Ok(Some(item));
            }
            self.skip(item)?;
        }
        Ok(None)
    }
    fn member(&mut self, key: Step<'_>) -> Read<Token<'a>> {
        while let Token::Key(raw, _) = self.next()? {
            let hit = equals(raw, key.chars(), self.work)?;
            let value = self.next()?;
            if hit {
                return Ok(Some(value));
            }
            self.skip(value)?;
        }
        Ok(None)
    }
    fn select(&mut self, path: Path<'_>) -> Read<Token<'a>> {
        let mut value = self.next()?;
        let mut steps = path.steps();
        while let Some(step) = steps.next_step(|| self.work.step())? {
            let found = match value {
                Token::Start(true) => self.member(step)?,
                Token::Start(false) => match step.index(|| self.work.step())? {
                    Some(i) => self.element(i)?,
                    None => None,
                },
                _ => None,
            };
            let Some(child) = found else { return Ok(None) };
            value = child;
        }
        Ok(Some(value))
    }
}

fn equals(
    raw: &str,
    mut expected: impl Iterator<Item = char>,
    work: &mut impl JsonWork,
) -> Result<bool, JsonError> {
    let mut equal = true;
    visit_string(raw, work, |ch| equal &= expected.next() == Some(ch))?;
    Ok(equal && expected.next().is_none())
}

pub(super) fn scalar(raw: &str, work: &mut impl JsonWork) -> Read<bool> {
    let mut c = Cursor::new(raw, work);
    let value = c.next()?;
    c.skip(value)?;
    if c.scan.next_token(c.work)?.is_some() {
        return Err(JsonError::InvalidText(c.scan.position()));
    }
    Ok(Some(!matches!(value, Token::Start(_))))
}

pub(super) fn length(raw: &str, work: &mut impl JsonWork) -> Read<i64> {
    let mut c = Cursor::new(raw, work);
    if !matches!(c.next()?, Token::Start(false)) {
        return Ok(None);
    }
    c.count().map(Some)
}

pub(super) fn size(raw: &str, path: Path<'_>, work: &mut impl JsonWork) -> Read<i64> {
    let mut c = Cursor::new(raw, work);
    match c.select(path)? {
        None => Ok(None),
        Some(Token::Start(_)) => c.count().map(Some),
        Some(_) => Ok(Some(0)),
    }
}

pub(super) fn extract(
    raw: &str,
    path: Path<'_>,
    _row: &RowWork<'_>,
    work: &mut impl JsonWork,
) -> Read<String> {
    let Some(item) = Cursor::new(raw, work).select(path)? else {
        return Ok(None);
    };
    match item {
        Token::String(token, len) => {
            let mut out = allocate(len, work)?;
            visit_string(token, work, |ch| out.push(ch))?;
            Ok(Some(out))
        }
        Token::Number(token) => copy_text(token, work).map(Some),
        Token::Boolean(b) => copy_text(if b { "true" } else { "false" }, work).map(Some),
        _ => Ok(None),
    }
}

pub(super) fn extract_value(raw: &str, path: Path<'_>, work: &mut impl JsonWork) -> Read<Vec<u8>> {
    let mut c = Cursor::new(raw, work);
    let Some(item) = c.select(path)? else {
        return Ok(None);
    };
    let selected = match item {
        Token::Start(_) => {
            let start = c.scan.position() - 1;
            c.skip(item)?;
            &raw[start..c.scan.position()]
        }
        Token::String(token, _) | Token::Number(token) => token,
        Token::Boolean(true) => "true",
        Token::Boolean(false) => "false",
        Token::Null => "null",
        Token::Key(..) | Token::End => return Err(JsonValueError::Scalar.into()),
    };
    json_value::parse_extracted(selected, c.work).map(Some)
}

pub(super) fn get(raw: &str, index: i64, work: &mut impl JsonWork) -> Read<Vec<u8>> {
    if index == i64::MIN {
        return Ok(None);
    }
    let offset = if index < 0 {
        let Some(n) = length(raw, work)? else {
            return Ok(None);
        };
        n + index
    } else {
        index
    };
    let Ok(i) = usize::try_from(offset) else {
        return Ok(None);
    };
    let mut c = Cursor::new(raw, work);
    if !matches!(c.next()?, Token::Start(false)) {
        return Ok(None);
    }
    let Some(item) = c.element(i)? else {
        return Ok(None);
    };
    match item {
        Token::Null => Ok(None),
        Token::Number(token) => json_value::encode_element_number(token, c.work).map(Some),
        Token::Start(_) => {
            let start = c.scan.position() - 1;
            c.skip(item)?;
            json_value::parse(&raw[start..c.scan.position()], c.work).map(Some)
        }
        Token::String(token, _) => json_value::parse(token, c.work).map(Some),
        Token::Boolean(b) => {
            json_value::encode(json_value::Input::Scalar(Scalar::Boolean(b)), c.work).map(Some)
        }
        _ => Err(JsonValueError::Scalar.into()),
    }
}

pub(super) fn contains(
    raw: &str,
    needle: Needle<'_>,
    row: &RowWork<'_>,
    work: &mut impl JsonWork,
) -> Read<bool> {
    let mut c = Cursor::new(raw, work);
    if !matches!(c.next()?, Token::Start(false)) {
        return Ok(None);
    }
    loop {
        let item = c.next()?;
        let hit = match (item, needle) {
            (Token::End, _) => return Ok(Some(false)),
            (Token::Boolean(b), Needle::Bool(want)) => b == want,
            (Token::Number(raw), _) => needle.number(raw, row)?,
            (Token::String(token, _), Needle::Text(want)) => equals(token, want.chars(), c.work)?,
            _ => false,
        };
        if hit {
            return Ok(Some(true));
        }
        c.skip(item)?;
    }
}
