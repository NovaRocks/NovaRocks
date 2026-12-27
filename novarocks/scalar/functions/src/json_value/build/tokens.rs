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

//! Shared streaming JSON syntax. Consumers choose when to convert a number.
use super::*;

#[derive(Clone, Copy, Debug)]
pub enum Token<'a> {
    Start(bool),
    End,
    Key(&'a str, usize),
    String(&'a str, usize),
    Null,
    Boolean(bool),
    Number(&'a str),
}

/// Visit a quoted token without allocating its decoded representation.
pub fn visit_string(
    raw: &str,
    work: &mut impl JsonWork,
    mut visit: impl FnMut(char),
) -> Result<(), JsonError> {
    let mut adapter = WorkStep(work);
    let mut reader = Reader {
        raw,
        at: 0,
        work: &mut adapter,
    };
    reader
        .require(b'"')
        .map_err(|e| project_text(e, reader.at))?;
    while reader.byte() != Some(b'"') {
        visit(
            reader
                .string_char()
                .map_err(|e| project_text(e, reader.at))?,
        );
    }
    reader
        .require(b'"')
        .map_err(|e| project_text(e, reader.at))?;
    if reader.at != raw.len() {
        return Err(JsonError::InvalidText(reader.at));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Phase {
    FirstArrayItem,
    AnotherArrayItem,
    AfterArrayItem,
    FirstObjectKey,
    AnotherObjectKey,
    ObjectValue,
    AfterObjectValue,
}

pub struct TextScanner<'a, R> {
    raw: &'a str,
    at: usize,
    root: bool,
    phase: Scratch<Phase, R>,
}

impl<'a, R> TextScanner<'a, R> {
    pub fn new(raw: &'a str) -> Self {
        Self {
            raw,
            at: 0,
            root: false,
            phase: Scratch::new(),
        }
    }
}

impl<'a, R> TextScanner<'a, R> {
    pub fn position(&self) -> usize {
        self.at
    }

    pub fn next_token(
        &mut self,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<Option<Token<'a>>, JsonError> {
        let mut adapter = WorkStep(work);
        let mut reader = Reader {
            raw: self.raw,
            at: self.at,
            work: &mut adapter,
        };
        let event = text_step(&mut reader, &mut self.phase.values, &mut self.root)
            .map_err(|error| project_text(error, reader.at))?;
        self.at = reader.at;
        if let Some(Token::Start(object)) = event {
            if self.phase.values.len() == MAX_DEPTH {
                return Err(JsonError::Depth);
            }
            self.phase.push(
                if object {
                    Phase::FirstObjectKey
                } else {
                    Phase::FirstArrayItem
                },
                work,
            )?;
        }
        Ok(event)
    }
}

pub(super) fn project_text(error: LeafError, offset: usize) -> JsonError {
    match error {
        LeafError::Outer(error) => error.into(),
        LeafError::Parse(
            InvalidJson::Syntax | InvalidJson::NumberRange | InvalidJson::FloatParser(_),
        ) => JsonError::InvalidText(offset),
        #[cfg(test)]
        LeafError::Parse(InvalidJson::NestingDepth) => JsonError::InvalidText(offset),
        #[cfg(test)]
        LeafError::Conversion(_) => JsonValueError::Scalar.into(),
    }
}

fn text_step<'a>(
    reader: &mut Reader<'a, '_>,
    phase: &mut Vec<Phase>,
    root: &mut bool,
) -> Result<Option<Token<'a>>, LeafError> {
    use Phase::*;
    loop {
        reader.space()?;
        let Some(top) = phase.last_mut() else {
            if *root {
                return if reader.byte().is_none() {
                    Ok(None)
                } else {
                    Err(LeafError::Parse(InvalidJson::Syntax))
                };
            }
            *root = true;
            return text_item(reader).map(Some);
        };
        let byte = reader.byte();
        match *top {
            FirstArrayItem | AfterArrayItem if byte == Some(b']') => {
                reader.require(b']')?;
                phase.pop();
                return Ok(Some(Token::End));
            }
            FirstObjectKey | AfterObjectValue if byte == Some(b'}') => {
                reader.require(b'}')?;
                phase.pop();
                return Ok(Some(Token::End));
            }
            FirstArrayItem | AnotherArrayItem => {
                *top = AfterArrayItem;
                return text_item(reader).map(Some);
            }
            AfterArrayItem => {
                reader.require(b',')?;
                *top = AnotherArrayItem;
            }
            FirstObjectKey | AnotherObjectKey => {
                *top = ObjectValue;
                let (range, len) = reader.string_token()?;
                return Ok(Some(Token::Key(&reader.raw[range], len)));
            }
            ObjectValue => {
                reader.require(b':')?;
                reader.space()?;
                *top = AfterObjectValue;
                return text_item(reader).map(Some);
            }
            AfterObjectValue => {
                reader.require(b',')?;
                *top = AnotherObjectKey;
            }
        }
    }
}

fn text_item<'a>(reader: &mut Reader<'a, '_>) -> Result<Token<'a>, LeafError> {
    let source = match reader.byte() {
        Some(b'[') => {
            reader.require(b'[')?;
            return Ok(Token::Start(false));
        }
        Some(b'{') => {
            reader.require(b'{')?;
            return Ok(Token::Start(true));
        }
        Some(b'"') => {
            let (range, len) = reader.string_token()?;
            Token::String(&reader.raw[range], len)
        }
        Some(b'n') => {
            reader.literal(b"null")?;
            Token::Null
        }
        Some(b't') => {
            reader.literal(b"true")?;
            Token::Boolean(true)
        }
        Some(b'f') => {
            reader.literal(b"false")?;
            Token::Boolean(false)
        }
        Some(b'-' | b'0'..=b'9') => {
            let range = reader.number_token()?;
            Token::Number(&reader.raw[range])
        }
        _ => return Err(LeafError::Parse(InvalidJson::Syntax)),
    };
    Ok(source)
}
