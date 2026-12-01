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

use crate::Span;

use super::{NumberKind, ParseFailure};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TokenKind {
    Eof,
    Word,
    Number(NumberKind),
    String,
    Parameter,
    Context,
    Current,
    Plus,
    Minus,
    Asterisk,
    Divide,
    Remainder,
    Dot,
    Descendant,
    LeftBracket,
    RightBracket,
    Comma,
    Question,
    LeftParen,
    RightParen,
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    And,
    Or,
    Not,
    Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Token {
    pub kind: TokenKind,
    pub span: Span,
}

pub(super) struct Lexer<'a, F> {
    pub source: &'a str,
    offset: usize,
    observe: F,
}

impl<'a, E, F: FnMut() -> Result<(), E>> Lexer<'a, F> {
    pub(super) fn new(source: &'a str, observe: F) -> Self {
        Self {
            source,
            offset: 0,
            observe,
        }
    }

    pub(super) fn next(&mut self) -> Result<Token, ParseFailure<E>> {
        use TokenKind::*;
        self.consume_while(|c| matches!(c, b' ' | b'\r' | b'\n' | b'\t'))?;
        let start = self.offset;
        let Some(byte) = self.peek(0) else {
            return Ok(Token {
                kind: Eof,
                span: Span::new(start, start),
            });
        };
        let kind = match byte {
            b'"' => self.string()?,
            b'0'..=b'9' => self.number()?,
            b'.' if self.peek(1).is_some_and(|n| n.is_ascii_digit()) => self.number()?,
            b'$' if self.peek(1).is_some_and(is_word_start) => {
                self.consume(2)?;
                self.consume_while(is_word)?;
                Parameter
            }
            b if is_word_start(b) => {
                self.consume(1)?;
                self.consume_while(is_word)?;
                Word
            }
            _ => {
                let (kind, width) = match (byte, self.peek(1)) {
                    (b'.', Some(b'.')) => (Descendant, 2),
                    (b'<', Some(b'>')) | (b'!', Some(b'=')) => (NotEqual, 2),
                    (b'<', Some(b'=')) => (LessEqual, 2),
                    (b'>', Some(b'=')) => (GreaterEqual, 2),
                    (b'=', Some(b'=')) => (Equal, 2),
                    (b'&', Some(b'&')) => (And, 2),
                    (b'|', Some(b'|')) => (Or, 2),
                    (b'$', _) => (Context, 1),
                    (b'@', _) => (Current, 1),
                    (b'+', _) => (Plus, 1),
                    (b'-', _) => (Minus, 1),
                    (b'*', _) => (Asterisk, 1),
                    (b'/', _) => (Divide, 1),
                    (b'%', _) => (Remainder, 1),
                    (b'.', _) => (Dot, 1),
                    (b'[', _) => (LeftBracket, 1),
                    (b']', _) => (RightBracket, 1),
                    (b',', _) => (Comma, 1),
                    (b'?', _) => (Question, 1),
                    (b'(', _) => (LeftParen, 1),
                    (b')', _) => (RightParen, 1),
                    (b'!', _) => (Not, 1),
                    (b'<', _) => (Less, 1),
                    (b'>', _) => (Greater, 1),
                    _ => (
                        Other,
                        self.source[start..].chars().next().unwrap().len_utf8(),
                    ),
                };
                self.consume(width)?;
                kind
            }
        };
        Ok(Token {
            kind,
            span: Span::new(start, self.offset),
        })
    }

    fn peek(&self, lookahead: usize) -> Option<u8> {
        self.source.as_bytes().get(self.offset + lookahead).copied()
    }

    fn consume(&mut self, count: usize) -> Result<(), ParseFailure<E>> {
        for _ in 0..count {
            (self.observe)().map_err(ParseFailure::Control)?;
            self.offset += 1;
        }
        Ok(())
    }

    fn consume_while(&mut self, predicate: impl Fn(u8) -> bool) -> Result<(), ParseFailure<E>> {
        while self.peek(0).is_some_and(&predicate) {
            self.consume(1)?;
        }
        Ok(())
    }

    fn number(&mut self) -> Result<TokenKind, ParseFailure<E>> {
        self.consume_while(|c| c.is_ascii_digit())?;
        let mut kind = NumberKind::Integer;
        if self.peek(0) == Some(b'.') {
            self.consume(1)?;
            self.consume_while(|c| c.is_ascii_digit())?;
            kind = NumberKind::Decimal;
        }
        if matches!(self.peek(0), Some(b'e' | b'E')) {
            let exponent_start = if matches!(self.peek(1), Some(b'+' | b'-')) {
                2
            } else {
                1
            };
            if self
                .peek(exponent_start)
                .is_some_and(|n| n.is_ascii_digit())
            {
                self.consume(exponent_start)?;
                self.consume_while(|c| c.is_ascii_digit())?;
                kind = NumberKind::Double;
            }
        }
        Ok(TokenKind::Number(kind))
    }

    fn string(&mut self) -> Result<TokenKind, ParseFailure<E>> {
        self.consume(1)?;
        let mut closing = None;
        while let Some(byte) = self.peek(0) {
            self.consume(1)?;
            if byte == b'"' {
                if self.peek(0) != Some(b'"') {
                    return Ok(TokenKind::String);
                }
                // The first quote of a pair can be the longest legal closing
                // quote if the prospective longer token never closes.
                closing = Some(self.offset);
                self.consume(1)?;
            }
        }
        if let Some(closing) = closing {
            self.offset = closing;
            Ok(TokenKind::String)
        } else {
            Ok(TokenKind::Other)
        }
    }
}

fn is_word_start(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_'
}

fn is_word(c: u8) -> bool {
    is_word_start(c) || c.is_ascii_digit()
}
