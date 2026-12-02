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

//! The case-sensitive Trino 484 SQL/JSON path syntax, measured in the decoded
//! path string. The surrounding SQL literal retains its own source span.

mod lexer;
mod parse;

#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::fmt;

use crate::Span;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PathMode {
    Lax,
    Strict,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NumberKind {
    Integer,
    Decimal,
    Double,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Unary {
    Plus,
    Minus,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Binary {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Comparison {
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Method {
    Abs,
    Ceiling,
    Datetime(Option<Span>),
    Double,
    Floor,
    KeyValue,
    Size,
    Type,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemberName {
    pub span: Span,
    pub quoted: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Subscript {
    pub start: usize,
    pub end: Option<usize>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Step {
    Context,
    Current,
    Last,
    Parameter(Span),
    Null,
    Boolean(bool),
    Number {
        magnitude: Span,
        negative: bool,
        kind: NumberKind,
    },
    String(Span),
    Member {
        base: usize,
        name: Option<MemberName>,
    },
    Descendant {
        base: usize,
        name: MemberName,
    },
    Array {
        base: usize,
        /// Empty for `[*]`.
        subscripts: Vec<Subscript>,
    },
    Filter {
        base: usize,
        predicate: usize,
    },
    Unary {
        operand: usize,
        operation: Unary,
    },
    Binary {
        left: usize,
        right: usize,
        operation: Binary,
    },
    Method {
        base: usize,
        method: Method,
    },
    Comparison {
        left: usize,
        right: usize,
        operation: Comparison,
    },
    And(usize, usize),
    Or(usize, usize),
    Exists(usize),
    Not(usize),
    IsUnknown(usize),
    StartsWith {
        value: usize,
        prefix: usize,
    },
    LikeRegex {
        value: usize,
        pattern: Span,
        flags: Option<Span>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PathNode {
    /// Earliest source-ordered occurrence in this subtree.
    pub subtree_start: usize,
    pub span: Span,
    pub step: Step,
}

/// A rooted postorder sequence. Children are offsets into this path and are
/// consumed before their parent. Parentheses introduce no separate occurrence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Path {
    mode: PathMode,
    nodes: Vec<PathNode>,
}

impl Path {
    pub fn mode(&self) -> PathMode {
        self.mode
    }

    pub fn nodes(&self) -> &[PathNode] {
        &self.nodes
    }
}

/// Decode a string token obtained from this parser. In the path grammar a
/// doubled double quote denotes one quote, and backslash is literal.
pub fn decode_path_string_observed<E>(
    source: &str,
    token: Span,
    mut observe: impl FnMut() -> Result<(), E>,
) -> Result<Cow<'_, str>, E> {
    let body = &source[token.start() + 1..token.end() - 1];
    let mut quoted = false;
    for byte in body.bytes() {
        observe()?;
        quoted |= byte == b'"';
    }
    if !quoted {
        return Ok(Cow::Borrowed(body));
    }
    let mut decoded = String::with_capacity(body.len());
    let mut chars = body.chars();
    while let Some(ch) = chars.next() {
        observe()?;
        if ch == '"' {
            let second = chars.next();
            debug_assert_eq!(second, Some('"'), "checked path string token");
        }
        decoded.push(ch);
    }
    Ok(Cow::Owned(decoded))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SyntaxError {
    pub span: Span,
    pub expected: &'static str,
}

impl fmt::Display for SyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "expected {} in JSON path", self.expected)
    }
}

impl std::error::Error for SyntaxError {}

#[derive(Debug, Eq, PartialEq)]
pub enum ParseFailure<E> {
    Syntax(SyntaxError),
    Control(E),
}

/// Parse a decoded path with the caller's original control. Long lexical
/// tokens are included in the work passed to this observer.
pub fn parse_observed<E>(
    source: &str,
    observe: impl FnMut() -> Result<(), E>,
) -> Result<Path, ParseFailure<E>> {
    parse::parse(source, observe)
}
