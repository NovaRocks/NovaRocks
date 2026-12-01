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

use super::lexer::{Lexer, Token, TokenKind};
use super::{
    Binary, Comparison, MemberName, Method, ParseFailure, Path, PathMode, PathNode, Step,
    Subscript, SyntaxError, Unary,
};

pub(super) fn parse<E, F: FnMut() -> Result<(), E>>(
    source: &str,
    control: F,
) -> Result<Path, ParseFailure<E>> {
    let mut lexer = Lexer::new(source, control);
    let current = lexer.next()?;
    let mut parser = Parser {
        lexer,
        current,
        nodes: Vec::new(),
    };

    let mode = match parser.current_text() {
        "lax" => PathMode::Lax,
        "strict" => PathMode::Strict,
        _ => return Err(parser.expected("'lax' or 'strict'")),
    };
    parser.advance()?;
    parser.expression(0, false)?;
    if parser.current.kind != TokenKind::Eof {
        return Err(parser.expected("a path operator or end of path"));
    }
    Ok(Path {
        mode,
        nodes: parser.nodes,
    })
}

struct Parser<'a, F> {
    lexer: Lexer<'a, F>,
    current: Token,
    nodes: Vec<PathNode>,
}

#[derive(Clone, Copy)]
struct Parsed {
    id: usize,
    span: Span,
    predicate: bool,
}

enum Infix {
    Arithmetic(Binary),
    Comparison(Comparison),
    StartsWith,
    LikeRegex,
    And,
    Or,
}

const MULTIPLICATIVE: u8 = 5;
const ADDITIVE: u8 = 4;
const PREDICATE: u8 = 3;

impl<E, F: FnMut() -> Result<(), E>> Parser<'_, F> {
    fn current_text(&self) -> &str {
        let span = self.current.span;
        &self.lexer.source[span.start()..span.end()]
    }

    fn expected(&self, expected: &'static str) -> ParseFailure<E> {
        ParseFailure::Syntax(SyntaxError {
            span: self.current.span,
            expected,
        })
    }

    fn advance(&mut self) -> Result<Token, ParseFailure<E>> {
        let consumed = self.current;
        self.current = self.lexer.next()?;
        Ok(consumed)
    }

    fn require(
        &mut self,
        token: TokenKind,
        expected: &'static str,
    ) -> Result<Token, ParseFailure<E>> {
        if self.current.kind != token {
            return Err(self.expected(expected));
        }
        self.advance()
    }

    fn require_word(&mut self, word: &'static str) -> Result<Token, ParseFailure<E>> {
        if self.current_text() != word {
            return Err(self.expected(word));
        }
        self.advance()
    }

    fn push(&mut self, step: Step, span: Span, first: Option<Parsed>, predicate: bool) -> Parsed {
        let id = self.nodes.len();
        let subtree_start = first.map_or(id, |first| self.nodes[first.id].subtree_start);
        self.nodes.push(PathNode {
            subtree_start,
            span,
            step,
        });
        Parsed {
            id,
            span,
            predicate,
        }
    }

    fn infix(&self, left: Parsed, allow_predicate: bool) -> Option<(Infix, u8)> {
        use TokenKind::*;
        if left.predicate {
            return match self.current.kind {
                And => Some((Infix::And, 2)),
                Or => Some((Infix::Or, 1)),
                _ => None,
            };
        }
        let binary = match self.current.kind {
            Plus => Some((Binary::Add, ADDITIVE)),
            Minus => Some((Binary::Subtract, ADDITIVE)),
            Asterisk => Some((Binary::Multiply, MULTIPLICATIVE)),
            Divide => Some((Binary::Divide, MULTIPLICATIVE)),
            Remainder => Some((Binary::Remainder, MULTIPLICATIVE)),
            _ => None,
        };
        if let Some((operation, binding)) = binary {
            return Some((Infix::Arithmetic(operation), binding));
        }
        if !allow_predicate {
            return None;
        }
        let operation = match self.current.kind {
            Equal => Infix::Comparison(Comparison::Equal),
            NotEqual => Infix::Comparison(Comparison::NotEqual),
            Less => Infix::Comparison(Comparison::Less),
            LessEqual => Infix::Comparison(Comparison::LessEqual),
            Greater => Infix::Comparison(Comparison::Greater),
            GreaterEqual => Infix::Comparison(Comparison::GreaterEqual),
            Word if self.current_text() == "starts" => Infix::StartsWith,
            Word if self.current_text() == "like_regex" => Infix::LikeRegex,
            _ => return None,
        };
        Some((operation, PREDICATE))
    }

    #[recursive::recursive]
    fn expression(
        &mut self,
        minimum: u8,
        allow_predicate: bool,
    ) -> Result<Parsed, ParseFailure<E>> {
        let mut left = self.prefix(allow_predicate)?;
        while let Some((operator, binding)) = self.infix(left, allow_predicate) {
            if binding < minimum {
                break;
            }
            self.advance()?;
            left = match operator {
                Infix::Arithmetic(operation) => {
                    let right = self.expression(binding + 1, false)?;
                    self.push(
                        Step::Binary {
                            left: left.id,
                            right: right.id,
                            operation,
                        },
                        left.span.cover(right.span),
                        Some(left),
                        false,
                    )
                }
                Infix::Comparison(operation) => {
                    let right = self.expression(binding + 1, false)?;
                    self.push(
                        Step::Comparison {
                            left: left.id,
                            right: right.id,
                            operation,
                        },
                        left.span.cover(right.span),
                        Some(left),
                        true,
                    )
                }
                Infix::And | Infix::Or => {
                    let right = self.expression(binding + 1, true)?;
                    let right = self.require_predicate(right)?;
                    let step = if matches!(operator, Infix::And) {
                        Step::And(left.id, right.id)
                    } else {
                        Step::Or(left.id, right.id)
                    };
                    self.push(step, left.span.cover(right.span), Some(left), true)
                }
                Infix::StartsWith => self.starts_with(left)?,
                Infix::LikeRegex => self.like_regex(left)?,
            }
        }
        Ok(left)
    }

    fn prefix(&mut self, allow_predicate: bool) -> Result<Parsed, ParseFailure<E>> {
        use TokenKind::*;
        let token = self.current;
        if allow_predicate && token.kind == Not {
            self.advance()?;
            let inner = self.delimited_predicate()?;
            return Ok(self.push(
                Step::Not(inner.id),
                token.span.cover(inner.span),
                Some(inner),
                true,
            ));
        }
        if allow_predicate && self.current_text() == "exists" {
            return self.exists_predicate();
        }
        if matches!(token.kind, Plus | Minus) {
            self.advance()?;
            if token.kind == Minus
                && let Number(kind) = self.current.kind
            {
                let magnitude = self.advance()?.span;
                let negative_literal = self.push(
                    Step::Number {
                        magnitude,
                        negative: true,
                        kind,
                    },
                    token.span.cover(magnitude),
                    None,
                    false,
                );
                return self.accessors(negative_literal);
            }
            let operand = self.expression(MULTIPLICATIVE + 1, false)?;
            let operation = if token.kind == Plus {
                Unary::Plus
            } else {
                Unary::Minus
            };
            return Ok(self.push(
                Step::Unary {
                    operand: operand.id,
                    operation,
                },
                token.span.cover(operand.span),
                Some(operand),
                false,
            ));
        }
        let primary = if token.kind == LeftParen {
            self.advance()?;
            let inner = self.expression(0, allow_predicate)?;
            let closing = self.require(RightParen, "')'")?.span;
            let grouped = Parsed {
                span: token.span.cover(closing),
                ..inner
            };
            if grouped.predicate && self.current_text() == "is" {
                self.advance()?;
                let end = self.require_word("unknown")?.span;
                return Ok(self.push(
                    Step::IsUnknown(grouped.id),
                    grouped.span.cover(end),
                    Some(grouped),
                    true,
                ));
            }
            grouped
        } else {
            self.atom()?
        };
        if primary.predicate {
            Ok(primary)
        } else {
            self.accessors(primary)
        }
    }

    fn atom(&mut self) -> Result<Parsed, ParseFailure<E>> {
        use TokenKind::*;
        let token = self.current;
        let step = match token.kind {
            Context => Step::Context,
            Current => Step::Current,
            Parameter => Step::Parameter(Span::new(token.span.start() + 1, token.span.end())),
            String => Step::String(token.span),
            Number(kind) => Step::Number {
                magnitude: token.span,
                negative: false,
                kind,
            },
            Word => match self.current_text() {
                "null" => Step::Null,
                "true" => Step::Boolean(true),
                "false" => Step::Boolean(false),
                "last" => Step::Last,
                _ => return Err(self.expected("a path expression")),
            },
            _ => return Err(self.expected("a path expression")),
        };
        self.advance()?;
        Ok(self.push(step, token.span, None, false))
    }

    fn require_predicate(&self, expression: Parsed) -> Result<Parsed, ParseFailure<E>> {
        if expression.predicate {
            Ok(expression)
        } else {
            Err(self.expected("a predicate operator"))
        }
    }

    fn delimited_predicate(&mut self) -> Result<Parsed, ParseFailure<E>> {
        if self.current_text() == "exists" {
            self.exists_predicate()
        } else {
            let opening = self.require(TokenKind::LeftParen, "'exists' or '('")?;
            let inner = self.expression(0, true)?;
            let inner = self.require_predicate(inner)?;
            let closing = self.require(TokenKind::RightParen, "')'")?;
            Ok(Parsed {
                span: opening.span.cover(closing.span),
                ..inner
            })
        }
    }

    fn exists_predicate(&mut self) -> Result<Parsed, ParseFailure<E>> {
        let opening = self.advance()?;
        self.require(TokenKind::LeftParen, "'('")?;
        let path = self.expression(0, false)?;
        let closing = self.require(TokenKind::RightParen, "')'")?;
        Ok(self.push(
            Step::Exists(path.id),
            opening.span.cover(closing.span),
            Some(path),
            true,
        ))
    }

    fn starts_with(&mut self, left: Parsed) -> Result<Parsed, ParseFailure<E>> {
        self.require_word("with")?;
        let prefix = match self.current.kind {
            TokenKind::String | TokenKind::Parameter => self.atom()?,
            _ => return Err(self.expected("a string or named parameter")),
        };
        Ok(self.push(
            Step::StartsWith {
                value: left.id,
                prefix: prefix.id,
            },
            left.span.cover(prefix.span),
            Some(left),
            true,
        ))
    }

    fn like_regex(&mut self, left: Parsed) -> Result<Parsed, ParseFailure<E>> {
        let pattern = self.require(TokenKind::String, "a regex string")?.span;
        let flags = if self.current_text() == "flag" {
            self.advance()?;
            Some(self.require(TokenKind::String, "a flag string")?.span)
        } else {
            None
        };
        Ok(self.push(
            Step::LikeRegex {
                value: left.id,
                pattern,
                flags,
            },
            left.span.cover(flags.unwrap_or(pattern)),
            Some(left),
            true,
        ))
    }

    fn accessors(&mut self, mut base: Parsed) -> Result<Parsed, ParseFailure<E>> {
        use TokenKind::*;
        loop {
            base = match self.current.kind {
                LeftBracket => self.array_accessor(base)?,
                Dot | Descendant => self.member_accessor(base)?,
                Question => {
                    self.advance()?;
                    self.require(LeftParen, "'('")?;
                    let predicate = self.expression(0, true)?;
                    let predicate = self.require_predicate(predicate)?;
                    let end = self.require(RightParen, "')'")?.span;
                    self.push(
                        Step::Filter {
                            base: base.id,
                            predicate: predicate.id,
                        },
                        base.span.cover(end),
                        Some(base),
                        false,
                    )
                }
                _ => return Ok(base),
            };
        }
    }

    fn array_accessor(&mut self, base: Parsed) -> Result<Parsed, ParseFailure<E>> {
        use TokenKind::*;
        self.advance()?;
        let mut subscripts = Vec::new();
        if self.current.kind == Asterisk {
            self.advance()?;
        } else {
            loop {
                let start = self.expression(0, false)?.id;
                let end = if self.current_text() == "to" {
                    self.advance()?;
                    Some(self.expression(0, false)?.id)
                } else {
                    None
                };
                subscripts.push(Subscript { start, end });
                if self.current.kind != Comma {
                    break;
                }
                self.advance()?;
            }
        }
        let closing = self.require(RightBracket, "']'")?.span;
        Ok(self.push(
            Step::Array {
                base: base.id,
                subscripts,
            },
            base.span.cover(closing),
            Some(base),
            false,
        ))
    }

    fn member_accessor(&mut self, base: Parsed) -> Result<Parsed, ParseFailure<E>> {
        use TokenKind::*;
        let descendant = self.advance()?.kind == Descendant;
        if !descendant && self.current.kind == Asterisk {
            let star = self.advance()?;
            return Ok(self.push(
                Step::Member {
                    base: base.id,
                    name: None,
                },
                base.span.cover(star.span),
                Some(base),
                false,
            ));
        }

        let token = self.current;
        if !matches!(token.kind, Word | String | Minus) {
            return Err(self.expected("a member name"));
        }
        let method = if !descendant && token.kind == Word {
            match self.current_text() {
                "abs" => Some(Method::Abs),
                "ceiling" => Some(Method::Ceiling),
                "datetime" => Some(Method::Datetime(None)),
                "double" => Some(Method::Double),
                "floor" => Some(Method::Floor),
                "keyvalue" => Some(Method::KeyValue),
                "size" => Some(Method::Size),
                "type" => Some(Method::Type),
                _ => None,
            }
        } else {
            None
        };
        self.advance()?;
        if let Some(mut method) = method
            && self.current.kind == LeftParen
        {
            self.advance()?;
            if matches!(method, Method::Datetime(_)) && self.current.kind == String {
                method = Method::Datetime(Some(self.advance()?.span));
            }
            let closing = self.require(RightParen, "')'")?;
            return Ok(self.push(
                Step::Method {
                    base: base.id,
                    method,
                },
                base.span.cover(closing.span),
                Some(base),
                false,
            ));
        }

        let name = MemberName {
            span: token.span,
            quoted: token.kind == String,
        };
        let step = if descendant {
            Step::Descendant {
                base: base.id,
                name,
            }
        } else {
            Step::Member {
                base: base.id,
                name: Some(name),
            }
        };
        Ok(self.push(step, base.span.cover(token.span), Some(base), false))
    }
}
