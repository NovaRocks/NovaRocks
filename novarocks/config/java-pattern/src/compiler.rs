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

use std::collections::HashSet;
use std::fmt::Write as _;
use std::iter::Peekable;
use std::str::Chars;

use super::{Group, PatternError};

pub(super) struct Translation {
    pub body: String,
    pub groups: Vec<Group>,
}

/// What an element can do, as far as the equivalence checks need it.
#[derive(Clone, Copy)]
struct Shape {
    consumes: bool,
    nullable: bool,
    /// A `$` inside the element. Java also matches it before a final line
    /// terminator, so nothing that can consume input may follow it.
    dollar: Option<usize>,
}

impl Shape {
    const EMPTY: Self = Self {
        consumes: false,
        nullable: true,
        dollar: None,
    };
    const CHARACTER: Self = Self {
        consumes: true,
        nullable: false,
        dollar: None,
    };
}

struct Frame {
    open_at: usize,
    first_group: usize,
    finished: Option<Shape>,
    branch: Shape,
}

impl Frame {
    fn new(open_at: usize, first_group: usize) -> Self {
        Self {
            open_at,
            first_group,
            finished: None,
            branch: Shape::EMPTY,
        }
    }

    fn append(&mut self, element: Shape) -> Result<(), PatternError> {
        if let Some(index) = self.branch.dollar
            && element.consumes
        {
            return Err(dollar(index));
        }
        self.branch = Shape {
            consumes: self.branch.consumes || element.consumes,
            nullable: self.branch.nullable && element.nullable,
            dollar: self.branch.dollar.or(element.dollar),
        };
        Ok(())
    }

    fn end_branch(&mut self) {
        let branch = std::mem::replace(&mut self.branch, Shape::EMPTY);
        self.finished = Some(match self.finished {
            None => branch,
            Some(other) => Shape {
                consumes: other.consumes || branch.consumes,
                nullable: other.nullable || branch.nullable,
                dollar: other.dollar.or(branch.dollar),
            },
        });
    }

    fn close(mut self) -> Shape {
        self.end_branch();
        self.finished.expect("the last branch was added")
    }
}

fn dollar(index: usize) -> PatternError {
    PatternError::at(index, "Nothing that consumes input can follow $")
}

struct Cursor<'a> {
    chars: Peekable<Chars<'a>>,
    index: usize,
}

impl Cursor<'_> {
    fn next(&mut self) -> Option<char> {
        let next = self.chars.next();
        self.index += usize::from(next.is_some());
        next
    }

    fn peek(&mut self) -> Option<char> {
        self.chars.peek().copied()
    }

    fn accept(&mut self, expected: char) -> bool {
        let found = self.peek() == Some(expected);
        if found {
            self.next();
        }
        found
    }

    fn starts_with(&self, prefix: &str) -> bool {
        let mut rest = self.chars.clone();
        prefix.chars().all(|expected| rest.next() == Some(expected))
    }
}

#[derive(Clone, Copy, Default)]
struct Flags {
    ignore_case: bool,
    dot_all: bool,
}

enum Escape {
    Literal(char),
    Class(&'static str),
    Start,
    End,
}

pub(super) fn translate(raw: &str) -> Result<Translation, PatternError> {
    let mut cursor = Cursor {
        chars: raw.chars().peekable(),
        index: 0,
    };
    let flags = leading_flags(&mut cursor);
    let mut body = String::new();
    let mut groups: Vec<Group> = Vec::new();
    let mut names = HashSet::new();
    // An explicit stack keeps deep nesting off the call stack.
    let mut open: Vec<Frame> = Vec::new();
    let mut current = Frame::new(0, 0);
    loop {
        let index = cursor.index;
        let Some(c) = cursor.next() else { break };
        let mut first_group = groups.len();
        let mut element = match c {
            '|' => {
                current.end_branch();
                body.push('|');
                continue;
            }
            '(' => {
                let frame = Frame::new(index, groups.len());
                match group_name(&mut cursor)? {
                    GroupKind::Plain => body.push_str("(?:"),
                    GroupKind::Capture(name) => {
                        if let Some(name) = &name
                            && !names.insert(name.clone())
                        {
                            return Err(PatternError::at(index, "Duplicate group name"));
                        }
                        groups.push(Group {
                            name,
                            repeated_at: None,
                        });
                        body.push('(');
                    }
                }
                open.push(std::mem::replace(&mut current, frame));
                continue;
            }
            ')' => {
                let outer = open
                    .pop()
                    .ok_or(PatternError::at(index, "Unmatched closing parenthesis"))?;
                let closed = std::mem::replace(&mut current, outer);
                first_group = closed.first_group;
                body.push(')');
                closed.close()
            }
            '^' => {
                body.push_str(r"\A");
                Shape::EMPTY
            }
            '$' => {
                body.push_str(r"\z");
                Shape {
                    dollar: Some(index),
                    ..Shape::EMPTY
                }
            }
            '.' => {
                body.push_str(if flags.dot_all {
                    "(?s:.)"
                } else {
                    r"[^\n\r\x{85}\x{2028}\x{2029}]"
                });
                Shape::CHARACTER
            }
            '[' => {
                class(&mut cursor, index, flags, &mut body)?;
                Shape::CHARACTER
            }
            '\\' => match escape(&mut cursor, index)? {
                Escape::Literal(c) => {
                    literal(&mut body, c, flags);
                    Shape::CHARACTER
                }
                Escape::Class(items) => {
                    let _ = write!(body, "[{items}]");
                    Shape::CHARACTER
                }
                Escape::Start => {
                    body.push_str(r"\A");
                    Shape::EMPTY
                }
                Escape::End => {
                    body.push_str(r"\z");
                    Shape::EMPTY
                }
            },
            '*' | '+' | '?' | '{' => {
                return Err(PatternError::at(
                    index,
                    "A quantifier has nothing to repeat",
                ));
            }
            _ => {
                literal(&mut body, c, flags);
                Shape::CHARACTER
            }
        };
        let quantifier_at = cursor.index;
        if let Some((min, max)) = quantifier(&mut cursor, &mut body)? {
            if max == Some(0) {
                element = Shape::EMPTY;
            } else if max != Some(1) {
                if element.nullable {
                    return Err(PatternError::at(
                        quantifier_at,
                        "The repeated part can match an empty string",
                    ));
                }
                if let Some(index) = element.dollar {
                    return Err(dollar(index));
                }
            }
            // `{1}` repeats as well. After a failed branch Java clears the
            // groups inside an optional part, but not those inside `{1}`.
            if max != Some(0) && (min, max) != (0, Some(1)) {
                for group in &mut groups[first_group..] {
                    group.repeated_at.get_or_insert(quantifier_at);
                }
            }
            element.nullable |= min == 0;
        }
        current.append(element)?;
    }
    if !open.is_empty() {
        return Err(PatternError::at(current.open_at, "Unclosed group"));
    }
    Ok(Translation { body, groups })
}

/// Consume `(?i)`, `(?s)` and their combinations. Anything else that starts
/// with `(?` is left for the group parser.
fn leading_flags(cursor: &mut Cursor<'_>) -> Flags {
    let mut flags = Flags::default();
    while cursor.starts_with("(?") {
        let mut rest = cursor.chars.clone().skip(2);
        let mut next = flags;
        let mut length = 0;
        let closed = loop {
            match rest.next() {
                Some('i') => next.ignore_case = true,
                Some('s') => next.dot_all = true,
                Some(')') => break length > 0,
                _ => break false,
            }
            length += 1;
        };
        if !closed {
            break;
        }
        for _ in 0..length + 3 {
            cursor.next();
        }
        flags = next;
    }
    flags
}

enum GroupKind {
    Plain,
    Capture(Option<String>),
}

fn group_name(cursor: &mut Cursor<'_>) -> Result<GroupKind, PatternError> {
    if !cursor.accept('?') {
        return Ok(GroupKind::Capture(None));
    }
    let index = cursor.index;
    match cursor.next() {
        Some(':') => Ok(GroupKind::Plain),
        Some('<') if !matches!(cursor.peek(), Some('=' | '!')) => {
            let start = cursor.index;
            let mut name = String::new();
            while let Some(c) = cursor.next() {
                match c {
                    '>' if !name.is_empty() => return Ok(GroupKind::Capture(Some(name))),
                    _ if c.is_ascii_alphabetic() || (!name.is_empty() && c.is_ascii_digit()) => {
                        name.push(c)
                    }
                    _ => break,
                }
            }
            Err(PatternError::at(start, "Invalid group name"))
        }
        Some('i' | 's' | 'd' | 'm' | 'u' | 'x' | 'U' | '-' | ')') => Err(PatternError::at(
            index,
            "Only (?i) and (?s) are supported, at the start of the expression",
        )),
        Some('=' | '!' | '<') => Err(PatternError::at(
            index,
            "Lookahead and lookbehind are not supported",
        )),
        _ => Err(PatternError::at(index, "Unsupported group syntax")),
    }
}

/// Parse one quantifier and copy it. The result is its minimum and maximum.
fn quantifier(
    cursor: &mut Cursor<'_>,
    body: &mut String,
) -> Result<Option<(u32, Option<u32>)>, PatternError> {
    let index = cursor.index;
    let bounds = match cursor.peek() {
        Some('*') => (0, None),
        Some('+') => (1, None),
        Some('?') => (0, Some(1)),
        Some('{') => {
            let invalid = PatternError::at(index, "Invalid repetition count");
            cursor.next();
            let min = count(cursor).ok_or(invalid)?;
            let max = if !cursor.accept(',') {
                Some(min)
            } else if cursor.peek() == Some('}') {
                None
            } else {
                Some(count(cursor).ok_or(invalid)?)
            };
            if cursor.peek() != Some('}') || max.is_some_and(|max| max < min) {
                return Err(invalid);
            }
            (min, max)
        }
        _ => return Ok(None),
    };
    cursor.next();
    match bounds {
        (min, Some(max)) => write!(body, "{{{min},{max}}}"),
        (min, None) => write!(body, "{{{min},}}"),
    }
    .expect("writing to a string cannot fail");
    if cursor.accept('?') {
        body.push('?');
    }
    let index = cursor.index;
    match cursor.peek() {
        Some('+') => Err(PatternError::at(
            index,
            "Possessive quantifiers are not supported",
        )),
        Some('*' | '?' | '{') => Err(PatternError::at(
            index,
            "A quantifier has nothing to repeat",
        )),
        _ => Ok(Some(bounds)),
    }
}

fn count(cursor: &mut Cursor<'_>) -> Option<u32> {
    let mut value = None;
    while let Some(digit) = cursor.peek().and_then(|c| c.to_digit(10)) {
        // Java keeps the count in a signed int.
        let next = value.unwrap_or(0u32).checked_mul(10)?.checked_add(digit)?;
        if next > i32::MAX as u32 {
            return None;
        }
        value = Some(next);
        cursor.next();
    }
    value
}

fn escape(cursor: &mut Cursor<'_>, index: usize) -> Result<Escape, PatternError> {
    // Java's predefined classes contain only ASCII characters by default.
    Ok(match cursor.next() {
        Some('d') => Escape::Class("0-9"),
        Some('D') => Escape::Class("^0-9"),
        Some('w') => Escape::Class("a-zA-Z_0-9"),
        Some('W') => Escape::Class("^a-zA-Z_0-9"),
        Some('s') => Escape::Class(r"\x20\t\n\x0B\f\r"),
        Some('S') => Escape::Class(r"^\x20\t\n\x0B\f\r"),
        Some('n') => Escape::Literal('\n'),
        Some('r') => Escape::Literal('\r'),
        Some('t') => Escape::Literal('\t'),
        Some('f') => Escape::Literal('\u{c}'),
        Some('A') => Escape::Start,
        Some('z') => Escape::End,
        Some(c) if !c.is_ascii_alphanumeric() => Escape::Literal(c),
        Some(_) => return Err(PatternError::at(index, "Unsupported escape")),
        None => return Err(PatternError::at(index, "Incomplete escape")),
    })
}

fn literal(body: &mut String, c: char, flags: Flags) {
    if flags.ignore_case && c.is_ascii_alphabetic() {
        let _ = write!(
            body,
            "[{}{}]",
            c.to_ascii_lowercase(),
            c.to_ascii_uppercase()
        );
    } else {
        let _ = write!(body, r"\x{{{:x}}}", u32::from(c));
    }
}

fn class(
    cursor: &mut Cursor<'_>,
    open_at: usize,
    flags: Flags,
    body: &mut String,
) -> Result<(), PatternError> {
    body.push('[');
    if cursor.accept('^') {
        body.push('^');
    }
    let mut empty = true;
    loop {
        let index = cursor.index;
        match cursor.peek() {
            None => return Err(PatternError::at(open_at, "Unclosed character class")),
            Some(']') if !empty => {
                cursor.next();
                body.push(']');
                return Ok(());
            }
            Some('[') => {
                return Err(PatternError::at(
                    index,
                    "Nested character classes are not supported",
                ));
            }
            Some('&') if cursor.starts_with("&&") => {
                return Err(PatternError::at(
                    index,
                    "Character class intersection is not supported",
                ));
            }
            Some(_) => {}
        }
        empty = false;
        let Some(low) = class_character(cursor, body)? else {
            continue;
        };
        let mut rest = cursor.chars.clone();
        let is_range =
            rest.next() == Some('-') && !matches!(rest.next(), None | Some('[') | Some(']'));
        let high = if is_range {
            cursor.next();
            let end_at = cursor.index;
            let mut discarded = String::new();
            class_character(cursor, &mut discarded)?
                .filter(|high| *high >= low)
                .ok_or(PatternError::at(end_at, "Invalid character range"))?
        } else {
            low
        };
        range(body, low, high);
        if flags.ignore_case {
            // Fold before negation, over the ASCII letters only.
            for (from, to) in [('a', 'A'), ('A', 'a')] {
                let first = low.max(from);
                let last = high.min(char::from(from as u8 + 25));
                if first <= last {
                    let other = |c: char| char::from(c as u8 - from as u8 + to as u8);
                    range(body, other(first), other(last));
                }
            }
        }
    }
}

/// Read one member. A predefined class is copied and has no single character.
fn class_character(
    cursor: &mut Cursor<'_>,
    body: &mut String,
) -> Result<Option<char>, PatternError> {
    let index = cursor.index;
    match cursor.next() {
        Some('\\') => match escape(cursor, index)? {
            Escape::Literal(c) => Ok(Some(c)),
            Escape::Class(items) => {
                let _ = write!(body, "[{items}]");
                Ok(None)
            }
            Escape::Start | Escape::End => Err(PatternError::at(index, "Unsupported escape")),
        },
        Some(c) => Ok(Some(c)),
        None => Err(PatternError::at(index, "Unclosed character class")),
    }
}

fn range(body: &mut String, low: char, high: char) {
    let _ = write!(body, r"\x{{{:x}}}", u32::from(low));
    if low != high {
        let _ = write!(body, r"-\x{{{:x}}}", u32::from(high));
    }
}
