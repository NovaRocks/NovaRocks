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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::{JsonRegexCompileError as Error, Stored, append, class};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_type_contract::CompileCheckpoints;

#[derive(Clone, Copy)]
pub(super) enum Anchor {
    Start,
    End,
    AbsoluteStart,
    AbsoluteEnd,
    FinalLineEnd,
    SearchStart,
    WordBoundary(bool),
}

#[derive(Clone, Copy)]
pub(super) struct Repeat {
    pub lower: u32,
    pub upper: Option<u32>,
    pub greedy: bool,
}

#[derive(Clone, Copy)]
pub(super) enum Reference {
    Group(usize),
    OutsideCaptureLevel,
}

#[derive(Clone, Copy)]
pub(super) enum Node {
    Empty,
    Rune(char),
    Text {
        start: usize,
        end: usize,
    },
    Dot,
    Ascii {
        set: class::AsciiSet,
        negated: bool,
    },
    Class {
        start: usize,
        end: usize,
        bracketed: bool,
    },
    Anchor(Anchor),
    Pair {
        left: usize,
        right: usize,
    },
    Alternate {
        preferred: usize,
        other: usize,
    },
    Capture {
        child: usize,
        group: usize,
    },
    Repeat {
        child: usize,
        repeat: Repeat,
    },
    Reference(Reference),
}

pub(super) struct Parsed {
    pub nodes: Stored<Node>,
    pub text: Stored<char>,
    pub classes: Stored<class::Step>,
    pub groups: usize,
    pub root: usize,
}

#[derive(Clone, Copy, Default)]
struct Frame {
    group: Option<usize>,
    atom: Option<usize>,
    text: Option<(usize, usize)>,
    concat: Option<usize>,
    alternate: Option<usize>,
}

pub(super) struct Parser<'a, 'w, 'c> {
    pub rest: &'a str,
    extended: bool,
    pub work: &'w mut CompileCheckpoints<'c>,
    pub data: Parsed,
    names: Stored<Option<&'a str>>,
    frames: Stored<Frame>,
    frame: Frame,
    largest_reference: usize,
}

pub(super) fn parse(
    pattern: &str,
    extended: bool,
    allocator: &HostAggregateAllocator,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Parsed, Error> {
    validate_xquery(pattern, work)?;
    Parser {
        rest: pattern,
        extended,
        work,
        data: Parsed {
            nodes: Stored::new_in(allocator.clone()),
            text: Stored::new_in(allocator.clone()),
            classes: Stored::new_in(allocator.clone()),
            groups: 0,
            root: 0,
        },
        names: Stored::new_in(allocator.clone()),
        frames: Stored::new_in(allocator.clone()),
        frame: Frame::default(),
        largest_reference: 0,
    }
    .run()
}

// Trino 484 applies this lexical rejection before asking its Java-dialect
// parser to inspect any constructs. In particular it also sees raw comments
// and character classes, except for immediately escaped tokens.
fn validate_xquery(mut rest: &str, work: &mut CompileCheckpoints<'_>) -> Result<(), Error> {
    while let Some(ch) = take(&mut rest, work)? {
        if ch == '\\' {
            match take(&mut rest, work)? {
                Some('x') if !rest.starts_with('{') => {
                    return Err(Error::Invalid(
                        "use a braced hexadecimal regular expression escape",
                    ));
                }
                Some('u') => {
                    return Err(Error::Invalid(
                        "use a braced hexadecimal regular expression escape",
                    ));
                }
                _ => {}
            }
            continue;
        }
        if ch == '[' && rest.starts_with("[:") {
            return Err(Error::Invalid(
                "POSIX regular expression bracket classes are not accepted",
            ));
        }
        if ch == '('
            && let Some(option) = rest.strip_prefix('?').and_then(|rest| rest.chars().next())
            && matches!(
                option,
                '<' | '>' | '(' | 'P' | '=' | '!' | '-' | 'i' | 'm' | 's' | 'x'
            )
        {
            return Err(Error::Invalid(
                "regular expression group modifier is not accepted",
            ));
        }
        if matches!(ch, '*' | '+' | '?' | '}') && rest.starts_with('+') {
            return Err(Error::Invalid(
                "possessive regular expression repeats are not accepted",
            ));
        }
    }
    Ok(())
}

fn take(rest: &mut &str, work: &mut CompileCheckpoints<'_>) -> Result<Option<char>, Error> {
    let Some(ch) = rest.chars().next() else {
        return Ok(None);
    };
    work.step()?;
    *rest = &rest[ch.len_utf8()..];
    Ok(Some(ch))
}

impl<'a> Parser<'a, '_, '_> {
    fn run(mut self) -> Result<Parsed, Error> {
        while let Some(ch) = self.significant()? {
            match ch {
                '(' => self.group()?,
                ')' => self.close_group()?,
                '|' => {
                    let branch = self.branch()?;
                    self.frame.alternate = Some(branch);
                }
                '*' => self.repeat(0, None)?,
                '+' => self.repeat(1, None)?,
                '?' => self.repeat(0, Some(1))?,
                '{' => match self.interval()? {
                    Some((lower, upper)) => self.repeat(lower, upper)?,
                    None => self.leaf(Node::Rune(ch))?,
                },
                '.' => self.leaf(Node::Dot)?,
                '^' => self.leaf(Node::Anchor(Anchor::Start))?,
                '$' => self.leaf(Node::Anchor(Anchor::End))?,
                '[' => {
                    let start = self.data.classes.len();
                    class::parse(&mut self)?;
                    let end = self.data.classes.len();
                    self.leaf(Node::Class {
                        start,
                        end,
                        bracketed: true,
                    })?;
                }
                '\\' => self.escape()?,
                _ => self.leaf(Node::Rune(ch))?,
            }
        }
        if !self.frames.is_empty() {
            return Err(Error::Invalid("unclosed regular expression group"));
        }
        if self.largest_reference > self.names.len() {
            return Err(Error::Invalid("invalid regular expression backreference"));
        }
        self.data.groups = self.names.len();
        self.data.root = self.branch()?;
        Ok(self.data)
    }

    pub(super) fn next(&mut self) -> Result<Option<char>, Error> {
        take(&mut self.rest, self.work)
    }

    pub(super) fn peek(&self) -> Option<char> {
        self.rest.chars().next()
    }

    pub(super) fn eat(&mut self, expected: char) -> Result<bool, Error> {
        if self.peek() == Some(expected) {
            self.next()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(super) fn until(&mut self, end: char, error: &'static str) -> Result<&'a str, Error> {
        let start = self.rest;
        while let Some(ch) = self.next()? {
            if ch == end {
                let count = start.len() - self.rest.len() - ch.len_utf8();
                return Ok(&start[..count]);
            }
        }
        Err(Error::Invalid(error))
    }

    fn significant(&mut self) -> Result<Option<char>, Error> {
        while let Some(ch) = self.next()? {
            match ch {
                ' ' | '\t' | '\n' | '\r' | '\u{c}' if self.extended => {}
                '#' if self.extended => {
                    while let Some(ch) = self.next()? {
                        if ch == '\n' {
                            break;
                        }
                    }
                }
                _ => return Ok(Some(ch)),
            }
        }
        Ok(None)
    }

    fn emit(&mut self, node: Node) -> Result<usize, Error> {
        append(&mut self.data.nodes, node, self.work)
    }

    fn leaf(&mut self, node: Node) -> Result<(), Error> {
        self.finish_atom()?;
        self.frame.atom = Some(self.emit(node)?);
        Ok(())
    }

    fn join(&mut self, right: usize) -> Result<(), Error> {
        self.frame.concat = Some(match self.frame.concat {
            Some(left) => self.emit(Node::Pair { left, right })?,
            None => right,
        });
        Ok(())
    }

    fn flush_text(&mut self) -> Result<(), Error> {
        if let Some((start, end)) = self.frame.text.take() {
            let node = self.emit(Node::Text { start, end })?;
            self.join(node)?;
        }
        Ok(())
    }

    fn finish_atom(&mut self) -> Result<(), Error> {
        if let Some(node) = self.frame.atom.take() {
            match self.data.nodes[node] {
                Node::Rune(ch) => {
                    let end = append(&mut self.data.text, ch, self.work)? + 1;
                    let start = self.frame.text.map_or(end - 1, |(start, _)| start);
                    self.frame.text = Some((start, end));
                }
                _ => {
                    self.flush_text()?;
                    self.join(node)?;
                }
            }
        }
        Ok(())
    }

    fn branch(&mut self) -> Result<usize, Error> {
        self.finish_atom()?;
        self.flush_text()?;
        let right = match self.frame.concat.take() {
            Some(right) => right,
            None => self.emit(Node::Empty)?,
        };
        match self.frame.alternate.take() {
            Some(preferred) => self.emit(Node::Alternate {
                preferred,
                other: right,
            }),
            None => Ok(right),
        }
    }

    fn group(&mut self) -> Result<(), Error> {
        let (capture, name) = if self.eat('?')? {
            match self.next()? {
                Some(':') => (false, None),
                Some('#') => return self.comment_group(),
                Some('\'') => {
                    let name = self.until('\'', "unclosed regular expression group name")?;
                    self.check_name(name)?;
                    if self.lookup_name(name)?.is_some() {
                        return Err(Error::Invalid("duplicate regular expression capture name"));
                    }
                    (true, Some(name))
                }
                _ => return Err(Error::Invalid("invalid regular expression group modifier")),
            }
        } else {
            (true, None)
        };
        let group = if capture {
            Some(append(&mut self.names, name, self.work)?)
        } else {
            None
        };
        self.finish_atom()?;
        self.flush_text()?;
        append(&mut self.frames, self.frame, self.work)?;
        self.frame = Frame {
            group,
            ..Frame::default()
        };
        Ok(())
    }

    fn close_group(&mut self) -> Result<(), Error> {
        let parent = self
            .frames
            .pop()
            .ok_or(Error::Invalid("unmatched regular expression group end"))?;
        let child = self.branch()?;
        let node = match self.frame.group {
            Some(group) => self.emit(Node::Capture { child, group })?,
            None => child,
        };
        self.frame = parent;
        self.frame.atom = Some(node);
        Ok(())
    }

    fn check_name(&mut self, name: &str) -> Result<(), Error> {
        let mut chars = name.chars();
        if !chars.next().is_some_and(|first| {
            first == '_' || super::unicode::word(first) && !first.is_ascii_digit()
        }) {
            return Err(Error::Invalid("invalid regular expression group name"));
        }
        for ch in chars {
            self.work.step()?;
            if !super::unicode::word(ch) {
                return Err(Error::Invalid("invalid regular expression group name"));
            }
        }
        Ok(())
    }

    fn comment_group(&mut self) -> Result<(), Error> {
        while let Some(ch) = self.next()? {
            match ch {
                ')' => return Ok(()),
                '\\' => {
                    self.next()?;
                }
                _ => {}
            }
        }
        Err(Error::Invalid("unclosed regular expression group comment"))
    }

    fn repeat(&mut self, lower: u32, upper: Option<u32>) -> Result<(), Error> {
        let child = self
            .frame
            .atom
            .ok_or(Error::Invalid("missing regular expression repeat target"))?;
        // The reference accepts an empty group and open or variable repetition
        // ranges. An exact count above one on the bare empty group is rejected
        // by its static program installer.
        if lower > 1 && upper == Some(lower) && matches!(self.data.nodes[child], Node::Empty) {
            return Err(Error::Invalid(
                "exact repetition of an empty regular expression group",
            ));
        }
        // Java-dialect reluctant quantifiers consume the immediate question mark.
        let greedy = !self.eat('?')?;
        let repeat = Repeat {
            lower,
            upper,
            greedy,
        };
        self.frame.atom = Some(self.emit(Node::Repeat { child, repeat })?);
        Ok(())
    }

    fn interval(&mut self) -> Result<Option<(u32, Option<u32>)>, Error> {
        let start = self.rest;
        let lower = self.decimal()?;
        let comma = self.eat(',')?;
        let upper = if comma { self.decimal()? } else { lower };
        if !self.eat('}')? || lower.is_none() {
            self.rest = start;
            return Ok(None);
        }
        let lower = lower.unwrap_or(0);
        // Airlift Joni Config.MAX_REPEAT_NUM; this is its dialect boundary.
        if lower > 100_000 || upper.is_some_and(|upper| upper > 100_000) {
            return Err(Error::Invalid(
                "regular expression repeat range is too large",
            ));
        }
        if upper.is_some_and(|upper| lower > upper) {
            return Err(Error::Invalid("reversed regular expression repeat range"));
        }
        Ok(Some((lower, upper)))
    }

    fn decimal(&mut self) -> Result<Option<u32>, Error> {
        let mut result: Option<u32> = None;
        while let Some(digit) = self.peek().and_then(super::unicode::decimal) {
            self.next()?;
            result = Some(result.unwrap_or(0).saturating_mul(10).saturating_add(digit));
        }
        Ok(result)
    }

    fn escape(&mut self) -> Result<(), Error> {
        let ch = self
            .next()?
            .ok_or(Error::Invalid("incomplete regular expression escape"))?;
        let anchor = match ch {
            'A' => Some(Anchor::AbsoluteStart),
            'z' => Some(Anchor::AbsoluteEnd),
            'Z' => Some(Anchor::FinalLineEnd),
            'G' => Some(Anchor::SearchStart),
            'b' | 'B' => Some(Anchor::WordBoundary(ch == 'B')),
            _ => None,
        };
        if let Some(anchor) = anchor {
            return self.leaf(Node::Anchor(anchor));
        }
        match ch {
            'Q' => return self.quoted(),
            'k' if matches!(self.peek(), Some('<' | '\'')) => {
                let reference = self.named_reference()?;
                return self.leaf(Node::Reference(reference));
            }
            '1'..='9' => {
                let tail = self.rest;
                let mut digits = tail;
                let mut number = ch.to_digit(10).unwrap();
                while let Some(digit) = digits.chars().next().and_then(super::unicode::decimal) {
                    take(&mut digits, self.work)?;
                    number = number.saturating_mul(10).saturating_add(digit);
                }
                if number <= 1_000 && (number <= 9 || number as usize <= self.names.len()) {
                    self.rest = digits;
                    self.largest_reference = self.largest_reference.max(number as usize);
                    return self.leaf(Node::Reference(Reference::Group(number as usize - 1)));
                }
                if ch > '7' {
                    return self.leaf(Node::Rune(ch));
                }
            }
            _ => {}
        }
        let term = match class::escape(self, ch)? {
            class::Atom::Rune(code) => {
                if let Some(ch) = char::from_u32(code) {
                    return self.leaf(Node::Rune(ch));
                }
                class::Step::RuneRange {
                    first: code,
                    last: code,
                }
            }
            class::Atom::Set(class::Step::Ascii { set, negated }) => {
                return self.leaf(Node::Ascii { set, negated });
            }
            class::Atom::Set(term) => term,
        };
        let start = append(&mut self.data.classes, term, self.work)?;
        self.leaf(Node::Class {
            start,
            end: start + 1,
            bracketed: false,
        })
    }

    fn lookup_name(&mut self, name: &str) -> Result<Option<usize>, Error> {
        for (group, existing) in self.names.iter().copied().enumerate() {
            self.work.step()?;
            if let Some(existing) = existing
                && equal_name(existing, name, self.work)?
            {
                return Ok(Some(group));
            }
        }
        Ok(None)
    }

    fn named_reference(&mut self) -> Result<Reference, Error> {
        let close = if self.eat('<')? {
            '>'
        } else {
            self.next()?;
            '\''
        };
        let input = self.until(close, "unclosed regular expression backreference name")?;
        let mut target_end = input.len();
        for (pos, ch) in input.char_indices() {
            self.work.step()?;
            if pos != 0 && matches!(ch, '+' | '-') {
                target_end = pos;
                break;
            }
        }
        let (target, level) = input.split_at(target_end);
        let other_level = if level.is_empty() {
            false
        } else {
            reference_number(&level[1..], self.work)?
                .ok_or(Error::Invalid("invalid regular expression capture level"))?
                != 0
        };
        let negative = target.starts_with('-');
        let digits = target.strip_prefix(['-', '+']).unwrap_or(target);
        let group = if let Some(number) = reference_number(digits, self.work)? {
            if number == 0 {
                return Err(Error::Invalid("invalid regular expression backreference"));
            }
            if negative {
                self.names.len().checked_sub(number)
            } else {
                number.checked_sub(1)
            }
            .ok_or(Error::Invalid("invalid regular expression backreference"))?
        } else {
            self.check_name(target)?;
            self.lookup_name(target)?.ok_or(Error::Invalid(
                "unknown regular expression backreference name",
            ))?
        };
        self.largest_reference = self.largest_reference.max(group + 1);
        Ok(if other_level {
            Reference::OutsideCaptureLevel
        } else {
            Reference::Group(group)
        })
    }

    fn quoted(&mut self) -> Result<(), Error> {
        let mut emitted = false;
        while let Some(ch) = self.next()? {
            if ch == '\\' && self.eat('E')? {
                break;
            }
            self.leaf(Node::Rune(ch))?;
            emitted = true;
        }
        if !emitted {
            // A quoted empty string remains a literal target for quantifiers.
            let at = self.data.text.len();
            self.leaf(Node::Text { start: at, end: at })?;
        }
        Ok(())
    }
}

fn equal_name(left: &str, right: &str, work: &mut CompileCheckpoints<'_>) -> Result<bool, Error> {
    if left.len() != right.len() {
        return Ok(false);
    }
    for (a, b) in left.bytes().zip(right.bytes()) {
        work.step()?;
        if a != b {
            return Ok(false);
        }
    }
    Ok(true)
}

fn reference_number(
    input: &str,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<usize>, Error> {
    if input.is_empty() {
        return Ok(None);
    }
    let mut result = 0_usize;
    for digit in input.bytes() {
        work.step()?;
        if !digit.is_ascii_digit() {
            return Ok(None);
        }
        result = result
            .checked_mul(10)
            .and_then(|result| result.checked_add(usize::from(digit - b'0')))
            .ok_or(Error::Invalid(
                "regular expression capture number is too large",
            ))?;
    }
    Ok(Some(result))
}
