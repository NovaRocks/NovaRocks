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

//! Parse the expanded Joni grammar into indexed instructions. The parser has
//! an admitted explicit group stack and never recurses on supplied syntax.

mod class;
mod literal;
#[cfg(test)]
mod tests;

use super::{Cursor, ParseFailure, ParseResult, PatternRejection};
use allocator_api2::vec::Vec as HostVec;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::joni_unicode::Property;
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::{KernelFailure, MAX_UNOBSERVED_KERNEL_WORK, RegexpPhase};

use super::super::program::joni::{
    JoniAnchor, JoniAssertion, JoniInstruction, JoniProgram, LookbehindBranch, case_fold,
    digit_char, property_id, word_char,
};
use super::super::push_observed;

use JoniInstruction as I;

// Syntax.Java limits compiled intervals and decimal backrefs in Joni Config.
const MAX_REPEAT: u32 = 100_000;
const MAX_BACKREF: usize = 1_000;
// Braced hex values are confined to nonnegative Java ints.
const RAW_CLASS_BYTE: u32 = 0x8000_0000;

pub(in crate::regexp::f10) fn compile(
    pattern: &str,
    pattern_width: Option<usize>,
    allocator: &HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Result<JoniProgram, PatternRejection>, KernelFailure> {
    let mut parser = Parser {
        input: Cursor::new(pattern, pattern_width, work)?,
        program: JoniProgram {
            root: 0,
            instructions: HostVec::new_in(allocator.clone()),
            capture_count: 1,
            classes: HostVec::new_in(allocator.clone()),
            folded_literals: HostVec::new_in(allocator.clone()),
            lookbehind: HostVec::new_in(allocator.clone()),
        },
        widths: HostVec::new_in(allocator.clone()),
        groups: HostVec::new_in(allocator.clone()),
        literals: HostVec::new_in(allocator.clone()),
        names: HostVec::new_in(allocator.clone()),
        last_backref: 0,
        branches: HostVec::new_in(allocator.clone()),
        frame: Frame::default(),
        work,
    };
    let result = match parser.run() {
        Ok(root) => Ok(Ok(root)),
        Err(ParseFailure::Data(reason)) => Ok(Err(PatternRejection::Data(reason))),
        Err(ParseFailure::Kernel(cause)) => Err(cause),
    };
    let result = result
        .and_then(|root| parser.work.flush().map(|()| root))
        .inspect_err(|_| {
            parser
                .work
                .regexp_stopped(RegexpPhase::Compile, parser.program.instructions.len())
        })?;
    Ok(result.map(|root| {
        parser.program.root = root;
        parser.program
    }))
}

#[derive(Clone, Copy, Default)]
struct Mode {
    ignore_case: bool,
    multiline: bool,
    dotall: bool,
    extended: bool,
}

#[derive(Clone, Copy)]
enum SimpleRepeat {
    Optional,
    Star,
    Plus,
    LazyOptional,
    LazyStar,
    LazyPlus,
}

impl SimpleRepeat {
    fn classify(min: u32, max: Option<u32>, greedy: bool) -> Option<Self> {
        match (min, max, greedy) {
            (0, Some(1), true) => Some(Self::Optional),
            (0, None, true) => Some(Self::Star),
            (1, None, true) => Some(Self::Plus),
            (0, Some(1), false) => Some(Self::LazyOptional),
            (0, None, false) => Some(Self::LazyStar),
            (1, None, false) => Some(Self::LazyPlus),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Default)]
enum Group {
    #[default]
    Plain,
    ScopedOptions,
    // An unscoped (?i) encloses the rest of the expression, including alternatives.
    RemainingOptions,
    Capture(usize),
    Atomic,
    Ahead {
        positive: bool,
    },
    Behind {
        positive: bool,
    },
}

#[derive(Clone, Copy, Default)]
struct Frame {
    group: Group,
    mode: Mode,
    atom: Option<usize>,
    end_literal_run: bool,
    concat: Option<usize>,
    alternatives: Option<usize>,
}

#[derive(Clone, Copy)]
struct Width {
    fixed: Option<usize>,
    negative: bool,
}

impl Width {
    const ZERO: Self = Self {
        fixed: Some(0),
        negative: true,
    };
    const ONE: Self = Self {
        fixed: Some(1),
        negative: true,
    };
    const VARIABLE: Self = Self {
        fixed: None,
        negative: false,
    };
}

struct Parser<'p, 'w, 'c> {
    input: Cursor<'p>,
    program: JoniProgram,
    widths: HostVec<Width, HostAggregateAllocator>,
    groups: HostVec<Frame, HostAggregateAllocator>,
    literals: HostVec<literal::Pending, HostAggregateAllocator>,
    last_backref: usize,
    names: HostVec<(&'p str, usize), HostAggregateAllocator>,
    branches: HostVec<usize, HostAggregateAllocator>,
    frame: Frame,
    work: &'w mut EvaluationCheckpoints<'c>,
}

impl<'p> Parser<'p, '_, '_> {
    fn run(&mut self) -> ParseResult<usize> {
        while let Some(ch) = self.next()? {
            match ch {
                '#' if self.frame.mode.extended => self.line_comment()?,
                ch if self.frame.mode.extended && ch.is_ascii_whitespace() => (),
                '(' => self.group()?,
                ')' => self.close_group()?,
                '|' => self.branch()?,
                '*' => self.repeat(0, None)?,
                '+' => self.repeat(1, None)?,
                '?' => self.repeat(0, Some(1))?,
                '{' => match self.interval()? {
                    Some((min, max)) => self.repeat(min, max)?,
                    None => self.literal(u32::from('{'))?,
                },
                '[' => {
                    self.flush_atom()?;
                    self.flush_folded()?;
                    let node = self.class()?;
                    self.attach(node)?;
                }
                '.' => self.atom(
                    I::Dot {
                        all: self.frame.mode.dotall,
                    },
                    Width::ONE,
                )?,
                '^' => self.anchor(if self.frame.mode.multiline {
                    JoniAnchor::StartLine
                } else {
                    JoniAnchor::StartText
                })?,
                '$' => self.anchor(if self.frame.mode.multiline {
                    JoniAnchor::EndLine
                } else {
                    JoniAnchor::EndTextOrFinalLf
                })?,
                '\\' => self.escape()?,
                other => self.literal(u32::from(other))?,
            }
        }
        self.close_options()?;
        if !self.groups.is_empty() {
            return Err(data("end pattern with unmatched parenthesis"));
        }
        if self.last_backref >= self.program.capture_count {
            return Err(data("invalid backref number/name"));
        }
        self.finish_frame()
    }

    fn next(&mut self) -> ParseResult<Option<char>> {
        Ok(self.input.next(self.work)?)
    }

    fn eat(&mut self, ch: char) -> ParseResult<bool> {
        Ok(self.input.eat(ch, self.work)?)
    }

    fn required(&mut self, message: &'static str) -> ParseResult<char> {
        self.next()?.ok_or_else(|| data(message))
    }

    fn line_comment(&mut self) -> ParseResult<()> {
        while self.next()?.is_some_and(|ch| ch != '\n') {}
        Ok(())
    }

    fn emit(&mut self, instruction: I, width: Width) -> ParseResult<usize> {
        let index = self.program.instructions.len();
        push_observed(&mut self.program.instructions, instruction, self.work)?;
        push_observed(&mut self.widths, width, self.work)?;
        let reached = index + 1;
        if reached == MAX_UNOBSERVED_KERNEL_WORK as usize {
            self.work.regexp_progress(RegexpPhase::Compile, reached)?;
        }
        Ok(index)
    }

    fn atom(&mut self, instruction: I, width: Width) -> ParseResult<()> {
        let node = self.emit(instruction, width)?;
        self.attach(node)
    }

    fn attach(&mut self, node: usize) -> ParseResult<()> {
        self.flush_atom()?;
        self.frame.atom = Some(node);
        Ok(())
    }

    fn literal(&mut self, value: u32) -> ParseResult<()> {
        // A quote closes a run without consuming its last atom. A following
        // quantifier still needs that atom, including across ignored comments.
        if std::mem::take(&mut self.frame.end_literal_run) {
            self.flush_atom()?;
            self.flush_folded()?;
        }
        let instruction = match char::from_u32(value) {
            Some(ch) => I::Literal {
                ch,
                ignore_case: self.frame.mode.ignore_case,
            },
            None if value & RAW_CLASS_BYTE != 0 => I::RawByte(value as u8),
            None => I::Never,
        };
        self.atom(instruction, Width::ONE)
    }

    fn anchor(&mut self, anchor: JoniAnchor) -> ParseResult<()> {
        self.atom(I::Anchor(anchor), Width::ZERO)
    }

    fn flush_atom(&mut self) -> ParseResult<()> {
        let Some(node) = self.frame.atom.take() else {
            return Ok(());
        };
        if let I::Literal {
            ch,
            ignore_case: true,
        } = self.program.instructions[node]
        {
            self.queue_literal(node, ch)?;
        } else {
            self.flush_folded()?;
            self.append_sequence(node)?;
        }
        Ok(())
    }

    fn append_sequence(&mut self, right: usize) -> ParseResult<()> {
        let node = match self.frame.concat {
            Some(left) => {
                let a = self.widths[left];
                let b = self.widths[right];
                self.emit(
                    I::Sequence { left, right },
                    Width {
                        fixed: a.fixed.zip(b.fixed).and_then(|(a, b)| a.checked_add(b)),
                        negative: a.negative && b.negative,
                    },
                )?
            }
            None => right,
        };
        self.frame.concat = Some(node);
        Ok(())
    }

    fn alternative(&mut self, first: usize, second: usize) -> ParseResult<usize> {
        let a = self.widths[first];
        let b = self.widths[second];
        self.emit(
            I::Alternative { first, second },
            Width {
                fixed: (a.fixed == b.fixed).then_some(a.fixed).flatten(),
                negative: a.negative && b.negative,
            },
        )
    }

    fn branch(&mut self) -> ParseResult<()> {
        self.flush_atom()?;
        self.flush_folded()?;
        let second = match self.frame.concat.take() {
            Some(node) => node,
            None => self.emit(I::Empty, Width::ZERO)?,
        };
        self.frame.alternatives = Some(match self.frame.alternatives {
            Some(first) => self.alternative(first, second)?,
            None => second,
        });
        Ok(())
    }

    fn finish_frame(&mut self) -> ParseResult<usize> {
        self.branch()?;
        Ok(self
            .frame
            .alternatives
            .expect("branch produces a program node"))
    }

    fn group(&mut self) -> ParseResult<()> {
        let mut mode = self.frame.mode;
        let group = if !self.eat('?')? {
            Group::Capture(self.allocate_capture(None)?)
        } else {
            match self.required("end pattern in group")? {
                ':' => Group::Plain,
                '>' => Group::Atomic,
                '=' => Group::Ahead { positive: true },
                '!' => Group::Ahead { positive: false },
                '#' => loop {
                    match self.required("end pattern in group")? {
                        ')' => return Ok(()),
                        '\\' => {
                            self.required("end pattern in group")?;
                        }
                        _ => (),
                    }
                },
                '<' => match self.input.peek() {
                    Some('=') => {
                        self.next()?;
                        Group::Behind { positive: true }
                    }
                    Some('!') => {
                        self.next()?;
                        Group::Behind { positive: false }
                    }
                    _ => {
                        let name = self.group_name('>')?;
                        Group::Capture(self.allocate_capture(Some(name))?)
                    }
                },
                '\'' => {
                    let name = self.group_name('\'')?;
                    Group::Capture(self.allocate_capture(Some(name))?)
                }
                flag @ ('i' | 'm' | 's' | 'x' | '-') => {
                    if self.flags(&mut mode, flag)? {
                        Group::RemainingOptions
                    } else {
                        Group::ScopedOptions
                    }
                }
                _ => return Err(data("undefined group option")),
            }
        };
        self.flush_atom()?;
        self.flush_folded()?;
        push_observed(&mut self.groups, self.frame, self.work)?;
        self.frame = Frame {
            mode,
            group,
            ..Frame::default()
        };
        Ok(())
    }

    /// Return true for an inline flag change, false for a scoped flag group.
    fn flags(&mut self, mode: &mut Mode, mut flag: char) -> ParseResult<bool> {
        let mut enabled = true;
        loop {
            match flag {
                'i' => mode.ignore_case = enabled,
                'm' => mode.multiline = enabled,
                's' => mode.dotall = enabled,
                'x' => mode.extended = enabled,
                '-' => enabled = false,
                ')' => return Ok(true),
                ':' => return Ok(false),
                _ => return Err(data("undefined group option")),
            }
            flag = self.required("end pattern in group")?;
        }
    }

    fn group_name(&mut self, close: char) -> ParseResult<&'p str> {
        let start = self.input;
        while let Some(ch) = self.input.peek() {
            if ch == ')' {
                return Err(data("invalid group name"));
            }
            if ch == close {
                let name = start.before(self.input);
                self.next()?;
                if name.is_empty() {
                    return Err(data("empty group name"));
                }
                return Ok(name);
            }
            self.next()?;
        }
        Err(data("invalid group name"))
    }

    fn allocate_capture(&mut self, name: Option<&'p str>) -> ParseResult<usize> {
        let group = self.program.capture_count;
        self.program.capture_count = group
            .checked_add(1)
            .ok_or(KernelFailure::ResourceExhausted)?;
        if let Some(name) = name {
            if !name
                .chars()
                .next()
                .is_some_and(|ch| word_char(ch) && !digit_char(ch))
                || self.find_group(name)?.is_some()
            {
                return Err(data("invalid or duplicate regexp group name"));
            }
            push_observed(&mut self.names, (name, group), self.work)?;
        }
        Ok(group)
    }

    fn find_group(&mut self, name: &str) -> ParseResult<Option<usize>> {
        for &(known, group) in &self.names {
            self.work.step()?;
            if known.len() != name.len() {
                continue;
            }
            let mut equal = true;
            for (a, b) in known.bytes().zip(name.bytes()) {
                self.work.step()?;
                if a != b {
                    equal = false;
                    break;
                }
            }
            if equal {
                return Ok(Some(group));
            }
        }
        Ok(None)
    }

    fn close_options(&mut self) -> ParseResult<()> {
        while matches!(self.frame.group, Group::RemainingOptions) {
            self.finish_group()?;
        }
        Ok(())
    }

    fn close_group(&mut self) -> ParseResult<()> {
        self.close_options()?;
        self.finish_group()
    }

    fn finish_group(&mut self) -> ParseResult<()> {
        let Some(parent) = self.groups.pop() else {
            return Err(data("unmatched close parenthesis"));
        };
        let body = self.finish_frame()?;
        let group = self.frame.group;
        self.frame = parent;
        let width = self.widths[body];
        let node = match group {
            Group::Plain => body,
            // Option groups are not legal inside lookbehind, even at a fixed width.
            Group::ScopedOptions | Group::RemainingOptions => {
                // Keep the option boundary even if the body is an
                // alternative that would otherwise be split by behind().
                let empty = self.emit(I::Empty, Width::ZERO)?;
                self.emit(
                    I::Sequence {
                        left: body,
                        right: empty,
                    },
                    Width::VARIABLE,
                )?
            }
            Group::Capture(group) => self.emit(
                I::Capture { group, body },
                Width {
                    fixed: width.fixed,
                    negative: false,
                },
            )?,
            Group::Atomic => self.emit(I::Atomic { body }, Width::VARIABLE)?,
            Group::Ahead { positive } => self.emit(
                I::Look {
                    body,
                    assertion: JoniAssertion::Ahead { positive },
                },
                Width::VARIABLE,
            )?,
            Group::Behind { positive } => self.behind(body, positive)?,
        };
        self.attach(node)
    }

    fn behind(&mut self, body: usize, positive: bool) -> ParseResult<usize> {
        let start = self.program.lookbehind.len();
        self.branches.clear();
        let mut negative = true;
        push_observed(&mut self.branches, body, self.work)?;
        while let Some(node) = self.branches.pop() {
            self.work.step()?;
            if let I::Alternative { first, second } = self.program.instructions[node] {
                push_observed(&mut self.branches, second, self.work)?;
                push_observed(&mut self.branches, first, self.work)?;
                continue;
            }
            let width = self.widths[node];
            negative &= width.negative;
            let characters = width
                .fixed
                .filter(|_| positive || width.negative)
                .ok_or_else(|| data("invalid pattern in look-behind"))?;
            push_observed(
                &mut self.program.lookbehind,
                LookbehindBranch {
                    instruction: node,
                    characters,
                },
                self.work,
            )?;
        }
        self.emit(
            I::Look {
                body,
                assertion: JoniAssertion::Behind {
                    positive,
                    start,
                    end: self.program.lookbehind.len(),
                },
            },
            Width {
                fixed: Some(0),
                negative,
            },
        )
    }

    fn repeat(&mut self, min: u32, max: Option<u32>) -> ParseResult<()> {
        let mut body = self
            .frame
            .atom
            .take()
            .ok_or_else(|| data("target of repeat operator is not specified"))?;
        let greedy = !self.eat('?')?;
        let possessive = greedy && self.eat('+')?;
        // Joni elides a unit interval before splitting the literal run.
        if min == 1 && max == Some(1) {
            self.frame.atom = Some(self.finish_unit(body)?);
            return Ok(());
        }
        self.flush_folded()?;
        if let I::Literal {
            ch,
            ignore_case: true,
        } = self.program.instructions[body]
        {
            let start = self.program.folded_literals.len();
            for &value in case_fold(ch).codes() {
                push_observed(&mut self.program.folded_literals, value, self.work)?;
            }
            body = self.emit(
                I::FoldedLiteral {
                    start,
                    end: self.program.folded_literals.len(),
                },
                Width::ONE,
            )?;
        }
        let repeated = self.nested_repeat(body, min, max, greedy)?;
        let node = if possessive {
            self.emit(I::Atomic { body: repeated }, Width::VARIABLE)?
        } else {
            repeated
        };
        self.frame.atom = Some(node);
        Ok(())
    }

    // Joni simplifies nested quantifiers before choosing branches. In
    // particular a reluctant inner plus must not turn into a greedy run
    // when another plus encloses it. Capture/option/atomic boundaries
    // are instructions of their own and therefore prevent reduction.
    fn nested_repeat(
        &mut self,
        body: usize,
        min: u32,
        max: Option<u32>,
        greedy: bool,
    ) -> ParseResult<usize> {
        let I::Repeat {
            body: inner,
            min: lower,
            max: upper,
            greedy: eager,
        } = self.program.instructions[body]
        else {
            return self.emit_repeat(body, min, max, greedy);
        };
        let Some(child) = SimpleRepeat::classify(lower, upper, eager) else {
            return self.emit_repeat(body, min, max, greedy);
        };
        use SimpleRepeat::*;
        let Some(parent) = SimpleRepeat::classify(min, max, greedy) else {
            let max = if matches!(child, Star | Plus) && greedy && max.is_some_and(|n| n > 1) {
                Some(min.max(1))
            } else {
                max
            };
            return self.emit_repeat(body, min, max, greedy);
        };
        match (child, parent) {
            (Optional, Star | Plus) | (Plus, Optional | Star) => {
                self.emit_repeat(inner, 0, None, true)
            }
            (Optional, LazyOptional) => self.emit_repeat(inner, 0, Some(1), false),
            (Optional, LazyStar)
            | (LazyOptional, Star | Plus | LazyStar | LazyPlus)
            | (LazyPlus, LazyOptional | LazyStar) => self.emit_repeat(inner, 0, None, false),
            (Star, LazyOptional | LazyStar) | (Plus, LazyStar) => {
                let one_or_more = self.emit_repeat(inner, 1, None, true)?;
                self.emit_repeat(one_or_more, 0, Some(1), false)
            }
            (LazyPlus, Star) => self.emit_repeat(body, 0, Some(1), true),
            (Optional, LazyPlus) | (Plus, LazyOptional) | (LazyPlus, Optional) => {
                self.emit_repeat(body, min, max, greedy)
            }
            _ => Ok(body),
        }
    }

    fn emit_repeat(
        &mut self,
        body: usize,
        min: u32,
        max: Option<u32>,
        greedy: bool,
    ) -> ParseResult<usize> {
        let width = self.widths[body];
        let fixed = if max == Some(min) {
            width.fixed.and_then(|len| len.checked_mul(min as usize))
        } else {
            None
        };
        self.emit(
            I::Repeat {
                body,
                min,
                max,
                greedy,
            },
            Width {
                fixed,
                negative: width.negative,
            },
        )
    }

    fn interval(&mut self) -> ParseResult<Option<(u32, Option<u32>)>> {
        let saved = self.input;
        let Some(min) = self.unsigned_decimal()? else {
            return Ok(None);
        };
        if min > MAX_REPEAT {
            return Err(data("too big number for repeat range"));
        }
        let max = if self.eat(',')? {
            self.unsigned_decimal()?
        } else {
            Some(min)
        };
        if max.is_some_and(|max| max > MAX_REPEAT) {
            return Err(data("too big number for repeat range"));
        }
        if !self.eat('}')? {
            self.input = saved;
            return Ok(None);
        }
        if max.is_some_and(|max| max < min) {
            return Err(data("upper is smaller than lower in repeat range"));
        }
        Ok(Some((min, max)))
    }

    fn unsigned_decimal(&mut self) -> ParseResult<Option<u32>> {
        let mut result: Option<u32> = None;
        while let Some(digit) = self.input.peek().and_then(decimal_digit) {
            self.next()?;
            let number = result.unwrap_or(0).saturating_mul(10).saturating_add(digit);
            result = Some(number);
        }
        Ok(result)
    }

    fn escape(&mut self) -> ParseResult<()> {
        match self.required("end pattern at escape")? {
            'A' => self.anchor(JoniAnchor::StartText),
            'z' => self.anchor(JoniAnchor::EndText),
            'Z' => self.anchor(JoniAnchor::EndTextOrFinalLf),
            'b' => self.anchor(JoniAnchor::WordBoundary { positive: true }),
            'B' => self.anchor(JoniAnchor::WordBoundary { positive: false }),
            'G' => self.anchor(JoniAnchor::SearchStart),
            kind @ ('d' | 'D' | 'w' | 'W' | 's' | 'S' | 'p' | 'P') => {
                let class = self.escaped_class(kind)?;
                self.attach(class)
            }
            'Q' => {
                self.flush_atom()?;
                self.flush_folded()?;
                let mut empty = true;
                while let Some(ch) = self.next()? {
                    if ch == '\\' && self.eat('E')? {
                        break;
                    }
                    self.literal(u32::from(ch))?;
                    empty = false;
                }
                if empty {
                    self.atom(I::Empty, Width::ZERO)?;
                }
                self.frame.end_literal_run = true;
                Ok(())
            }
            'k' if matches!(self.input.peek(), Some('<' | '\'')) => {
                let close = if self.next()? == Some('<') { '>' } else { '\'' };
                let name = self.group_name(close)?;
                self.named_backref(name)
            }
            digit @ '1'..='9' => self.decimal_backref(digit),
            ch => {
                let value = self.escaped_scalar(ch, false)?;
                if value == u32::from(ch) && !matches!(ch, 'x' | 'u' | '0' | 'c') {
                    self.literal(value)
                } else {
                    self.escaped_literal(value)
                }
            }
        }
    }

    fn escaped_literal(&mut self, value: u32) -> ParseResult<()> {
        // Raw bytes and code points form individual tokens. Ordinary
        // backslash-quoted letters remain in the surrounding string.
        self.flush_atom()?;
        self.flush_folded()?;
        self.literal(value)?;
        self.frame.end_literal_run = true;
        Ok(())
    }

    fn named_backref(&mut self, name: &str) -> ParseResult<()> {
        let relative = name.starts_with('-');
        let name = name.strip_prefix('-').unwrap_or(name);
        let mut key = name;
        let mut depth = 0;
        for (index, ch) in name.char_indices() {
            self.work.step()?;
            if matches!(ch, '+' | '-') {
                key = &name[..index];
                depth = decimal_group_number(&name[index + 1..], self.work)?;
                break;
            }
            if !word_char(ch) {
                return Err(data("invalid group name"));
            }
        }
        let group = if relative || key.chars().next().is_some_and(digit_char) {
            let number = decimal_group_number(key, self.work)?;
            if number == 0 {
                return Err(data("invalid group name"));
            }
            if relative {
                self.program
                    .capture_count
                    .checked_sub(number)
                    .ok_or_else(|| data("invalid backref number/name"))?
            } else {
                number
            }
        } else {
            self.find_group(key)?
                .ok_or_else(|| data("undefined regexp group reference"))?
        };
        self.backref(group, depth)
    }

    fn decimal_backref(&mut self, first: char) -> ParseResult<()> {
        let saved = self.input;
        let mut index = first.to_digit(10).expect("decimal escape") as usize;
        while let Some(digit) = self.input.peek().and_then(decimal_digit) {
            self.next()?;
            index = index.saturating_mul(10).saturating_add(digit as usize);
        }
        if index <= MAX_BACKREF && (index < self.program.capture_count || index <= 9) {
            return self.backref(index, 0);
        }
        self.input = saved;
        let value = if first <= '7' {
            let (byte, _) = self.radix_digits(first.to_digit(8).expect("octal escape"), 8, 2)?;
            self.raw_escape(byte, 8, false)?
        } else {
            u32::from(first)
        };
        self.escaped_literal(value)
    }

    fn backref(&mut self, group: usize, depth: usize) -> ParseResult<()> {
        if group == 0 {
            return Err(data("invalid backref number/name"));
        }
        // Absolute references can refer forward. Validate them once all groups are known.
        self.last_backref = self.last_backref.max(group);
        if depth != 0 {
            // Syntax.Java has no subexpression calls, so a nonzero depth is unreachable.
            return self.atom(I::Never, Width::VARIABLE);
        }
        self.atom(
            I::Backref {
                group,
                ignore_case: self.frame.mode.ignore_case,
            },
            Width::VARIABLE,
        )
    }

    fn escaped_scalar(&mut self, ch: char, in_class: bool) -> ParseResult<u32> {
        Ok(match ch {
            'c' => {
                let mut value = self.required("end pattern at control escape")?;
                while value == '\\' {
                    let escaped = self.required("end pattern at escape")?;
                    if escaped != 'c' {
                        return Ok(control_escape(escaped) & 0x9f);
                    }
                    value = self.required("end pattern at control escape")?;
                }
                if value == '?' {
                    127
                } else {
                    u32::from(value) & 0x9f
                }
            }
            'x' if self.input.peek().is_some() => {
                let before_brace = self.input;
                if self.eat('{')? {
                    let (value, digits) = self.radix_digits(0, 16, 8)?;
                    if value > i32::MAX as u32 {
                        return Err(data("too big wide-char value"));
                    }
                    if digits != 0 && self.eat('}')? {
                        return Ok(value);
                    }
                    if digits == 8 && self.input.peek().is_some_and(|ch| ch.is_ascii_hexdigit()) {
                        return Err(data("too long wide-char value"));
                    }
                    self.input = before_brace;
                    return Ok(u32::from('x'));
                }
                let (value, _) = self.radix_digits(0, 16, 2)?;
                self.raw_escape(value, 16, in_class)?
            }
            'u' if self.input.peek().is_some() => self.radix_digits(0, 16, 4)?.0,
            digit @ '0'..='7' => {
                let (byte, _) =
                    self.radix_digits(digit.to_digit(8).expect("octal escape"), 8, 2)?;
                self.raw_escape(byte, 8, in_class)?
            }
            other => control_escape(other),
        })
    }

    fn raw_escape(&mut self, first: u32, base: u32, in_class: bool) -> ParseResult<u32> {
        // These tokens describe UTF-8 bytes, unlike bracketed hexadecimal
        // and \u escapes. Merge adjacent byte tokens into one SQL scalar.
        let lead = first as u8;
        // When the sequence is incomplete, only the first token belongs
        // to this atom. The following escape may itself be quantified.
        let unmatched = RAW_CLASS_BYTE + u32::from(lead);
        let saved = self.input;
        let length = match lead {
            0..=0x7f => return Ok(u32::from(lead)),
            0xc2..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf4 => 4,
            _ => return Ok(unmatched),
        };
        let mut bytes = [lead, 0, 0, 0];
        for destination in &mut bytes[1..length] {
            if !self.eat('\\')? {
                self.input = saved;
                return Ok(unmatched);
            }
            let value = match self.next()? {
                Some('x') if self.input.peek() != Some('{') && (!in_class || base == 16) => {
                    let (value, digits) = self.radix_digits(0, 16, 2)?;
                    if digits == 0 {
                        self.input = saved;
                        return Ok(unmatched);
                    }
                    value
                }
                Some(digit @ '0'..='7') if !in_class || base == 8 => {
                    self.radix_digits(digit.to_digit(8).expect("octal escape"), 8, 2)?
                        .0
                }
                _ => {
                    self.input = saved;
                    return Ok(unmatched);
                }
            };
            if !(0x80..=0xbf).contains(&value) {
                self.input = saved;
                return Ok(unmatched);
            }
            *destination = value as u8;
        }
        let decoded = std::str::from_utf8(&bytes[..length])
            .ok()
            .and_then(|value| value.chars().next())
            .map(u32::from);
        if decoded.is_none() {
            self.input = saved;
        }
        Ok(decoded.unwrap_or(unmatched))
    }

    fn radix_digits(
        &mut self,
        initial: u32,
        radix: u32,
        count: usize,
    ) -> ParseResult<(u32, usize)> {
        let mut result = initial;
        let mut digits = 0;
        while digits < count {
            let Some(digit) = self.input.peek().and_then(|ch| ch.to_digit(radix)) else {
                break;
            };
            self.next()?;
            result = result.wrapping_mul(radix).wrapping_add(digit);
            digits += 1;
        }
        Ok((result, digits))
    }

    fn property(&mut self) -> ParseResult<Property> {
        let name = if self.eat('{')? {
            let start = self.input;
            loop {
                let end = self.input;
                if self.required("invalid character property name")? == '}' {
                    break start.before(end);
                }
            }
        } else {
            let start = self.input;
            self.required("invalid character property name")?;
            start.before(self.input)
        };
        property_id(name).ok_or_else(|| data("invalid character property name"))
    }
}

// The scanner checks JCodings decimal membership before subtracting ASCII zero.
fn decimal_digit(ch: char) -> Option<u32> {
    digit_char(ch).then(|| u32::from(ch) - u32::from('0'))
}

fn decimal_group_number(digits: &str, work: &mut EvaluationCheckpoints<'_>) -> ParseResult<usize> {
    if digits.is_empty() {
        return Err(data("invalid group name"));
    }
    let mut value = 0u32;
    for ch in digits.chars() {
        work.step()?;
        let digit = decimal_digit(ch).ok_or_else(|| data("invalid group name"))?;
        value = value.saturating_mul(10).saturating_add(digit);
        if value > i32::MAX as u32 {
            return Err(data("too big number"));
        }
    }
    Ok(value as usize)
}

fn control_escape(ch: char) -> u32 {
    match ch {
        'a' => 7,
        'b' => 8,
        'e' => 27,
        'f' => 12,
        'n' => 10,
        'r' => 13,
        't' => 9,
        'v' => 11,
        _ => u32::from(ch),
    }
}

fn data(reason: &'static str) -> ParseFailure {
    ParseFailure::Data(reason)
}
