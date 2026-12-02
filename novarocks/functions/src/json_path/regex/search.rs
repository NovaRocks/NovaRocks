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

use super::class::{AsciiSet, Step};
use super::parse::{Anchor, Reference, Repeat};
use super::program::{Instruction, Program};
use super::unicode;
use crate::KernelFailure;
use crate::json_value::{JsonWork, Scratch};

#[derive(Clone, Copy, Default, Eq, PartialEq)]
struct Capture {
    begin: Option<usize>,
    end: Option<usize>,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
struct Iteration {
    completed: usize,
    start: usize,
    captures_at_start: usize,
    stalled: bool,
}

#[derive(Clone, Copy)]
enum Undo {
    Capture(usize, Capture),
    Repeat(usize, Iteration),
}

#[derive(Clone, Copy)]
struct Branch {
    instruction: usize,
    position: usize,
    undo_until: usize,
    capture_updates: usize,
}

struct MatchState<R> {
    alternatives: Scratch<Branch, R>,
    undo: Scratch<Undo, R>,
    captures: Scratch<Capture, R>,
    repeats: Scratch<Iteration, R>,
    class: Scratch<bool, R>,
    capture_updates: usize,
    instruction: usize,
    position: usize,
}

pub(super) fn search(
    program: &Program,
    text: &str,
    work: &mut impl JsonWork,
) -> Result<bool, KernelFailure> {
    let mut state = MatchState::new(program, work)?;
    for start in text
        .char_indices()
        .map(|(offset, _)| offset)
        .chain([text.len()])
    {
        work.step()?;
        state.begin_at(start, work)?;
        if state.run(program, text, work)? {
            return Ok(true);
        }
    }
    Ok(false)
}

impl<R> MatchState<R> {
    fn new(
        program: &Program,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<Self, KernelFailure> {
        let mut state = Self {
            alternatives: Scratch::new(),
            undo: Scratch::new(),
            captures: Scratch::new(),
            repeats: Scratch::new(),
            class: Scratch::new(),
            capture_updates: 0,
            instruction: 0,
            position: 0,
        };
        for _ in 0..program.groups {
            work.step()?;
            state.captures.push(Capture::default(), work)?;
        }
        for _ in 0..program.repeats {
            work.step()?;
            state.repeats.push(Iteration::default(), work)?;
        }
        Ok(state)
    }

    fn begin_at(
        &mut self,
        position: usize,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        self.capture_updates = 0;
        self.instruction = 0;
        self.position = position;
        for index in 0..self.captures.len() {
            work.step()?;
            *self
                .captures
                .get_mut(index)
                .expect("allocated capture slot") = Capture::default();
        }
        for index in 0..self.repeats.len() {
            work.step()?;
            *self.repeats.get_mut(index).expect("allocated repeat slot") = Iteration::default();
        }
        Ok(())
    }

    fn defer(
        &mut self,
        instruction: usize,
        position: usize,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        self.alternatives.push(
            Branch {
                instruction,
                position,
                undo_until: self.undo.len(),
                capture_updates: self.capture_updates,
            },
            work,
        )
    }

    fn save(
        &mut self,
        change: Undo,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        if !self.alternatives.is_empty() {
            self.undo.push(change, work)?;
        }
        Ok(())
    }

    fn rewind(&mut self, work: &mut impl JsonWork<Reservation = R>) -> Result<bool, KernelFailure> {
        let Some(branch) = self.alternatives.pop() else {
            return Ok(false);
        };
        while self.undo.len() > branch.undo_until {
            work.step()?;
            match self.undo.pop().expect("recorded search rollback") {
                Undo::Capture(slot, old) => {
                    *self.captures.get_mut(slot).expect("allocated capture slot") = old;
                }
                Undo::Repeat(slot, old) => {
                    *self.repeats.get_mut(slot).expect("allocated repeat slot") = old;
                }
            }
        }
        self.capture_updates = branch.capture_updates;
        self.instruction = branch.instruction;
        self.position = branch.position;
        Ok(true)
    }

    fn capture(
        &mut self,
        group: usize,
        begin: bool,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        let old = self.captures[group];
        let mut current = old;
        if begin {
            // Keep the previous end until the new capture is complete. On
            // revisit at the same empty position this avoids spurious progress.
            current.begin = Some(self.position);
        } else {
            current.end = Some(self.position);
        }
        if current != old {
            self.save(Undo::Capture(group, old), work)?;
            self.capture_updates = self
                .capture_updates
                .checked_add(1)
                .ok_or(KernelFailure::ResourceExhausted)?;
            *self
                .captures
                .get_mut(group)
                .expect("allocated capture slot") = current;
        }
        Ok(())
    }

    fn set_repeat(
        &mut self,
        slot: usize,
        iteration: Iteration,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        let old = self.repeats[slot];
        if old != iteration {
            self.save(Undo::Repeat(slot, old), work)?;
            *self.repeats.get_mut(slot).expect("allocated repeat slot") = iteration;
        }
        Ok(())
    }

    fn begin_repeat(
        &mut self,
        slot: usize,
        repeat: Repeat,
        exit: usize,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        let previous = self.repeats[slot];
        let permitted_to_exit = previous.completed >= repeat.lower as usize;
        if permitted_to_exit
            && (previous.stalled
                || repeat
                    .upper
                    .is_some_and(|end| previous.completed >= end as usize))
        {
            self.instruction = exit;
            return Ok(());
        }
        let body = self.instruction + 1;
        if permitted_to_exit && repeat.greedy {
            self.defer(exit, self.position, work)?;
        }
        self.set_repeat(
            slot,
            Iteration {
                start: self.position,
                captures_at_start: self.capture_updates,
                ..previous
            },
            work,
        )?;
        self.instruction = if permitted_to_exit && !repeat.greedy {
            self.defer(body, self.position, work)?;
            exit
        } else {
            body
        };
        Ok(())
    }

    fn end_repeat(
        &mut self,
        slot: usize,
        begin: usize,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        let previous = self.repeats[slot];
        self.set_repeat(
            slot,
            Iteration {
                completed: previous
                    .completed
                    .checked_add(1)
                    .ok_or(KernelFailure::ResourceExhausted)?,
                stalled: previous.start == self.position
                    && previous.captures_at_start == self.capture_updates,
                ..previous
            },
            work,
        )?;
        self.instruction = begin;
        Ok(())
    }

    fn run(
        &mut self,
        program: &Program,
        text: &str,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<bool, KernelFailure> {
        loop {
            work.step()?;
            let current = program.code[self.instruction];
            let following = match current {
                Instruction::Accept => return Ok(true),
                Instruction::Branch { other } => {
                    self.defer(other, self.position, work)?;
                    Some(self.position)
                }
                Instruction::Jump { target } => {
                    self.instruction = target;
                    continue;
                }
                Instruction::CaptureBegin(group) | Instruction::CaptureEnd(group) => {
                    self.capture(group, matches!(current, Instruction::CaptureBegin(_)), work)?;
                    Some(self.position)
                }
                Instruction::RepeatBegin { slot, repeat, exit } => {
                    self.begin_repeat(slot, repeat, exit, work)?;
                    continue;
                }
                Instruction::RepeatEnd { slot, begin } => {
                    self.end_repeat(slot, begin, work)?;
                    continue;
                }
                Instruction::RepeatExit(slot) => {
                    self.set_repeat(slot, Iteration::default(), work)?;
                    Some(self.position)
                }
                _ => self.consume(current, program, text, work)?,
            };
            if let Some(position) = following {
                self.instruction += 1;
                self.position = position;
            } else if !self.rewind(work)? {
                return Ok(false);
            }
        }
    }

    fn consume(
        &mut self,
        instruction: Instruction,
        program: &Program,
        text: &str,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<Option<usize>, KernelFailure> {
        let pos = self.position;
        let tail = &text[pos..];
        let case_insensitive = program.flags.case_insensitive;
        let next = match instruction {
            Instruction::Rune(expected) => match_text(&[expected], tail, case_insensitive, work)?,
            Instruction::Text { start, end } => {
                match_text(&program.text[start..end], tail, case_insensitive, work)?
            }
            Instruction::Dot => tail
                .chars()
                .next()
                .filter(|&ch| program.flags.dot_all || ch != '\n')
                .map(char::len_utf8),
            Instruction::Anchor(anchor) => {
                anchor_at(text, pos, anchor, program.flags.multi_line).then_some(0)
            }
            Instruction::Class {
                start,
                end,
                bracketed,
            } => {
                let ends = possible_class_ends(
                    &program.classes[start..end],
                    tail,
                    case_insensitive && bracketed,
                    &mut self.class,
                    work,
                )?;
                // Single-character decisions precede class full-fold expansions.
                for length in ends[1..].iter().flatten().rev() {
                    self.defer(self.instruction + 1, pos + length, work)?;
                }
                if ends[0].is_none() {
                    // Resume the first expanded alternative using the same
                    // rollback protocol as a normal branch interaction.
                    return Ok(None);
                }
                ends[0]
            }
            Instruction::Ascii { set, negated } => tail
                .chars()
                .next()
                .filter(|&ch| ascii_member(ch, set) != negated)
                .map(char::len_utf8),
            Instruction::Reference(Reference::Group(group)) => {
                match_backref(text, pos, self.captures[group], case_insensitive, work)?
            }
            Instruction::Reference(Reference::OutsideCaptureLevel) => None,
            _ => unreachable!("control instructions do not consume text"),
        };
        Ok(next.map(|length| pos + length))
    }
}

fn anchor_at(text: &str, position: usize, anchor: Anchor, multiline: bool) -> bool {
    let previous = text[..position].chars().next_back();
    let next = text[position..].chars().next();
    let final_line_end = next.is_none() || text[position..] == *"\n";
    match anchor {
        Anchor::AbsoluteStart | Anchor::SearchStart => position == 0,
        Anchor::AbsoluteEnd => next.is_none(),
        Anchor::Start => position == 0 || multiline && previous == Some('\n') && next.is_some(),
        Anchor::FinalLineEnd => final_line_end,
        Anchor::End => final_line_end || multiline && next == Some('\n'),
        Anchor::WordBoundary(negated) => {
            (previous.is_some_and(unicode::word) != next.is_some_and(unicode::word)) != negated
        }
    }
}

fn match_text(
    expected: &[char],
    input: &str,
    case_insensitive: bool,
    work: &mut impl JsonWork,
) -> Result<Option<usize>, KernelFailure> {
    let mut position = 0;
    let mut characters = input.chars();
    let mut remaining = unicode::Fold::empty();
    let mut compared = 0;
    for &expected in expected {
        work.step()?;
        if case_insensitive {
            let folded = unicode::fold(expected);
            for &code in folded.codes() {
                work.step()?;
                if compared == remaining.codes().len() {
                    let Some(ch) = characters.next() else {
                        return Ok(None);
                    };
                    position += ch.len_utf8();
                    remaining = unicode::fold(ch);
                    compared = 0;
                }
                if code != remaining.codes()[compared] {
                    return Ok(None);
                }
                compared += 1;
            }
        } else {
            if characters.next() != Some(expected) {
                return Ok(None);
            }
            position += expected.len_utf8();
        }
    }
    Ok((compared == remaining.codes().len()).then_some(position))
}

fn match_backref(
    text: &str,
    position: usize,
    capture: Capture,
    case_insensitive: bool,
    work: &mut impl JsonWork,
) -> Result<Option<usize>, KernelFailure> {
    let (Some(begin), Some(end)) = (capture.begin, capture.end) else {
        return Ok(None);
    };
    let Some(captured) = text.get(begin..end) else {
        return Ok(None);
    };
    if text.len() - position < captured.len() {
        return Ok(None);
    }
    if case_insensitive {
        let mut input = text[position..].chars();
        let mut length = 0;
        for expected in captured.chars() {
            work.step()?;
            let Some(actual) = input.next() else {
                return Ok(None);
            };
            if unicode::fold(expected) != unicode::fold(actual) {
                return Ok(None);
            }
            length += actual.len_utf8();
        }
        return Ok(Some(length));
    }
    let candidate = &text.as_bytes()[position..position + captured.len()];
    for (expected, candidate) in captured.bytes().zip(candidate.iter().copied()) {
        work.step()?;
        if expected != candidate {
            return Ok(None);
        }
    }
    Ok(Some(captured.len()))
}

fn possible_class_ends<R>(
    class: &[Step],
    text: &str,
    case_insensitive: bool,
    state: &mut Scratch<bool, R>,
    work: &mut impl JsonWork<Reservation = R>,
) -> Result<[Option<usize>; 3], KernelFailure> {
    let mut candidates = text.chars();
    let Some(first) = candidates.next() else {
        return Ok([None; 3]);
    };
    let mut ends = [None; 3];
    if !case_insensitive {
        ends[0] = class_contains(class, first, state, work)?.then_some(first.len_utf8());
        return Ok(ends);
    }
    // Only an explicit negative bracket class folds its excluded set.
    // Complemented terms within a positive bracket class fold as included members.
    let negated = matches!(class.last(), Some(Step::Not));
    let mut folded = unicode::fold(first);
    let mut length = first.len_utf8();
    let single = class_matches_fold(class, folded, negated, state, work)?;
    ends[0] = single.then_some(length);
    if negated {
        return Ok(ends);
    }
    for (ch, end) in candidates.zip(&mut ends[1..]) {
        work.step()?;
        length += ch.len_utf8();
        if !folded.extend(unicode::fold(ch)) {
            break;
        }
        *end = class_matches_fold(class, folded, false, state, work)?.then_some(length);
    }
    Ok(ends)
}

fn class_matches_fold<R>(
    class: &[Step],
    folded: unicode::Fold,
    negated: bool,
    state: &mut Scratch<bool, R>,
    work: &mut impl JsonWork<Reservation = R>,
) -> Result<bool, KernelFailure> {
    for ch in unicode::equivalents(folded) {
        work.step()?;
        let member = class_contains(class, ch, state, work)?;
        if member != negated {
            return Ok(member);
        }
    }
    Ok(negated)
}

fn class_contains<R>(
    class: &[Step],
    character: char,
    state: &mut Scratch<bool, R>,
    work: &mut impl JsonWork<Reservation = R>,
) -> Result<bool, KernelFailure> {
    for &step in class {
        work.step()?;
        let value = match step {
            Step::Empty => false,
            Step::RuneRange { first, last } => {
                first <= u32::from(character) && u32::from(character) <= last
            }
            Step::Ascii { set, negated } => ascii_member(character, set) != negated,
            Step::Property { property, negated } => property.contains(character) != negated,
            Step::Union | Step::Intersect => {
                let right = state.pop().expect("right class operand already evaluated");
                let left = state.pop().expect("left class operand already evaluated");
                match step {
                    Step::Union => left || right,
                    _ => left && right,
                }
            }
            Step::Not => !state.pop().expect("class operand already evaluated"),
        };
        state.push(value, work)?;
    }
    Ok(state.pop().expect("a class has at least one valid term"))
}

fn ascii_member(ch: char, set: AsciiSet) -> bool {
    match set {
        AsciiSet::Digit => ch.is_ascii_digit(),
        AsciiSet::Word => ch.is_ascii_alphanumeric() || ch == '_',
        AsciiSet::Space => matches!(ch, ' ' | '\t' | '\n' | '\r' | '\u{b}' | '\u{c}'),
    }
}
