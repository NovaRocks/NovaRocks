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

//! Ordered matching for the expanded Joni program. Choices own the exact
//! continuation, input boundary and capture undo mark. The search never
//! merges choices based only on their instruction and input position.

mod continuation;
#[cfg(test)]
mod tests;

use super::super::program::joni::{
    ClassInput, JoniAnchor, JoniAssertion, JoniClassScratch, JoniInstruction, JoniProgram,
    case_fold, fold_case_eq, word_char,
};
use super::super::{init, push_observed, reserve};
use allocator_api2::vec::Vec as HostVec;
use continuation::{Continuations, Link};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::{
    AggregateStateAllocator, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK, RegexpPhase,
};
use std::{ops::Range, sync::Arc};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Capture {
    start: Option<usize>,
    end: Option<usize>,
}

impl Capture {
    fn span(self) -> Option<Range<usize>> {
        Some(self.start?..self.end?)
    }
}

#[derive(Clone, Copy)]
struct CaptureUndo {
    group: usize,
    previous: Capture,
    start_write: bool,
}

#[derive(Clone, Copy)]
struct Repeat {
    body: usize,
    min: usize,
    max: Option<usize>,
    greedy: bool,
    capture_sensitive: bool,
    completed: usize,
}

#[derive(Clone, Copy)]
enum Action {
    Eval(usize),
    EndCapture(usize),
    Repeat(Repeat),
    RepeatBody(Repeat),
    RepeatEnd {
        repeat: Repeat,
        start: usize,
        undo: usize,
    },
    Commit(usize),
    LookEnd {
        origin: usize,
        expected_end: Option<usize>,
        commit: Option<usize>,
        negative: bool,
        undo: usize,
    },
    LookBehindBranch {
        branch: usize,
        end: usize,
        negative: bool,
        origin: usize,
        choices: usize,
        undo: usize,
    },
}

#[derive(Clone, Copy)]
struct Choice {
    continuation: Link,
    resume: Option<Action>,
    offset: usize,
    undo: usize,
}

pub(in crate::regexp::f10) struct JoniRegexpSearch<'g> {
    program: &'g JoniProgram,
    classes: JoniClassScratch,
    pending: Continuations,
    head: Link,
    choices: HostVec<Choice, HostAggregateAllocator>,
    captures: HostVec<Capture, HostAggregateAllocator>,
    reaches_capture: HostVec<bool, HostAggregateAllocator>,
    undo: HostVec<CaptureUndo, HostAggregateAllocator>,
}

impl<'g> JoniRegexpSearch<'g> {
    pub(in crate::regexp::f10) fn try_new(
        program: &'g JoniProgram,
        host: Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        work.flush()?;
        let allocator = HostAggregateAllocator::try_new_with_journal(host)?;
        Ok(Self {
            program,
            classes: JoniClassScratch::new(&allocator),
            pending: Continuations::new(&allocator),
            head: None,
            choices: HostVec::new_in(allocator.clone()),
            captures: init(program.capture_count, Capture::default(), &allocator, work)?,
            reaches_capture: capture_progress(program, &allocator, work)?,
            undo: HostVec::new_in(allocator),
        })
    }

    pub(in crate::regexp::f10) fn find(
        &mut self,
        source: &str,
        start: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Range<usize>>, KernelFailure> {
        let mut restored = 0;
        self.find_ordered(source, start, &mut restored, work)
            .inspect_err(|_| work.regexp_stopped(RegexpPhase::Backtrack, restored))
    }

    fn find_ordered(
        &mut self,
        source: &str,
        start: usize,
        restored: &mut usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Range<usize>>, KernelFailure> {
        if start > source.len() {
            return Err(invalid("regexp search start exceeds source length"));
        }
        let boundary = source.ceil_char_boundary(start);
        let tail = &source[boundary..];
        self.pending.clear();
        self.head = None;
        self.choices.clear();
        self.undo.clear();
        for capture in &mut self.captures {
            work.step()?;
            *capture = Capture::default();
        }
        // Choices from one candidate are exhausted before starting another.
        // The terminal UTF-8 boundary can itself match an empty pattern.
        for candidate in tail
            .char_indices()
            .map(|(offset, _)| boundary + offset)
            .chain(std::iter::once(source.len()))
        {
            work.step()?;
            self.push(Action::Eval(self.program.root), work)?;
            if let Some(end) = self.run_candidate(source, candidate, start, restored, work)? {
                return Ok(Some(candidate..end));
            }
        }
        Ok(None)
    }

    fn run_candidate(
        &mut self,
        source: &str,
        mut offset: usize,
        search_start: usize,
        restored: &mut usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<usize>, KernelFailure> {
        loop {
            work.step()?;
            let Some(action) = self.pending.pop(&mut self.head)? else {
                return Ok(Some(offset));
            };
            if !self.run_action(action, source, &mut offset, search_start, work)? {
                self.pending.release(self.head.take(), work)?;
                let Some(choice) = self.choices.pop() else {
                    self.rollback(0, work)?;
                    return Ok(None);
                };
                // Only resuming an alternative counts. Atomic commits also
                // pop choices, but never execute those alternatives.
                *restored = restored.saturating_add(1);
                if *restored == MAX_UNOBSERVED_KERNEL_WORK as usize {
                    work.regexp_progress(RegexpPhase::Backtrack, *restored)?;
                }
                self.rollback(choice.undo, work)?;
                self.head = choice.continuation;
                offset = choice.offset;
                if let Some(resume) = choice.resume {
                    self.push(resume, work)?;
                }
            }
        }
    }

    fn run_action(
        &mut self,
        action: Action,
        source: &str,
        offset: &mut usize,
        search_start: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        match action {
            Action::Eval(id) => return self.evaluate(id, source, offset, search_start, work),
            Action::EndCapture(group) => {
                let current = self.captures[group];
                self.capture(
                    group,
                    Capture {
                        start: current.start,
                        end: Some(*offset),
                    },
                    false,
                    work,
                )?;
            }
            Action::Repeat(repeat) => {
                if repeat.max == Some(repeat.completed) {
                    return Ok(true);
                }
                if repeat.completed < repeat.min {
                    self.push(Action::RepeatBody(repeat), work)?;
                } else if repeat.greedy {
                    self.choose(None, *offset, work)?;
                    self.push(Action::RepeatBody(repeat), work)?;
                } else {
                    self.choose(Some(Action::RepeatBody(repeat)), *offset, work)?;
                }
            }
            Action::RepeatBody(repeat) => {
                self.push(
                    Action::RepeatEnd {
                        repeat,
                        start: *offset,
                        undo: self.undo.len(),
                    },
                    work,
                )?;
                self.push(Action::Eval(repeat.body), work)?;
            }
            Action::RepeatEnd {
                mut repeat,
                start,
                undo,
            } => {
                repeat.completed = repeat
                    .completed
                    .checked_add(1)
                    .ok_or(KernelFailure::ResourceExhausted)?;
                if repeat.max.is_none() && *offset == start && repeat.completed >= repeat.min {
                    if !repeat.capture_sensitive {
                        return Ok(true);
                    }
                    match self.empty_repeat(undo, start, work)? {
                        EmptyRepeat::Stop => return Ok(true),
                        EmptyRepeat::Fail => return Ok(false),
                        EmptyRepeat::Continue => {}
                    }
                }
                self.push(Action::Repeat(repeat), work)?;
            }
            Action::Commit(mark) => self.commit(mark, work)?,
            Action::LookEnd {
                origin,
                expected_end,
                commit,
                negative,
                undo,
            } => {
                if expected_end.is_some_and(|end| end != *offset) {
                    return Ok(false);
                }
                if let Some(mark) = commit {
                    self.commit(mark, work)?;
                }
                *offset = origin;
                if negative {
                    self.rollback(undo, work)?;
                    return Ok(false);
                }
            }
            Action::LookBehindBranch {
                mut branch,
                end,
                negative,
                origin,
                choices,
                undo,
            } => {
                while branch < end {
                    let target = self.program.lookbehind[branch];
                    branch += 1;
                    let Some(start) = rewind(source, origin, target.characters, work)? else {
                        continue;
                    };
                    if branch < end {
                        self.choose(
                            Some(Action::LookBehindBranch {
                                branch,
                                end,
                                negative,
                                origin,
                                choices,
                                undo,
                            }),
                            origin,
                            work,
                        )?;
                    }
                    self.push(
                        Action::LookEnd {
                            origin,
                            expected_end: Some(origin),
                            commit: negative.then_some(choices),
                            negative,
                            undo,
                        },
                        work,
                    )?;
                    self.push(Action::Eval(target.instruction), work)?;
                    *offset = start;
                    return Ok(true);
                }
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn evaluate(
        &mut self,
        id: usize,
        source: &str,
        offset: &mut usize,
        search_start: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        use JoniInstruction as I;
        match self.program.instructions[id] {
            I::Empty => {}
            I::Never => return Ok(false),
            I::RawByte(byte) => {
                if source.as_bytes().get(*offset) != Some(&byte) {
                    return Ok(false);
                }
                *offset += 1;
            }
            I::Literal { ch, ignore_case } => {
                let Some(actual) = next_char(source, *offset) else {
                    return Ok(false);
                };
                if actual != ch && (!ignore_case || !fold_case_eq(actual, ch)) {
                    return Ok(false);
                }
                *offset += actual.len_utf8();
            }
            I::FoldedLiteral { start, end } => {
                let expected = &self.program.folded_literals[start..end];
                let Some(end) = match_folded(source, *offset, expected, work)? else {
                    return Ok(false);
                };
                *offset = end;
            }
            I::Dot { all } => {
                // After a raw prefix, Joni's non-strict UTF-8 decoder
                // consumes an isolated continuation byte as one unit.
                if !source.is_char_boundary(*offset) {
                    *offset += 1;
                    return Ok(true);
                }
                let Some(ch) = next_char(source, *offset) else {
                    return Ok(false);
                };
                if !all && ch == '\n' {
                    return Ok(false);
                }
                *offset += ch.len_utf8();
            }
            I::Class(root) => {
                let (unit, width) = match next_char(source, *offset) {
                    Some(ch) => (ClassInput::from(ch), ch.len_utf8()),
                    None if *offset < source.len() => {
                        (ClassInput::continuation(source.as_bytes()[*offset]), 1)
                    }
                    None => return Ok(false),
                };
                if !self
                    .program
                    .matches_class(root, unit, &mut self.classes, work)?
                {
                    return Ok(false);
                }
                *offset += width;
            }
            I::Anchor(anchor) => return Ok(anchor_matches(anchor, source, *offset, search_start)),
            I::Sequence { left, right } => {
                self.push(Action::Eval(right), work)?;
                self.push(Action::Eval(left), work)?;
            }
            I::Alternative { first, second } => {
                self.choose(Some(Action::Eval(second)), *offset, work)?;
                self.push(Action::Eval(first), work)?;
            }
            I::Capture { group, body } => {
                self.capture(
                    group,
                    Capture {
                        start: Some(*offset),
                        end: None,
                    },
                    true,
                    work,
                )?;
                self.push(Action::EndCapture(group), work)?;
                self.push(Action::Eval(body), work)?;
            }
            I::Backref { group, ignore_case } => {
                let Some(span) = self.captures[group].span() else {
                    return Ok(false);
                };
                let Some(end) = match_backref(source, *offset, span, ignore_case, work)? else {
                    return Ok(false);
                };
                *offset = end;
            }
            I::Repeat {
                body,
                min,
                max,
                greedy,
            } => {
                self.push(
                    Action::Repeat(Repeat {
                        body,
                        min: min as usize,
                        max: max.map(|max| max as usize),
                        greedy,
                        capture_sensitive: self.reaches_capture[body],
                        completed: 0,
                    }),
                    work,
                )?;
            }
            I::Atomic { body } => {
                self.push(Action::Commit(self.choices.len()), work)?;
                self.push(Action::Eval(body), work)?;
            }
            I::Look { body, assertion } => {
                self.look(assertion, body, *offset, work)?;
            }
        }
        Ok(true)
    }

    fn look(
        &mut self,
        assertion: JoniAssertion,
        body: usize,
        origin: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let choices = self.choices.len();
        let undo = self.undo.len();
        let negative = match assertion {
            JoniAssertion::Ahead { positive } | JoniAssertion::Behind { positive, .. } => !positive,
        };
        if negative {
            // Exhausting the assertion body reaches this success branch.
            self.choose(None, origin, work)?;
        }
        match assertion {
            JoniAssertion::Ahead { .. } => {
                self.push(
                    Action::LookEnd {
                        origin,
                        expected_end: None,
                        commit: Some(choices),
                        negative,
                        undo,
                    },
                    work,
                )?;
                self.push(Action::Eval(body), work)
            }
            JoniAssertion::Behind { start, end, .. } => self.push(
                Action::LookBehindBranch {
                    branch: start,
                    end,
                    negative,
                    origin,
                    choices,
                    undo,
                },
                work,
            ),
        }
    }

    fn empty_repeat(
        &self,
        undo: usize,
        offset: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<EmptyRepeat, KernelFailure> {
        // Joni checks the previous capture at each opening write. A prior
        // nonempty capture counts as progress even if this iteration writes
        // the same span again. An old empty span at a different boundary
        // can force a retry of an earlier alternative.
        let mut result = EmptyRepeat::Stop;
        for write in &self.undo[undo..] {
            work.step()?;
            if !write.start_write {
                continue;
            }
            match write.previous.span() {
                None => return Ok(EmptyRepeat::Continue),
                Some(previous) if !previous.is_empty() => return Ok(EmptyRepeat::Continue),
                Some(previous) if previous.start != offset => result = EmptyRepeat::Fail,
                _ => {}
            }
        }
        Ok(result)
    }

    fn capture(
        &mut self,
        group: usize,
        next: Capture,
        start_write: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let previous = *self
            .captures
            .get(group)
            .ok_or_else(|| internal("regex capture slot is outside the original program"))?;
        push_observed(
            &mut self.undo,
            CaptureUndo {
                group,
                previous,
                start_write,
            },
            work,
        )?;
        self.captures[group] = next;
        Ok(())
    }

    fn rollback(
        &mut self,
        mark: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        while self.undo.len() > mark {
            work.step()?;
            let CaptureUndo {
                group, previous, ..
            } = self.undo.pop().expect("undo mark precedes a write");
            self.captures[group] = previous;
        }
        Ok(())
    }

    fn commit(
        &mut self,
        mark: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        while self.choices.len() > mark {
            work.step()?;
            let choice = self.choices.pop().expect("commit mark precedes a choice");
            self.pending.release(choice.continuation, work)?;
        }
        Ok(())
    }

    fn push(
        &mut self,
        action: Action,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.pending.push(&mut self.head, action, work)
    }

    fn choose(
        &mut self,
        resume: Option<Action>,
        offset: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let continuation = self.pending.retain(self.head)?;
        push_observed(
            &mut self.choices,
            Choice {
                continuation,
                resume,
                offset,
                undo: self.undo.len(),
            },
            work,
        )
    }
}

// The compiler emits children before parents. A capture outside assertions
// enables Joni's capture-sensitive empty-repeat check. Once enabled, that
// check sees all writes, including captures inside positive assertions.
fn capture_progress(
    program: &JoniProgram,
    allocator: &HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<HostVec<bool, HostAggregateAllocator>, KernelFailure> {
    use JoniInstruction as I;
    let mut reaches = reserve(program.instructions.len(), allocator)?;
    for instruction in &program.instructions {
        work.step()?;
        let value = match *instruction {
            I::Capture { .. } => true,
            I::Sequence { left, right }
            | I::Alternative {
                first: left,
                second: right,
            } => reaches[left] || reaches[right],
            I::Atomic { body } => reaches[body],
            I::Repeat { body, max, .. } => max != Some(0) && reaches[body],
            _ => false,
        };
        reaches.push(value);
    }
    Ok(reaches)
}

#[derive(Clone, Copy)]
enum EmptyRepeat {
    Stop,
    Continue,
    Fail,
}

fn next_char(source: &str, at: usize) -> Option<char> {
    source.get(at..)?.chars().next()
}

fn rewind(
    source: &str,
    origin: usize,
    characters: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<usize>, KernelFailure> {
    let mut before = source[..source.ceil_char_boundary(origin)]
        .char_indices()
        .rev();
    let mut at = origin;
    for _ in 0..characters {
        work.step()?;
        let Some((boundary, _)) = before.next() else {
            return Ok(None);
        };
        at = boundary;
    }
    Ok(Some(at))
}

fn anchor_matches(anchor: JoniAnchor, source: &str, at: usize, search_start: usize) -> bool {
    use JoniAnchor as A;
    let end = source.len();
    match anchor {
        A::StartText => at == 0,
        A::StartLine => at == 0 || (at != end && source.as_bytes().get(at - 1) == Some(&b'\n')),
        A::EndText => at == end,
        A::EndTextOrFinalLf => at == end || (at + 1 == end && source.as_bytes()[at] == b'\n'),
        A::EndLine => at == end || source.as_bytes()[at] == b'\n',
        A::WordBoundary { positive } => {
            let before = source[..source.ceil_char_boundary(at)]
                .chars()
                .next_back()
                .is_some_and(word_char);
            let after = next_char(source, at).is_some_and(word_char);
            (before != after) == positive
        }
        A::SearchStart => at == search_start,
    }
}

fn match_folded(
    source: &str,
    mut at: usize,
    mut expected: &[u32],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<usize>, KernelFailure> {
    while !expected.is_empty() {
        work.step()?;
        let Some(ch) = next_char(source, at) else {
            return Ok(None);
        };
        let fold = case_fold(ch);
        let Some(rest) = expected.strip_prefix(fold.codes()) else {
            return Ok(None);
        };
        expected = rest;
        at += ch.len_utf8();
    }
    Ok(Some(at))
}

fn match_backref(
    source: &str,
    mut at: usize,
    span: Range<usize>,
    ignore_case: bool,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<usize>, KernelFailure> {
    let Some(captured) = source.get(span.clone()) else {
        // A capture of raw bytes need not be a complete UTF-8 string.
        for &byte in &source.as_bytes()[span] {
            work.step()?;
            if source.as_bytes().get(at) != Some(&byte) {
                return Ok(None);
            }
            at += 1;
        }
        return Ok(Some(at));
    };
    // Joni's bytecode first requires enough original UTF-8 bytes for the
    // entire capture. Its folded comparison pairs one original scalar on
    // each side and can then finish with a different consumed byte width.
    if source.len() - at < captured.len() {
        return Ok(None);
    }
    for expected in captured.chars() {
        work.step()?;
        let Some(actual) = next_char(source, at) else {
            return Ok(None);
        };
        if actual != expected && (!ignore_case || !fold_case_eq(expected, actual)) {
            return Ok(None);
        }
        at += actual.len_utf8();
    }
    Ok(Some(at))
}
