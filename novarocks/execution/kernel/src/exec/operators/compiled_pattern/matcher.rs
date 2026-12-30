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

//! Finds the preferred match of one row pattern.
//!
//! The pattern becomes a program over rows. Every thread is one way to read
//! the rows labelled so far, and the threads stand in order of preference.
//! `expand` follows the steps that take no row and leaves each thread at a
//! label. The caller then tests those labels against the next row and hands
//! the answers to `accept`.
//!
//! Two threads at one step have the same future when they agree on their
//! counters and on every matched row that a later condition can read. The less
//! preferred one is dropped. This also ends loops that take no row.

use std::collections::VecDeque;
use std::hash::BuildHasher;
use std::ops::Range;

use hashbrown::HashTable;
use hashbrown::hash_map::DefaultHashBuilder;
use novarocks_functions::{EvaluationCheckpoints, KernelFailure};
use novarocks_scalar_types::{RowPattern, RowPatternLabel, RowPatternTerm};

/// Targets are relative to their own instruction, so finished code can move.
#[derive(Clone, Debug)]
enum Instruction {
    Label {
        label: RowPatternLabel,
        excluded: bool,
    },
    PartitionStart,
    PartitionEnd,
    Jump(isize),
    /// Continues at every target, preferring the earlier ones.
    Choose(Box<[isize]>),
    /// Starts the first repetition.
    Count(usize),
    /// Follows a repetition. `body` starts another one.
    Repeat {
        counter: usize,
        at_least: usize,
        at_most: Option<usize>,
        greedy: bool,
        body: isize,
    },
    /// Continues at every item that `used` does not hold yet, or after the
    /// permutation once it holds all of them.
    Permute {
        used: Range<usize>,
        items: Box<[isize]>,
        done: isize,
    },
    Match,
}

const WORD: usize = usize::BITS as usize;

pub(super) struct Program {
    instructions: Vec<Instruction>,
    /// Counters of one thread. The tracked rows follow them in its state.
    counters: usize,
    tracked: Vec<Tracked>,
    /// By instruction, the tracked reads that a later condition uses.
    relevant: Vec<Box<[usize]>>,
    /// Whether a step without a row depends on the end of the partition.
    needs_end: bool,
}

/// What a condition knows about the latest row with one of some labels.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Tracked {
    pub labels: Box<[RowPatternLabel]>,
    pub fact: Fact,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Fact {
    /// Its position in the match.
    Row,
    /// The ordinal of its label.
    Label,
}

/// Reads of the conditions, resolved against the match.
pub(super) struct Dependencies {
    pub tracked: Vec<Tracked>,
    /// By label, ordinals of the tracked reads in its condition.
    pub conditions: Vec<Vec<usize>>,
}

struct Compiler {
    counters: usize,
}

impl Compiler {
    fn counters(&mut self, count: usize) -> Range<usize> {
        let start = self.counters;
        self.counters += count;
        start..self.counters
    }

    /// `[Choose] item Jump item Jump ... item`
    fn alternation(items: Vec<Vec<Instruction>>) -> Vec<Instruction> {
        let last = items.len() - 1;
        let mut code = Vec::new();
        let mut targets = Vec::with_capacity(items.len());
        let mut jumps = Vec::with_capacity(last);
        for (index, item) in items.into_iter().enumerate() {
            targets.push(code.len() as isize + 1);
            code.extend(item);
            if index < last {
                jumps.push(code.len());
                code.push(Instruction::Jump(0));
            }
        }
        for jump in jumps {
            code[jump] = Instruction::Jump((code.len() - jump) as isize);
        }
        code.insert(0, Instruction::Choose(targets.into()));
        code
    }

    /// `[Permute] item Jump item Jump ...` where each jump goes back.
    fn permutation(&mut self, items: Vec<Vec<Instruction>>) -> Vec<Instruction> {
        let used = self.counters(items.len().div_ceil(WORD));
        let mut code = vec![Instruction::Match];
        let mut targets = Vec::with_capacity(items.len());
        for item in items {
            targets.push(code.len() as isize);
            code.extend(item);
            code.push(Instruction::Jump(-(code.len() as isize)));
        }
        code[0] = Instruction::Permute {
            used,
            items: targets.into(),
            done: code.len() as isize,
        };
        code
    }

    fn quantified(
        &mut self,
        item: Vec<Instruction>,
        quantifier: novarocks_scalar_types::RowPatternQuantifier,
    ) -> Vec<Instruction> {
        let greedy = quantifier.greedy;
        let at_least = quantifier.at_least as usize;
        let at_most = quantifier.at_most.map(|most| most as usize);
        let mut code = Vec::with_capacity(item.len() + 3);
        let choose = |body: isize, exit: isize| {
            Instruction::Choose(Box::from(if greedy { [body, exit] } else { [exit, body] }))
        };
        let length = item.len() as isize;
        if at_most == Some(1) {
            if at_least == 0 {
                code.push(choose(1, length + 1));
            }
            code.extend(item);
        } else if at_most.is_none() && at_least <= 1 {
            if at_least == 0 {
                code.push(choose(1, length + 2));
            }
            code.extend(item);
            code.push(choose(-length, 1));
        } else {
            let counter = self.counters(1).start;
            if at_least == 0 {
                code.push(choose(1, length + 3));
            }
            code.push(Instruction::Count(counter));
            code.extend(item);
            code.push(Instruction::Repeat {
                counter,
                at_least,
                at_most,
                greedy,
                body: -length,
            });
        }
        code
    }
}

impl Program {
    pub(super) fn compile(pattern: &RowPattern, dependencies: Dependencies) -> Self {
        let mut compiler = Compiler { counters: 0 };
        let mut operands = Vec::<Vec<Instruction>>::new();
        for term in pattern.terms() {
            let start = operands.len() - term.operands() as usize;
            let mut items = operands.split_off(start);
            operands.push(match term {
                RowPatternTerm::Label(label) => vec![Instruction::Label {
                    label: *label,
                    excluded: false,
                }],
                RowPatternTerm::Empty => Vec::new(),
                RowPatternTerm::PartitionStart => vec![Instruction::PartitionStart],
                RowPatternTerm::PartitionEnd => vec![Instruction::PartitionEnd],
                RowPatternTerm::Concatenation(_) => items.into_iter().flatten().collect(),
                RowPatternTerm::Alternation(_) => Compiler::alternation(items),
                RowPatternTerm::Permutation(_) => compiler.permutation(items),
                RowPatternTerm::Quantified(quantifier) => {
                    compiler.quantified(items.pop().unwrap_or_default(), *quantifier)
                }
                RowPatternTerm::Excluded => {
                    let mut item = items.pop().unwrap_or_default();
                    for instruction in &mut item {
                        if let Instruction::Label { excluded, .. } = instruction {
                            *excluded = true;
                        }
                    }
                    item
                }
            });
        }
        let mut instructions = operands.pop().unwrap_or_default();
        instructions.push(Instruction::Match);
        let needs_end = instructions
            .iter()
            .any(|instruction| matches!(instruction, Instruction::PartitionEnd));
        Self {
            relevant: relevant(&instructions, &dependencies),
            instructions,
            counters: compiler.counters,
            tracked: dependencies.tracked,
            needs_end,
        }
    }

    pub(super) fn needs_end(&self) -> bool {
        self.needs_end
    }

    fn width(&self) -> usize {
        self.counters + self.tracked.len()
    }
}

/// The reads that a condition can still use from each instruction on.
fn relevant(instructions: &[Instruction], dependencies: &Dependencies) -> Vec<Box<[usize]>> {
    let reads = dependencies.tracked.len();
    let mut known = vec![vec![false; reads]; instructions.len()];
    if reads == 0 {
        return vec![Box::default(); instructions.len()];
    }
    let mut changed = true;
    while changed {
        changed = false;
        for index in (0..instructions.len()).rev() {
            let next = |offset: isize| index.wrapping_add_signed(offset);
            let successors: Vec<usize> = match &instructions[index] {
                Instruction::Jump(target) => vec![next(*target)],
                Instruction::Choose(targets) => targets.iter().map(|it| next(*it)).collect(),
                Instruction::Repeat { body, .. } => vec![next(*body), index + 1],
                Instruction::Permute { items, done, .. } => {
                    items.iter().chain([done]).map(|it| next(*it)).collect()
                }
                Instruction::Match => Vec::new(),
                Instruction::Label { .. }
                | Instruction::PartitionStart
                | Instruction::PartitionEnd
                | Instruction::Count(_) => vec![index + 1],
            };
            let mut reach = std::mem::take(&mut known[index]);
            let before = reach.iter().filter(|it| **it).count();
            for successor in successors.into_iter().filter(|it| *it != index) {
                for (read, later) in reach.iter_mut().zip(&known[successor]) {
                    *read |= later;
                }
            }
            if let Instruction::Label { label, .. } = &instructions[index] {
                for read in &dependencies.conditions[label.index()] {
                    reach[*read] = true;
                }
            }
            changed |= reach.iter().filter(|it| **it).count() != before;
            known[index] = reach;
        }
    }
    known
        .into_iter()
        .map(|reach| (0..reads).filter(|read| reach[*read]).collect())
        .collect()
}

/// Consecutive rows with one label that are all returned or all excluded. The
/// run ends where the next one starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Run {
    pub start: usize,
    pub label: RowPatternLabel,
    pub excluded: bool,
}

/// The labels of the rows of one match, from its first row on.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Match {
    pub runs: Vec<Run>,
    pub length: usize,
}

impl Match {
    pub(super) fn first(&self, labels: &[RowPatternLabel]) -> Option<usize> {
        let mut runs = self.runs.iter();
        runs.find(|run| labels.contains(&run.label))
            .map(|run| run.start)
    }

    pub(super) fn last(&self, labels: &[RowPatternLabel]) -> Option<usize> {
        let mut end = self.length;
        for run in self.runs.iter().rev() {
            if labels.contains(&run.label) {
                return Some(end - 1);
            }
            end = run.start;
        }
        None
    }
}

/// No run, or a tracked read without a row.
const ABSENT: usize = usize::MAX;

/// Threads in order of preference. Their states lie next to each other.
#[derive(Default)]
struct Threads {
    /// The next instruction and the latest run.
    heads: Vec<(usize, usize)>,
    states: Vec<usize>,
}

impl Threads {
    fn clear(&mut self) {
        self.heads.clear();
        self.states.clear();
    }

    fn push(&mut self, head: (usize, usize), state: &[usize]) {
        self.heads.push(head);
        self.states.extend_from_slice(state);
    }

    fn state(&self, thread: usize, width: usize) -> &[usize] {
        &self.states[thread * width..][..width]
    }
}

/// Every thread state that was seen since the last row.
#[derive(Default)]
struct Seen {
    table: HashTable<(usize, usize)>,
    keys: Vec<usize>,
    hasher: DefaultHashBuilder,
}

impl Seen {
    fn clear(&mut self) {
        self.table.clear();
        self.keys.clear();
    }

    /// Adds the key written after `start`. A known key is taken back.
    fn admit(&mut self, start: usize) -> bool {
        let hash = |keys: &[usize]| self.hasher.hash_one(keys);
        let key = &self.keys[start..];
        let known = self
            .table
            .find(hash(key), |(start, end)| self.keys[*start..*end] == *key);
        if known.is_some() {
            self.keys.truncate(start);
            return false;
        }
        let end = self.keys.len();
        self.table
            .insert_unique(hash(key), (start, end), |(start, end)| {
                hash(&self.keys[*start..*end])
            });
        true
    }
}

/// One attempt to match, starting at one row.
#[derive(Default)]
pub(super) struct Matcher {
    /// Threads that took the latest row.
    advanced: Threads,
    /// Threads that wait at a label, with the next row already tracked.
    waiting: Threads,
    stack: Threads,
    seen: Seen,
    /// Runs of every thread, linked to the run before them.
    runs: Vec<(usize, Run)>,
    /// The preferred match so far, as its latest run and its length.
    found: Option<(usize, usize)>,
    length: usize,
    expanded: bool,
}

impl Matcher {
    pub(super) fn start(&mut self, program: &Program) {
        self.advanced.clear();
        self.advanced.heads.push((0, ABSENT));
        self.advanced.states.resize(program.counters, 0);
        self.advanced.states.resize(program.width(), ABSENT);
        self.waiting.clear();
        self.runs.clear();
        self.found = None;
        self.length = 0;
        self.expanded = false;
    }

    /// Rows that have a label.
    pub(super) fn length(&self) -> usize {
        self.length
    }

    /// Whether every thread stands at a label or is gone.
    pub(super) fn is_expanded(&self) -> bool {
        self.expanded
    }

    /// Whether no thread can take another row.
    pub(super) fn is_done(&self) -> bool {
        self.expanded && self.waiting.heads.is_empty()
    }

    /// Follows every step that takes no row. `at_end` tells that the partition
    /// has no further row.
    pub(super) fn expand(
        &mut self,
        program: &Program,
        at_start: bool,
        at_end: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let width = program.width();
        self.expanded = true;
        self.waiting.clear();
        self.seen.clear();
        let mut state = Vec::with_capacity(width);
        for thread in 0..self.advanced.heads.len() {
            self.stack.clear();
            let start = self.advanced.state(thread, width);
            self.stack.push(self.advanced.heads[thread], start);
            while let Some((index, run)) = self.stack.heads.pop() {
                work.step()?;
                let bottom = self.stack.heads.len() * width;
                state.clear();
                state.extend(self.stack.states.drain(bottom..));
                let key = self.seen.keys.len();
                self.seen.keys.push(index);
                self.seen.keys.extend(&state[..program.counters]);
                let relevant = program.relevant[index].iter();
                self.seen
                    .keys
                    .extend(relevant.map(|read| state[program.counters + read]));
                if !self.seen.admit(key) {
                    continue;
                }
                let next = |offset: isize| index.wrapping_add_signed(offset);
                match &program.instructions[index] {
                    Instruction::Match => {
                        // Every later thread is less preferred.
                        self.found = Some((run, self.length));
                        return Ok(());
                    }
                    Instruction::Label { label, .. } => {
                        let facts = &mut state[program.counters..];
                        for (known, tracked) in facts.iter_mut().zip(&program.tracked) {
                            if tracked.labels.contains(label) {
                                *known = match tracked.fact {
                                    Fact::Row => self.length,
                                    Fact::Label => label.index(),
                                };
                            }
                        }
                        self.waiting.push((index, run), &state);
                    }
                    Instruction::PartitionStart if at_start && self.length == 0 => {
                        self.stack.push((index + 1, run), &state);
                    }
                    Instruction::PartitionEnd if at_end => {
                        self.stack.push((index + 1, run), &state);
                    }
                    Instruction::PartitionStart | Instruction::PartitionEnd => {}
                    Instruction::Jump(target) => self.stack.push((next(*target), run), &state),
                    Instruction::Choose(targets) => {
                        for target in targets.iter().rev() {
                            self.stack.push((next(*target), run), &state);
                        }
                    }
                    Instruction::Count(counter) => {
                        state[*counter] = 1;
                        self.stack.push((index + 1, run), &state);
                    }
                    Instruction::Repeat {
                        counter,
                        at_least,
                        at_most,
                        greedy,
                        body,
                    } => {
                        let count = state[*counter];
                        let again = (*at_most != Some(count)).then_some(next(*body));
                        let leave = (count >= *at_least).then_some(index + 1);
                        // Without an upper bound, further rounds are alike.
                        let round = match at_most {
                            None if count >= *at_least => count,
                            _ => count + 1,
                        };
                        let mut order = [(again, round), (leave, 0)];
                        if *greedy {
                            order.reverse();
                        }
                        for (target, count) in order {
                            if let Some(target) = target {
                                state[*counter] = count;
                                self.stack.push((target, run), &state);
                            }
                        }
                    }
                    Instruction::Permute { used, items, done } => {
                        let bit = |item: usize| (used.start + item / WORD, 1 << (item % WORD));
                        let before = self.stack.heads.len();
                        for (item, target) in items.iter().enumerate().rev() {
                            let (word, bit) = bit(item);
                            if state[word] & bit == 0 {
                                state[word] |= bit;
                                self.stack.push((next(*target), run), &state);
                                state[word] &= !bit;
                            }
                        }
                        if self.stack.heads.len() == before {
                            state[used.clone()].fill(0);
                            self.stack.push((next(*done), run), &state);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// The label that each waiting thread gives to the next row.
    pub(super) fn labels<'a>(
        &'a self,
        program: &'a Program,
    ) -> impl Iterator<Item = RowPatternLabel> + 'a {
        self.waiting
            .heads
            .iter()
            .map(|(index, _)| match program.instructions[*index] {
                Instruction::Label { label, .. } => label,
                _ => unreachable!("a waiting thread stands at a label"),
            })
    }

    /// The tracked fact of a waiting thread, unless no row has its labels. The
    /// next row already carries the label of the thread.
    pub(super) fn tracked(&self, program: &Program, thread: usize, read: usize) -> Option<usize> {
        let fact = self.waiting.state(thread, program.width())[program.counters + read];
        (fact != ABSENT).then_some(fact)
    }

    /// Keeps the waiting threads that accept the next row.
    pub(super) fn accept(&mut self, program: &Program, accepted: &[bool]) {
        let width = program.width();
        self.advanced.clear();
        for (thread, _) in accepted.iter().enumerate().filter(|(_, it)| **it) {
            let (index, mut run) = self.waiting.heads[thread];
            let Instruction::Label { label, excluded } = program.instructions[index] else {
                unreachable!("a waiting thread stands at a label");
            };
            let next = Run {
                start: self.length,
                label,
                excluded,
            };
            // A run needs no end, so threads can share it while it grows.
            let grows = |run: &Run| (run.label, run.excluded) == (label, excluded);
            if !self.runs.get(run).is_some_and(|(_, run)| grows(run)) {
                self.runs.push((run, next));
                run = self.runs.len() - 1;
            }
            let state = self.waiting.state(thread, width);
            self.advanced.push((index + 1, run), state);
        }
        self.waiting.clear();
        self.length += 1;
        self.expanded = false;
    }

    /// The preferred match, once no thread can still improve on it.
    pub(super) fn take_match(&mut self) -> Option<Match> {
        let (mut run, length) = self.found.take()?;
        let mut runs = VecDeque::new();
        while let Some((before, current)) = self.runs.get(run) {
            runs.push_front(*current);
            run = *before;
        }
        Some(Match {
            runs: runs.into(),
            length,
        })
    }
}

#[cfg(test)]
mod tests;
